export const nodeIdentifierBytes: number = 16;
const certificateHashBytes: number = 32;

/**
 * Convert an unknown thrown or rejected value into an Error instance.
 *
 * @param caughtValue Unknown thrown or rejected value.
 * @returns Normalized Error instance.
 */
export function normalizeError(caughtValue: unknown): Error {
    return ((caughtValue instanceof Error) ? caughtValue : new Error(String(caughtValue)));
}

/**
 * Decode a base64 ASCII string into a Uint8Array backed by an ArrayBuffer.
 *
 * @param base64Text Base64-encoded ASCII string.
 * @returns Decoded binary byte array.
 */
export function decodeBase64Bytes(base64Text: string): Uint8Array<ArrayBuffer> {
    let binaryText: string;
    try {
        binaryText = atob(base64Text);
    } catch (decodeError: unknown) {
        throw new Error(`Invalid base64 data: ${normalizeError(decodeError).message}`);
    }

    const bytes: Uint8Array<ArrayBuffer> = new Uint8Array(binaryText.length);
    for (let index: number = 0; index < binaryText.length; ++index) {
        bytes[index] = (binaryText.charCodeAt(index) & 0xFF);
    }
    return bytes;
}

/**
 * Validate a caller-supplied 16-byte node identifier and return an isolated copy.
 *
 * @param identifier Candidate 16-byte binary node identifier.
 * @returns Validated copy of the node identifier.
 */
export function cloneValidatedNodeIdentifier(identifier: Uint8Array): Uint8Array {
    if (identifier.byteLength !== nodeIdentifierBytes) {
        throw new Error(`nodeIdentifier must be ${String(nodeIdentifierBytes)} bytes`);
    }
    if (!identifier.some((byteValue: number): boolean => (byteValue !== 0))) {
        throw new Error("WASM rejected invalid argument: nodeIdentifier must be non-zero");
    }
    return identifier.slice();
}

/**
 * Create a non-zero random 16-byte node identifier using Web Crypto or a Math.random fallback.
 *
 * @returns Non-zero 16-byte node identifier.
 */
export function createDefaultNodeIdentifier(): Uint8Array<ArrayBuffer> {
    const identifier: Uint8Array<ArrayBuffer> = new Uint8Array(nodeIdentifierBytes);
    try {
        globalThis.crypto.getRandomValues(identifier);
    } catch {
        console.warn("Web Crypto API unavailable; falling back to non-secure random node identifier");
        for (let index: number = 0; index < identifier.byteLength; ++index) {
            identifier[index] = (Math.floor((Math.random() * 256)) & 0xFF);
        }
    }

    if (!identifier.some((byteValue: number): boolean => (byteValue !== 0))) {
        identifier[0] = 1;
    }
    return identifier;
}

interface runtimeLocation {
    protocol?: unknown;
    href?: unknown;
}

interface runtimeEnvironmentGlobals {
    isSecureContext?: unknown;
    WebTransport?: unknown;
    location?: runtimeLocation;
}

/**
 * Validate that the runtime provides a secure context and exposes the WebTransport API.
 */
export function validateWebTransportEnvironment(): void {
    const runtimeGlobals: runtimeEnvironmentGlobals = globalThis;
    if (runtimeGlobals.isSecureContext === false) {
        throw new Error("WebTransport requires a secure context (HTTPS or http://localhost)");
    }
    if (typeof runtimeGlobals.WebTransport !== "function") {
        throw new Error("WebTransport API is unavailable in this environment (requires a WebTransport-capable browser in a secure HTTPS or http://localhost context)");
    }
}

/**
 * Validate that a WebTransport endpoint URL is non-empty, syntactically valid, and uses the https:// scheme.
 *
 * @param url Candidate WebTransport server URL.
 */
export function validateWebTransportUrl(url: string): void {
    if (url.trim().length === 0) {
        throw new Error("WebTransport URL must be a non-empty string");
    }

    let parsedUrl: URL;
    try {
        parsedUrl = new URL(url);
    } catch {
        throw new Error(`Invalid WebTransport URL: ${url}`);
    }

    if (parsedUrl.protocol !== "https:") {
        throw new Error(`WebTransport URL must use the https:// scheme (received ${parsedUrl.protocol})`);
    }
}

/**
 * Check whether fetching certificateHashesUrl from the current page transitions from https:// to http://.
 *
 * @param certificateHashesUrl Configured certificate hash endpoint URL or relative path.
 * @returns True when the current page uses https:// and the target URL resolves to http://.
 */
function isHttpsToHttpDowngrade(certificateHashesUrl: string): boolean {
    const runtimeGlobals: runtimeEnvironmentGlobals = globalThis;
    const currentLocation: runtimeLocation | undefined = runtimeGlobals.location;
    if (currentLocation?.protocol !== "https:") {
        return false;
    }

    try {
        const resolvedUrl: URL = ((typeof currentLocation.href === "string")
            ? new URL(certificateHashesUrl, currentLocation.href)
            : new URL(certificateHashesUrl));
        return (resolvedUrl.protocol === "http:");
    } catch {
        return false;
    }
}

/**
 * Fetch the active TLS certificate SHA-256 digest from a JSON certificate hash endpoint.
 *
 * @param certificateHashesUrl URL or relative path returning a JSON payload with a hash field.
 * @param timeoutMilliseconds Maximum time in milliseconds to wait for the HTTP response.
 * @param abortSignal Optional external signal that cancels the in-flight certificate hash fetch.
 * @returns Single-element WebTransportHash array for WebTransportOptions.
 */
export async function fetchServerCertificateHash(
    certificateHashesUrl: string,
    timeoutMilliseconds: number,
    abortSignal?: AbortSignal,
): Promise<WebTransportHash[]> {
    if (abortSignal?.aborted === true) {
        const reason: unknown = abortSignal.reason;
        throw ((reason !== undefined) ? normalizeError(reason) : new Error("Certificate hash fetch aborted"));
    }

    const abortController: AbortController = new AbortController();
    /**
     * Forward external abort requests to the local fetch abort controller.
     */
    const handleExternalAbort: () => void = (): void => {
        const reason: unknown = abortSignal?.reason;
        abortController.abort((reason !== undefined) ? reason : new Error("Certificate hash fetch aborted"));
    };
    if (abortSignal !== undefined) {
        abortSignal.addEventListener("abort", handleExternalAbort, {
            once: true,
        });
    }

    const timeoutHandle: ReturnType<typeof setTimeout> = setTimeout(
        /**
         * Abort stalled certificate hash fetch on timeout expiration.
         */
        (): void => {
            abortController.abort(
                new Error(`Timed out after ${String(timeoutMilliseconds)} milliseconds fetching certificate hash from ${certificateHashesUrl}`),
            );
        },
        timeoutMilliseconds,
    );

    try {
        let response: Response;
        try {
            response = await fetch(certificateHashesUrl, {
                signal: abortController.signal,
            });
        } catch (fetchError: unknown) {
            const normalizedError: Error = normalizeError(fetchError);
            if (!abortController.signal.aborted && isHttpsToHttpDowngrade(certificateHashesUrl)) {
                throw new Error(`Failed to fetch certificate hash from ${certificateHashesUrl}: ${normalizedError.message} (fetching http:// from an https:// page may be blocked as mixed content unless allowed by browser settings)`);
            }
            throw normalizedError;
        }
        if (!response.ok) {
            throw new Error(`Failed to fetch certificate hash from ${certificateHashesUrl}: HTTP ${String(response.status)}`);
        }

        const parsedBody: unknown = await response.json();
        if ((typeof parsedBody !== "object") || (parsedBody === null) || !("hash" in parsedBody) || (typeof parsedBody.hash !== "string")) {
            throw new Error(`Certificate hash endpoint ${certificateHashesUrl} did not return a valid base64 hash`);
        }

        const hashBytes: Uint8Array<ArrayBuffer> = decodeBase64Bytes(parsedBody.hash);
        if (hashBytes.byteLength !== certificateHashBytes) {
            throw new Error(
                `Expected ${String(certificateHashBytes)}-byte SHA-256 certificate hash but received ${String(hashBytes.byteLength)} bytes`,
            );
        }

        return [
            {
                algorithm: "sha-256",
                value: hashBytes,
            },
        ];
    } finally {
        clearTimeout(timeoutHandle);
        if (abortSignal !== undefined) {
            abortSignal.removeEventListener("abort", handleExternalAbort);
        }
    }
}
