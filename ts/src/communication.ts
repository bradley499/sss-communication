import {
    transportSession,
    type transportSessionHandlers,
} from "./internal/transportSession.js";
import {
    cloneValidatedNodeIdentifier,
    createDefaultNodeIdentifier,
    fetchServerCertificateHash,
    normalizeError,
    validateWebTransportEnvironment,
    validateWebTransportUrl,
} from "./internal/utilities.js";
import {
    createWasmRuntime,
    type wasmRuntime,
} from "./internal/wasmRuntime.js";
import {
    reliabilityMode,
    type communicationOptions,
    type message,
} from "./types.js";

enum connectionState {
    disconnected = 0,
    connecting = 1,
    connected = 2,
    closing = 3,
}

const defaultHandshakeTimeoutMilliseconds: number = 10000;

/**
 * WebTransport client backed by the embedded zero-allocation sss-communication WASM protocol engine.
 *
 * @example
 * ```ts
 * import { communication, reliabilityMode, type message } from "@sss/sss-communication";
 *
 * const client = new communication(
 *     (inboundMessage: message): void => {
 *         console.log(inboundMessage.topic, inboundMessage.payload);
 *     },
 *     (error: Error): void => {
 *         console.error("Fatal transport error:", error);
 *     },
 *     (closeInformation?: WebTransportCloseInfo): void => {
 *         console.log("Session closed:", closeInformation);
 *     },
 * );
 *
 * await client.connect("https://host.example.com:4433");
 * await client.send("sensors/status", "ready", reliabilityMode.reliable);
 * await client.close();
 * ```
 */
export class communication {
    private readonly localNodeIdentifier: Uint8Array;
    private readonly onMessage: (inboundMessage: message) => void;
    private readonly onError: (error: Error) => void;
    private readonly onClose: (closeInformation?: WebTransportCloseInfo) => void;
    private readonly serverCertificateHashes: WebTransportHash[] | undefined;
    private readonly certificateHashesUrl: string | undefined;
    private readonly handshakeTimeoutMilliseconds: number;

    private state: connectionState = connectionState.disconnected;
    private session: transportSession | null = null;
    private fatalError: Error | null = null;
    private connectAbortController: AbortController | null = null;
    private connectCompletionPromise: Promise<void> | null = null;

    /**
     * Construct a communication client storing lifecycle callbacks and connection options.
     * Exceptions thrown by application callbacks are caught and logged without terminating the session.
     *
     * @param onMessage Callback invoked for each decoded inbound message.
     * @param onError Callback invoked at most once for fatal transport or protocol errors after handshake completes. Not invoked when connect() rejects before establishment.
     * @param onClose Callback invoked once after an established WebTransport session closes.
     * @param options Optional identity, certificate pinning, and handshake timeout settings.
     * @throws When handshakeTimeoutMilliseconds is not a positive finite number or nodeIdentifier is not a non-zero 16-byte array.
     */
    public constructor(
        onMessage: (inboundMessage: message) => void,
        onError: (error: Error) => void,
        onClose: (closeInformation?: WebTransportCloseInfo) => void,
        options?: communicationOptions,
    ) {
        const timeoutMilliseconds: number = (options?.handshakeTimeoutMilliseconds ?? defaultHandshakeTimeoutMilliseconds);
        if (!Number.isFinite(timeoutMilliseconds) || (timeoutMilliseconds <= 0)) {
            throw new Error("handshakeTimeoutMilliseconds must be a positive number");
        }

        this.localNodeIdentifier = ((options?.nodeIdentifier !== undefined)
            ? cloneValidatedNodeIdentifier(options.nodeIdentifier)
            : createDefaultNodeIdentifier());
        this.onMessage = onMessage;
        this.onError = onError;
        this.onClose = onClose;
        this.serverCertificateHashes = ((options?.serverCertificateHashes !== undefined)
            ? options.serverCertificateHashes.slice()
            : undefined);
        this.certificateHashesUrl = options?.certificateHashesUrl;
        this.handshakeTimeoutMilliseconds = timeoutMilliseconds;
    }

    /**
     * Check whether the WebTransport session is open, handshaken, and established.
     *
     * @returns True when ready to send and receive messages.
     */
    public get isConnected(): boolean {
        return (
            (this.state === connectionState.connected) &&
            (this.session?.isOpen ?? false)
        );
    }

    /**
     * Return a copy of the 16-byte local node identifier bound to this client.
     * Mutating the returned array does not affect the client.
     *
     * @returns Copy of the 16-byte local node identifier.
     */
    public get nodeIdentifier(): Uint8Array {
        return this.localNodeIdentifier.slice();
    }

    /**
     * Connect to an sss-communication WebTransport peer, initialize the WASM runtime, and complete handshake.
     * Calling close() cancels an in-flight connect(), and the client may reconnect after close() completes.
     *
     * @param url WebTransport server URL using the https:// scheme.
     * @returns Promise resolving once the session is handshaken and ready.
     * @throws When url is invalid or does not use https://, a connection is already active, the runtime lacks a secure context or WebTransport API, certificate hash fetching fails, or connection/handshake fails or times out.
     */
    public connect(url: string): Promise<void> {
        try {
            validateWebTransportUrl(url);
        } catch (validationError: unknown) {
            return Promise.reject(normalizeError(validationError));
        }
        if (this.state !== connectionState.disconnected) {
            return Promise.reject(new Error("Communication connection is already active"));
        }
        try {
            validateWebTransportEnvironment();
        } catch (environmentError: unknown) {
            return Promise.reject(normalizeError(environmentError));
        }

        const abortController: AbortController = new AbortController();
        this.state = connectionState.connecting;
        this.fatalError = null;
        this.connectAbortController = abortController;

        const connectOperation: Promise<void> = this.performConnect(url, abortController.signal);
        this.connectCompletionPromise = connectOperation.catch(
            /**
             * Swallow connect rejections on the internal completion promise used by close().
             */
            (): void => {
                return;
            },
        ).finally(
            /**
             * Clear active connect tracking once this connection attempt settles.
             */
            (): void => {
                if (this.connectAbortController === abortController) {
                    this.connectAbortController = null;
                    this.connectCompletionPromise = null;
                }
            },
        );
        return connectOperation;
    }

    /**
     * Run WASM initialization, certificate hash lookup, transport startup, and handshake with abort checks.
     *
     * @param url WebTransport server URL.
     * @param abortSignal Signal cancelling in-flight setup when close() is invoked during connect().
     * @returns Promise resolving once the session is handshaken and established.
     */
    private async performConnect(url: string, abortSignal: AbortSignal): Promise<void> {
        try {
            const wasm: wasmRuntime = await createWasmRuntime(this.localNodeIdentifier);
            this.throwIfConnectAborted(abortSignal);

            const certificateHashes: WebTransportHash[] | undefined = await this.resolveCertificateHashes(abortSignal);
            this.throwIfConnectAborted(abortSignal);

            const activeSession: transportSession = await transportSession.open(
                url,
                wasm,
                certificateHashes,
                this.handshakeTimeoutMilliseconds,
                abortSignal,
            );
            if (abortSignal.aborted) {
                await activeSession.close();
                this.throwIfConnectAborted(abortSignal);
            }

            this.session = activeSession;
            activeSession.start(this.createSessionHandlers(activeSession));

            try {
                await activeSession.completeHandshake(this.handshakeTimeoutMilliseconds);
                this.throwIfFatalError();
                this.setConnectedIfActive(activeSession);
            } catch (handshakeError: unknown) {
                await activeSession.close();
                throw normalizeError(handshakeError);
            }
        } catch (connectError: unknown) {
            this.resetToDisconnected();
            throw normalizeError(connectError);
        }
    }

    /**
     * Encode an outgoing message and transmit its wire frames asynchronously over WebTransport.
     * Frames sent with reliabilityMode.reliable are serialized in call order on the reliable stream.
     *
     * @param topic Topic subject string.
     * @param payload Binary payload bytes or UTF-8 text string.
     * @param mode Target delivery reliability mode. Defaults to reliabilityMode.reliable.
     * @returns Promise resolving after WebTransport accepts all frames of the message.
     * @throws When the connection is closed or in a fatal error state, topic or payload exceeds protocol limits, or WebTransport writing fails.
     */
    public async send(
        topic: string,
        payload: Uint8Array | string,
        mode: reliabilityMode = reliabilityMode.reliable,
    ): Promise<void> {
        this.throwIfFatalError();
        const activeSession: transportSession | null = this.session;
        if ((this.state !== connectionState.connected) || (activeSession === null) || activeSession.isClosing) {
            throw new Error("Communication connection is closed");
        }

        await activeSession.send(topic, payload, mode);
    }

    /**
     * Close the WebTransport connection, wait for reader teardown, and invoke onClose once if established.
     * Safe to call multiple times and cancels an in-flight connect() if called before handshake completes.
     *
     * @param closeInformation Optional WebTransport close code and reason.
     * @returns Promise that resolves after cleanup finishes.
     */
    public close(closeInformation?: WebTransportCloseInfo): Promise<void> {
        if (this.session !== null) {
            return this.session.close(closeInformation);
        }
        if (this.connectAbortController !== null) {
            this.connectAbortController.abort(new Error("WebTransport closed before connection completed"));
            return (this.connectCompletionPromise ?? Promise.resolve());
        }
        return Promise.resolve();
    }

    /**
     * Create session-scoped lifecycle handlers that ignore stale callbacks from replaced sessions.
     *
     * @param activeSession Session instance bound to the returned handlers.
     * @returns Handler callbacks forwarded to transportSession.start.
     */
    private createSessionHandlers(activeSession: transportSession): transportSessionHandlers {
        let wasEstablished: boolean = false;

        return {
            /**
             * Forward inbound messages when activeSession remains the current session.
             *
             * @param inboundMessage Decoded inbound message.
             */
            onMessage: (inboundMessage: message): void => {
                if (this.session === activeSession) {
                    this.invokeOnMessage(inboundMessage);
                }
            },
            /**
             * Record the first fatal error and emit onError only for an established active session.
             *
             * @param error Fatal transport or protocol error.
             */
            onError: (error: Error): void => {
                if (this.session !== activeSession) {
                    return;
                }
                if (this.fatalError === null) {
                    this.fatalError = error;
                    if (this.state === connectionState.connected) {
                        this.invokeOnError(error);
                    }
                }
            },
            /**
             * Capture whether activeSession was established before transitioning state to closing.
             */
            onClosing: (): void => {
                if (this.session === activeSession) {
                    wasEstablished = (this.state === connectionState.connected);
                    this.state = connectionState.closing;
                }
            },
            /**
             * Reset client state after teardown and emit onClose once if activeSession was established.
             *
             * @param closeInformation Optional WebTransport close code and reason.
             */
            onClosed: (closeInformation: WebTransportCloseInfo | undefined): void => {
                if (this.session === activeSession) {
                    this.session = null;
                    this.state = connectionState.disconnected;
                }
                if (wasEstablished) {
                    this.invokeOnClose(closeInformation);
                }
            },
        };
    }

    /**
     * Resolve pinned server certificate hashes from explicit options or certificateHashesUrl.
     *
     * @param abortSignal Signal cancelling in-flight certificate hash lookup when close() is called.
     * @returns Certificate hashes array or undefined when using standard HTTPS trust.
     */
    private async resolveCertificateHashes(abortSignal: AbortSignal): Promise<WebTransportHash[] | undefined> {
        if (this.serverCertificateHashes !== undefined) {
            return this.serverCertificateHashes;
        }
        if ((this.certificateHashesUrl !== undefined) && (this.certificateHashesUrl.length > 0)) {
            return await fetchServerCertificateHash(
                this.certificateHashesUrl,
                this.handshakeTimeoutMilliseconds,
                abortSignal,
            );
        }
        return undefined;
    }

    /**
     * Throw the abort reason if connect() has been cancelled by close().
     *
     * @param abortSignal Abort signal bound to the active connect() call.
     */
    private throwIfConnectAborted(abortSignal: AbortSignal): void {
        if (abortSignal.aborted) {
            const reason: unknown = abortSignal.reason;
            throw ((reason !== undefined) ? normalizeError(reason) : new Error("WebTransport closed before connection completed"));
        }
    }

    /**
     * Mark state connected when connect finishes while activeSession remains the live session.
     *
     * @param activeSession Session initialized by connect.
     */
    private setConnectedIfActive(activeSession: transportSession): void {
        if ((this.session !== activeSession) || activeSession.isClosing) {
            throw new Error("WebTransport closed before handshake completed");
        }
        this.state = connectionState.connected;
    }

    /**
     * Reset state to disconnected when connection setup fails prior to session creation.
     */
    private resetToDisconnected(): void {
        if (this.session === null) {
            this.state = connectionState.disconnected;
        }
    }

    /**
     * Throw the recorded fatal error if the session has entered a failed state.
     */
    private throwIfFatalError(): void {
        const error: Error | null = this.fatalError;
        if (error !== null) {
            throw error;
        }
    }

    /**
     * Invoke the application message callback without letting user exceptions tear down the transport.
     *
     * @param inboundMessage Decoded inbound message.
     */
    private invokeOnMessage(inboundMessage: message): void {
        try {
            this.onMessage(inboundMessage);
        } catch (callbackError: unknown) {
            console.error("Unhandled exception inside communication onMessage callback:", callbackError);
        }
    }

    /**
     * Invoke the application error callback safely.
     *
     * @param error Fatal error reported to the application.
     */
    private invokeOnError(error: Error): void {
        try {
            this.onError(error);
        } catch (callbackError: unknown) {
            console.error("Unhandled exception inside communication onError callback:", callbackError);
        }
    }

    /**
     * Invoke the application close callback safely.
     *
     * @param closeInformation Optional WebTransport close code and reason.
     */
    private invokeOnClose(closeInformation?: WebTransportCloseInfo): void {
        try {
            if (closeInformation !== undefined) {
                this.onClose(closeInformation);
            } else {
                this.onClose();
            }
        } catch (callbackError: unknown) {
            console.error("Unhandled exception inside communication onClose callback:", callbackError);
        }
    }
}
