/**
 * Delivery reliability modes matching sss::communication::ReliabilityMode.
 */
export enum reliabilityMode {
    /**
     * Ordered, reliable delivery over a WebTransport unidirectional stream. Supports fragmentation and reassembly of large payloads.
     */
    reliable = 0,

    /**
     * Unordered, best-effort delivery over WebTransport datagrams. Suitable for low-latency messages that tolerate packet loss.
     */
    unreliable = 1,
}

/**
 * Decoded inbound message extracted from WASM linear memory.
 */
export interface message {
    /**
     * 16-byte unique identifier of the remote node that sent the message.
     */
    sourceNodeIdentifier: Uint8Array;

    /**
     * Message creation timestamp in Unix epoch milliseconds.
     */
    timestampMilliseconds: bigint;

    /**
     * UTF-8 subject string identifying the message channel.
     */
    topic: string;

    /**
     * Raw binary message payload bytes.
     */
    payload: Uint8Array;
}

/**
 * Optional settings for configuring a communication instance.
 */
export interface communicationOptions {
    /**
     * Optional non-zero 16-byte local node identifier overriding automatic generation.
     */
    nodeIdentifier?: Uint8Array;

    /**
     * Optional pinned server certificate SHA-256 digests passed directly to WebTransport. Takes precedence over certificateHashesUrl when both are provided.
     */
    serverCertificateHashes?: WebTransportHash[];

    /**
     * Optional URL or relative path returning JSON `{ "hash": "<base64-sha256>" }` for self-signed servers. Omit or leave empty to use standard CA-signed HTTPS verification.
     */
    certificateHashesUrl?: string;

    /**
     * Maximum time in milliseconds to wait for certificate hash fetching, WebTransport connection opening, and the peer handshake response. Must be a positive finite number.
     *
     * @default 10000
     */
    handshakeTimeoutMilliseconds?: number;
}
