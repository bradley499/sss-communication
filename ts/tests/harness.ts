import assert from "node:assert/strict";

import {
    communication,
    type communicationOptions,
    type message,
} from "@sss/sss-communication";

export interface controllableByteStream {
    readonly stream: ReadableStream<Uint8Array>;
    push: (chunk: Uint8Array) => void;
    close: () => void;
}

export interface recordedSessionEvents {
    readonly receivedMessages: message[];
    readonly errors: Error[];
    readonly closeInfos: (WebTransportCloseInfo | undefined)[];
    readonly onMessage: (inboundMessage: message) => void;
    readonly onError: (error: Error) => void;
    readonly onClose: (closeInformation?: WebTransportCloseInfo) => void;
}

export interface pairedSessions {
    readonly nodeIdA: Uint8Array<ArrayBuffer>;
    readonly nodeIdB: Uint8Array<ArrayBuffer>;
    readonly clientA: communication;
    readonly clientB: communication;
    readonly endpointA: mockTransportEndpoint;
    readonly endpointB: mockTransportEndpoint;
    readonly recorderA: recordedSessionEvents;
    readonly recorderB: recordedSessionEvents;
    readonly pipeStreamAtoB: controllableByteStream;
    readonly pipeStreamBtoA: controllableByteStream;
}

/**
 * Create a ReadableStream paired with explicit push and close helpers for mock transport simulation.
 *
 * @returns ReadableStream and imperative controller helpers.
 */
function createControllableByteStream(): controllableByteStream {
    let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;
    let streamClosed: boolean = false;

    const stream: ReadableStream<Uint8Array> = new ReadableStream<Uint8Array>({
        /**
         * Capture stream controller when ReadableStream initializes.
         *
         * @param controller Underlying Web stream controller.
         */
        start(controller: ReadableStreamDefaultController<Uint8Array>): void {
            streamController = controller;
        },
        /**
         * Mark controllable stream closed when reader cancels it.
         */
        cancel(): void {
            streamClosed = true;
        },
    });

    return {
        stream: stream,
        /**
         * Push a binary chunk into the readable stream if still open.
         *
         * @param chunk Wire bytes to enqueue.
         */
        push: (chunk: Uint8Array): void => {
            if (!streamClosed && (streamController !== null)) {
                streamController.enqueue(chunk);
            }
        },
        /**
         * Close the readable stream cleanly if not already closed.
         */
        close: (): void => {
            if (!streamClosed && (streamController !== null)) {
                streamClosed = true;
                streamController.close();
            }
        },
    };
}

/**
 * Build a deterministic 16-byte binary node identifier seeded by seedByte.
 *
 * @param seedByte Base byte value incremented across the 16 identifier bytes.
 * @returns 16-byte binary node identifier.
 */
export function makeNodeIdentifier(seedByte: number): Uint8Array<ArrayBuffer> {
    const bytes: Uint8Array<ArrayBuffer> = new Uint8Array(16);
    for (let index: number = 0; index < bytes.byteLength; ++index) {
        bytes[index] = ((seedByte + index) & 0xFF);
    }
    return bytes;
}

/**
 * Encode an unsigned 32-bit integer as protobuf/wire LEB128 varint bytes.
 *
 * @param value Unsigned integer to encode.
 * @returns Array of encoded varint bytes.
 */
export function encodeVarint(value: number): number[] {
    const output: number[] = [];
    let remaining: number = value >>> 0;
    while (remaining >= 0x80) {
        output.push((remaining & 0x7F) | 0x80);
        remaining >>>= 7;
    }
    output.push(remaining);
    return output;
}

/**
 * Concatenate an array of byte chunks into one contiguous Uint8Array.
 *
 * @param arrays Ordered array of chunk slices.
 * @returns Contiguous concatenated Uint8Array.
 */
export function concatBytes(arrays: Uint8Array[]): Uint8Array {
    let totalLength: number = 0;
    for (const chunk of arrays) {
        totalLength += chunk.byteLength;
    }
    const merged: Uint8Array = new Uint8Array(totalLength);
    let offset: number = 0;
    for (const chunk of arrays) {
        merged.set(chunk, offset);
        offset += chunk.byteLength;
    }
    return merged;
}

/**
 * Construct a varint-prefixed HandshakeFrame fixture matching native wire format.
 *
 * @param sourceIdentifier 16-byte sender node identifier.
 * @param protocolVersion Protocol version integer advertised in handshake.
 * @param listenPort Optional listening port integer.
 * @returns Varint-prefixed wire frame bytes.
 */
export function buildHandshakeWireFixture(
    sourceIdentifier: Uint8Array,
    protocolVersion: number,
    listenPort?: number,
): Uint8Array {
    const handshakePayload: number[] = [
        0x08,
        ...encodeVarint(protocolVersion),
    ];
    if (listenPort !== undefined) {
        handshakePayload.push(0x10, ...encodeVarint(listenPort));
    }

    const meshFrame: number[] = [
        0x12,
        sourceIdentifier.byteLength,
        ...Array.from(sourceIdentifier),
        0x1A,
        handshakePayload.length,
        ...handshakePayload,
    ];
    return Uint8Array.from([
        ...encodeVarint(meshFrame.length),
        ...meshFrame,
    ]);
}

/**
 * Allocate required session callback handlers paired with event arrays for assertions.
 *
 * @returns Callback set and recorded events arrays.
 */
export function createSessionRecorder(): recordedSessionEvents {
    const receivedMessages: message[] = [];
    const errors: Error[] = [];
    const closeInfos: (WebTransportCloseInfo | undefined)[] = [];

    return {
        receivedMessages: receivedMessages,
        errors: errors,
        closeInfos: closeInfos,
        /**
         * Record decoded inbound messages.
         *
         * @param inboundMessage Decoded inbound message.
         */
        onMessage: (inboundMessage: message): void => {
            receivedMessages.push(inboundMessage);
        },
        /**
         * Record emitted fatal errors.
         *
         * @param error Fatal error raised by client.
         */
        onError: (error: Error): void => {
            errors.push(error);
        },
        /**
         * Record session closure notifications.
         *
         * @param closeInformation Optional close code and reason.
         */
        onClose: (closeInformation?: WebTransportCloseInfo): void => {
            closeInfos.push(closeInformation);
        },
    };
}

export interface mockTransportOptions {
    readyPromise?: Promise<void>;
    stallReliableClose?: boolean;
}

/**
 * In-memory WebTransport endpoint supporting scripted framing injection and peer-to-peer piping.
 */
export class mockTransportEndpoint {
    public readonly transport: WebTransport;
    public readonly capturedReliableChunks: Uint8Array[] = [];
    public readonly capturedDatagrams: Uint8Array[] = [];
    public lastCapturedUrl: string | null = null;
    public lastCapturedOptions: WebTransportOptions | undefined = undefined;
    public closeCount: number = 0;
    public onOutboundReliableChunk: ((chunk: Uint8Array) => void) | null = null;
    public onOutboundDatagram: ((chunk: Uint8Array) => void) | null = null;

    private readonly datagramInbound: controllableByteStream;
    private readonly openServerStreams: controllableByteStream[] = [];
    private readonly incomingUnidiStream: ReadableStream<ReadableStream<Uint8Array>>;
    private readonly incomingBidiStream: ReadableStream<WebTransportBidirectionalStream>;
    private readonly initialStreamBytes: Uint8Array | null;

    private unidiListController: ReadableStreamDefaultController<ReadableStream<Uint8Array>> | null = null;
    private bidiListController: ReadableStreamDefaultController<WebTransportBidirectionalStream> | null = null;
    private resolveClosed: ((closeInfo: WebTransportCloseInfo) => void) | null = null;
    private isClosed: boolean = false;

    /**
     * Construct an in-memory WebTransport endpoint optionally emitting initialStreamBytes on connect.
     *
     * @param initialStreamBytes Optional wire bytes delivered on an initial server unidirectional stream.
     * @param options Optional readiness promise and stream close stalling behavior.
     */
    public constructor(initialStreamBytes: Uint8Array | null = null, options?: mockTransportOptions) {
        this.initialStreamBytes = initialStreamBytes;
        this.datagramInbound = createControllableByteStream();

        this.incomingUnidiStream = new ReadableStream<ReadableStream<Uint8Array>>({
            /**
             * Capture unidirectional stream controller.
             *
             * @param controller Stream list controller.
             */
            start: (controller: ReadableStreamDefaultController<ReadableStream<Uint8Array>>): void => {
                this.unidiListController = controller;
            },
        });

        this.incomingBidiStream = new ReadableStream<WebTransportBidirectionalStream>({
            /**
             * Capture bidirectional stream controller.
             *
             * @param controller Stream list controller.
             */
            start: (controller: ReadableStreamDefaultController<WebTransportBidirectionalStream>): void => {
                this.bidiListController = controller;
            },
        });

        const closedPromise: Promise<WebTransportCloseInfo> = new Promise<WebTransportCloseInfo>(
            /**
             * Capture resolver for WebTransport closed promise.
             *
             * @param resolve Closure promise resolver.
             */
            (resolve: (info: WebTransportCloseInfo) => void): void => {
                this.resolveClosed = resolve;
            },
        );

        const datagramWritable: WritableStream<Uint8Array> = new WritableStream<Uint8Array>({
            /**
             * Record and optionally forward an outbound datagram frame.
             *
             * @param chunk Datagram frame bytes.
             */
            write: (chunk: Uint8Array): void => {
                const copy: Uint8Array = chunk.slice();
                this.capturedDatagrams.push(copy);
                if (this.onOutboundDatagram !== null) {
                    this.onOutboundDatagram(copy);
                }
            },
        });

        const mockTransport: Partial<WebTransport> = {
            ready: (options?.readyPromise ?? Promise.resolve()),
            closed: closedPromise,
            datagrams: {
                readable: this.datagramInbound.stream,
                writable: datagramWritable,
            } as unknown as WebTransportDatagramDuplexStream,
            incomingUnidirectionalStreams: this.incomingUnidiStream,
            incomingBidirectionalStreams: this.incomingBidiStream,
            /**
             * Create an outbound unidirectional WritableStream recording and optionally forwarding chunks.
             *
             * @returns WritableStream receiving client reliable wire chunks.
             */
            createUnidirectionalStream: (): Promise<WritableStream<Uint8Array>> => {
                const sink: UnderlyingSink<Uint8Array> = {
                    /**
                     * Record and optionally forward a reliable stream chunk.
                     *
                     * @param chunk Reliable stream wire chunk bytes.
                     */
                    write: (chunk: Uint8Array): void => {
                        const copy: Uint8Array = chunk.slice();
                        this.capturedReliableChunks.push(copy);
                        if (this.onOutboundReliableChunk !== null) {
                            this.onOutboundReliableChunk(copy);
                        }
                    },
                };
                if (options?.stallReliableClose === true) {
                    /**
                     * Simulate a stalled reliable stream close waiting on a dead peer.
                     *
                     * @returns Promise that never resolves.
                     */
                    sink.close = (): Promise<void> => new Promise<void>(
                        /**
                         * Intentionally leave the close promise pending.
                         */
                        (): void => {
                            return;
                        },
                    );
                }
                return Promise.resolve(new WritableStream<Uint8Array>(sink));
            },
            /**
             * Close the mock WebTransport connection cleanly.
             *
             * @param closeInfo Optional WebTransport close code and reason.
             */
            close: (closeInfo?: WebTransportCloseInfo): void => {
                this.terminate(closeInfo);
            },
        };

        this.transport = mockTransport as unknown as WebTransport;
    }

    /**
     * Record connection parameters, emit initial wire bytes if configured, and return mock WebTransport.
     *
     * @param url WebTransport server URL.
     * @param options WebTransport constructor options.
     * @returns Mock WebTransport session instance.
     */
    public attachConnection(url: string, options?: WebTransportOptions): WebTransport {
        this.lastCapturedUrl = url;
        this.lastCapturedOptions = options;
        if (this.initialStreamBytes !== null) {
            const initialStream: controllableByteStream = this.openIncomingUnidirectionalStream();
            initialStream.push(this.initialStreamBytes);
            initialStream.close();
        }
        return this.transport;
    }

    /**
     * Simulate remote server closure of the WebTransport session.
     *
     * @param closeInfo Optional WebTransport close code and reason.
     */
    public simulateRemoteClose(closeInfo?: WebTransportCloseInfo): void {
        this.terminate(closeInfo);
    }

    /**
     * Push an inbound datagram chunk toward the connected client.
     *
     * @param chunk Datagram frame bytes.
     */
    public pushInboundDatagram(chunk: Uint8Array): void {
        this.datagramInbound.push(chunk);
    }

    /**
     * Open a server-initiated unidirectional stream toward the client.
     *
     * @returns Controllable byte stream pushed into incomingUnidirectionalStreams.
     */
    public openIncomingUnidirectionalStream(): controllableByteStream {
        const stream: controllableByteStream = createControllableByteStream();
        this.openServerStreams.push(stream);
        if (this.unidiListController !== null) {
            this.unidiListController.enqueue(stream.stream);
        }
        return stream;
    }

    /**
     * Open a server-initiated bidirectional stream toward the client.
     *
     * @returns Controllable readable byte stream paired with a sink writable stream.
     */
    public openIncomingBidirectionalStream(): controllableByteStream {
        const readableControl: controllableByteStream = createControllableByteStream();
        this.openServerStreams.push(readableControl);
        if (this.bidiListController !== null) {
            this.bidiListController.enqueue({
                readable: readableControl.stream,
                writable: new WritableStream<Uint8Array>(),
            });
        }
        return readableControl;
    }

    /**
     * Close inbound streams and settle the WebTransport closed promise once.
     *
     * @param closeInfo Optional WebTransport close code and reason.
     */
    private terminate(closeInfo?: WebTransportCloseInfo): void {
        if (this.isClosed) {
            return;
        }
        this.isClosed = true;
        this.closeCount += 1;
        this.datagramInbound.close();
        for (const stream of this.openServerStreams) {
            stream.close();
        }
        if (this.unidiListController !== null) {
            try {
                this.unidiListController.close();
            } catch {
                // Ignore already closed stream list.
            }
        }
        if (this.bidiListController !== null) {
            try {
                this.bidiListController.close();
            } catch {
                // Ignore already closed stream list.
            }
        }
        if (this.resolveClosed !== null) {
            this.resolveClosed(closeInfo ?? {});
        }
    }
}

/**
 * Mock globalThis.WebTransport with an endpoint instance for the duration of action.
 *
 * @param endpoint Active mock transport endpoint.
 * @param action Async test body executing while globalThis.WebTransport is mocked.
 * @returns Promise settling after restoring globalThis.WebTransport.
 */
export async function withMockedWebTransport(
    endpoint: mockTransportEndpoint,
    action: () => Promise<void>,
): Promise<void> {
    const originalDescriptor: PropertyDescriptor | undefined = Object.getOwnPropertyDescriptor(
        globalThis,
        "WebTransport",
    );

    /**
     * Construct a mock WebTransport session bound to endpoint.
     *
     * @param url WebTransport server URL.
     * @param options WebTransport constructor options.
     * @returns Mock WebTransport session.
     */
    function mockWebTransport(url: string, options?: WebTransportOptions): WebTransport {
        return endpoint.attachConnection(url, options);
    }

    Object.defineProperty(globalThis, "WebTransport", {
        value: mockWebTransport,
        configurable: true,
        writable: true,
    });

    try {
        await action();
    } finally {
        if (originalDescriptor !== undefined) {
            Object.defineProperty(globalThis, "WebTransport", originalDescriptor);
        } else {
            Reflect.deleteProperty(globalThis, "WebTransport");
        }
    }
}

/**
 * Wait briefly in microtask/timer turns until condition evaluates to true.
 *
 * @param predicate Condition callback evaluated repeatedly until true.
 * @returns Promise resolving when condition becomes true.
 */
export async function waitUntil(predicate: () => boolean): Promise<void> {
    for (let attempt: number = 0; attempt < 400; ++attempt) {
        if (predicate()) {
            return;
        }
        await new Promise<void>(
            /**
             * Schedule next polling tick.
             *
             * @param resolve Timer promise resolver.
             */
            (resolve: () => void): void => {
                setTimeout(resolve, 2);
            },
        );
    }
    throw new Error("Timed out waiting for async condition");
}

/**
 * Connect a communication instance while globalThis.WebTransport is mocked to endpoint.
 *
 * @param endpoint Active mock transport endpoint.
 * @param url WebTransport server URL.
 * @param recorder Session event recorder callbacks.
 * @param options Optional connect settings.
 * @returns Connected and handshaken communication instance.
 */
export async function connectWithMock(
    endpoint: mockTransportEndpoint,
    url: string,
    recorder: recordedSessionEvents,
    options?: communicationOptions,
): Promise<communication> {
    const client: communication = new communication(
        recorder.onMessage,
        recorder.onError,
        recorder.onClose,
        options,
    );
    await withMockedWebTransport(endpoint, async (): Promise<void> => {
        await client.connect(url);
    });
    return client;
}

/**
 * Connect and mutually handshake two live communication instances over in-memory transport pipes.
 *
 * @param seedA Seed byte used when optionsA omits nodeIdentifier.
 * @param seedB Seed byte used when optionsB omits nodeIdentifier.
 * @param optionsA Optional connect settings for clientA.
 * @param optionsB Optional connect settings for clientB.
 * @returns Connected communication pair with live bidirectional piping.
 */
export async function connectCommunicationPair(
    seedA: number,
    seedB: number,
    optionsA?: communicationOptions,
    optionsB?: communicationOptions,
): Promise<pairedSessions> {
    const rawIdentifierA: Uint8Array = (optionsA?.nodeIdentifier ?? makeNodeIdentifier(seedA));
    const rawIdentifierB: Uint8Array = (optionsB?.nodeIdentifier ?? makeNodeIdentifier(seedB));
    const nodeIdA: Uint8Array<ArrayBuffer> = new Uint8Array(rawIdentifierA);
    const nodeIdB: Uint8Array<ArrayBuffer> = new Uint8Array(rawIdentifierB);

    const endpointA: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(nodeIdB, 1, 4433));
    const recorderA: recordedSessionEvents = createSessionRecorder();
    const clientA: communication = await connectWithMock(
        endpointA,
        "https://peer-a.local:8443/sss",
        recorderA,
        {
            ...optionsA,
            nodeIdentifier: nodeIdA,
        },
    );

    assert.ok(endpointA.capturedReliableChunks.length >= 1);
    const handshakeFromA: Uint8Array = concatBytes(endpointA.capturedReliableChunks);

    const endpointB: mockTransportEndpoint = new mockTransportEndpoint(handshakeFromA);
    const recorderB: recordedSessionEvents = createSessionRecorder();
    const clientB: communication = await connectWithMock(
        endpointB,
        "https://peer-b.local:8443/sss",
        recorderB,
        {
            ...optionsB,
            nodeIdentifier: nodeIdB,
        },
    );

    assert.ok(endpointB.capturedReliableChunks.length >= 1);

    const pipeStreamAtoB: controllableByteStream = endpointB.openIncomingUnidirectionalStream();
    const pipeStreamBtoA: controllableByteStream = endpointA.openIncomingUnidirectionalStream();

    /**
     * Forward outbound reliable wire chunk from clientA into clientB.
     *
     * @param chunk Reliable wire bytes emitted by clientA.
     */
    endpointA.onOutboundReliableChunk = (chunk: Uint8Array): void => {
        pipeStreamAtoB.push(chunk);
    };
    /**
     * Forward outbound datagram wire chunk from clientA into clientB.
     *
     * @param chunk Unreliable datagram wire bytes emitted by clientA.
     */
    endpointA.onOutboundDatagram = (chunk: Uint8Array): void => {
        endpointB.pushInboundDatagram(chunk);
    };
    /**
     * Forward outbound reliable wire chunk from clientB into clientA.
     *
     * @param chunk Reliable wire bytes emitted by clientB.
     */
    endpointB.onOutboundReliableChunk = (chunk: Uint8Array): void => {
        pipeStreamBtoA.push(chunk);
    };
    /**
     * Forward outbound datagram wire chunk from clientB into clientA.
     *
     * @param chunk Unreliable datagram wire bytes emitted by clientB.
     */
    endpointB.onOutboundDatagram = (chunk: Uint8Array): void => {
        endpointA.pushInboundDatagram(chunk);
    };

    return {
        nodeIdA: nodeIdA,
        nodeIdB: nodeIdB,
        clientA: clientA,
        clientB: clientB,
        endpointA: endpointA,
        endpointB: endpointB,
        recorderA: recorderA,
        recorderB: recorderB,
        pipeStreamAtoB: pipeStreamAtoB,
        pipeStreamBtoA: pipeStreamBtoA,
    };
}
