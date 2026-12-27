import {
    reliabilityMode,
    type message,
} from "../types.js";

import { normalizeError } from "./utilities.js";
import {
    decodeWireChunk,
    encodeHandshakeFrame,
    encodeWireFrames,
    purgeWireStream,
    type decodedWireBatch,
    type wasmRuntime,
} from "./wasmRuntime.js";

interface handshakeWaiter {
    resolve: () => void;
    reject: (error: Error) => void;
}

/**
 * Lifecycle callbacks bound to one active transportSession instance.
 */
export interface transportSessionHandlers {
    onMessage: (inboundMessage: message) => void;
    onError: (error: Error) => void;
    onClosing: () => void;
    onClosed: (closeInformation: WebTransportCloseInfo | undefined) => void;
}

const maximumStreamIdentifier: number = 0xFFFFFFFF;

/**
 * Single-use WebTransport session owning stream readers, writers, handshake state, and teardown.
 */
export class transportSession {
    private readonly wasm: wasmRuntime;
    private readonly transport: WebTransport;
    private readonly reliableWriter: WritableStreamDefaultWriter<Uint8Array>;
    private readonly datagramWriter: WritableStreamDefaultWriter<Uint8Array>;
    private readonly activeReaders: Set<ReadableStreamDefaultReader<unknown>> = new Set<ReadableStreamDefaultReader<unknown>>();
    private readonly readerTasks: Set<Promise<void>> = new Set<Promise<void>>();

    private handlers: transportSessionHandlers | null = null;
    private reliableWriteChain: Promise<void> = Promise.resolve();
    private nextStreamIdentifier: number = 1;
    private handshakeCompleted: boolean = false;
    private handshakeWaiter: handshakeWaiter | null = null;
    private closing: boolean = false;
    private closingPromise: Promise<void> | null = null;
    private fatalError: Error | null = null;

    /**
     * Construct a transportSession from an already ready WebTransport connection and reliable stream.
     *
     * @param wasm Initialized WASM runtime bound to the local node identifier.
     * @param transport Connected WebTransport instance.
     * @param reliableStream Outbound unidirectional stream used for reliable frames and handshake replies.
     */
    private constructor(
        wasm: wasmRuntime,
        transport: WebTransport,
        reliableStream: WritableStream<Uint8Array>,
    ) {
        this.wasm = wasm;
        this.transport = transport;
        this.reliableWriter = reliableStream.getWriter();
        this.datagramWriter = (transport.datagrams.writable as WritableStream<Uint8Array>).getWriter();
    }

    /**
     * Open a WebTransport connection, await readiness within timeoutMilliseconds, and create its outbound reliable stream.
     *
     * @param url WebTransport server URL.
     * @param wasm Initialized WASM runtime bound to the local node identifier.
     * @param certificateHashes Optional pinned server certificate SHA-256 digests.
     * @param timeoutMilliseconds Maximum time in milliseconds to wait for transport readiness and reliable stream creation.
     * @param abortSignal Optional external signal that cancels opening the WebTransport session.
     * @returns Newly opened transportSession instance ready to start.
     */
    public static async open(
        url: string,
        wasm: wasmRuntime,
        certificateHashes: WebTransportHash[] | undefined,
        timeoutMilliseconds: number,
        abortSignal?: AbortSignal,
    ): Promise<transportSession> {
        if (abortSignal?.aborted === true) {
            const reason: unknown = abortSignal.reason;
            throw ((reason !== undefined) ? normalizeError(reason) : new Error("WebTransport closed before connection completed"));
        }

        const transportOptions: WebTransportOptions = ((certificateHashes !== undefined)
            ? {
                serverCertificateHashes: certificateHashes,
            }
            : {});

        const transport: WebTransport = new WebTransport(url, transportOptions);

        let reliableStream: WritableStream<Uint8Array>;
        try {
            reliableStream = await transportSession.openReliableStream(transport, timeoutMilliseconds, abortSignal);
        } catch (connectionError: unknown) {
            try {
                transport.close();
            } catch {
                // Ignore close error on failed transport startup.
            }
            throw normalizeError(connectionError);
        }

        return new transportSession(wasm, transport, reliableStream);
    }

    /**
     * Await transport readiness and create the outbound reliable stream while enforcing timeout and abort signal.
     *
     * @param transport Newly constructed WebTransport instance.
     * @param timeoutMilliseconds Maximum wait time in milliseconds.
     * @param abortSignal Optional external signal cancelling connection startup.
     * @returns Outbound unidirectional reliable WritableStream.
     */
    private static openReliableStream(
        transport: WebTransport,
        timeoutMilliseconds: number,
        abortSignal?: AbortSignal,
    ): Promise<WritableStream<Uint8Array>> {
        return new Promise<WritableStream<Uint8Array>>(
            /**
             * Race transport readiness and stream creation against timeout and abortSignal.
             *
             * @param resolve Stream creation resolver.
             * @param reject Startup failure rejector.
             */
            (resolve: (stream: WritableStream<Uint8Array>) => void, reject: (error: Error) => void): void => {
                let settled: boolean = false;
                let timeoutHandle: ReturnType<typeof setTimeout> | undefined = undefined;
                let handleAbort: (() => void) | null = null;

                /**
                 * Release timeout and abort event resources once startup settles.
                 */
                const cleanup: () => void = (): void => {
                    clearTimeout(timeoutHandle);
                    if ((abortSignal !== undefined) && (handleAbort !== null)) {
                        abortSignal.removeEventListener("abort", handleAbort);
                    }
                };

                /**
                 * Reject startup promise once and clean up timers and listeners.
                 *
                 * @param error Startup failure reason.
                 */
                const settleReject: (error: Error) => void = (error: Error): void => {
                    if (settled) {
                        return;
                    }
                    settled = true;
                    cleanup();
                    reject(error);
                };

                /**
                 * Resolve startup promise once and clean up timers and listeners.
                 *
                 * @param stream Created outbound unidirectional stream.
                 */
                const settleResolve: (stream: WritableStream<Uint8Array>) => void = (stream: WritableStream<Uint8Array>): void => {
                    if (settled) {
                        return;
                    }
                    settled = true;
                    cleanup();
                    resolve(stream);
                };

                timeoutHandle = setTimeout(
                    /**
                     * Reject startup if WebTransport readiness exceeds timeoutMilliseconds.
                     */
                    (): void => {
                        settleReject(
                            new Error(`Timed out after ${String(timeoutMilliseconds)} milliseconds opening WebTransport connection`),
                        );
                    },
                    timeoutMilliseconds,
                );

                if (abortSignal !== undefined) {
                    /**
                     * Reject startup immediately when abortSignal fires.
                     */
                    handleAbort = (): void => {
                        const reason: unknown = abortSignal.reason;
                        settleReject((reason !== undefined) ? normalizeError(reason) : new Error("WebTransport closed before connection completed"));
                    };
                    abortSignal.addEventListener("abort", handleAbort, {
                        once: true,
                    });
                }

                void (async (): Promise<void> => {
                    try {
                        await transport.ready;
                        const stream: unknown = await transport.createUnidirectionalStream();
                        settleResolve(stream as WritableStream<Uint8Array>);
                    } catch (connectionError: unknown) {
                        settleReject(normalizeError(connectionError));
                    }
                })();
            },
        );
    }

    /**
     * Check whether this session has completed handshake and has not begun closing.
     *
     * @returns True when open and handshaken.
     */
    public get isOpen(): boolean {
        return (!this.closing && this.handshakeCompleted);
    }

    /**
     * Check whether teardown has started for this session.
     *
     * @returns True once close has been initiated.
     */
    public get isClosing(): boolean {
        return this.closing;
    }

    /**
     * Bind lifecycle handlers and start WebTransport reader loops alongside closure monitoring.
     *
     * @param handlers Callbacks invoked for inbound messages, fatal errors, and teardown transitions.
     */
    public start(handlers: transportSessionHandlers): void {
        if (this.handlers !== null) {
            throw new Error("Transport session has already been started");
        }

        this.handlers = handlers;

        this.trackReaderTask(
            this.consumeStream(
                this.transport.datagrams.readable,
                /**
                 * Ingest incoming unreliable datagram chunk bytes.
                 *
                 * @param chunk Raw datagram chunk bytes.
                 */
                (chunk: unknown): void => {
                    this.ingestChunk(0, chunk);
                },
            ),
        );
        this.trackReaderTask(
            this.consumeStream(
                this.transport.incomingUnidirectionalStreams,
                /**
                 * Start a byte reader for an incoming unidirectional stream.
                 *
                 * @param stream Incoming unidirectional byte stream.
                 */
                (stream: unknown): void => {
                    this.spawnStreamReader(stream);
                },
            ),
        );
        this.trackReaderTask(
            this.consumeStream(
                this.transport.incomingBidirectionalStreams,
                /**
                 * Start a byte reader for an incoming bidirectional stream.
                 *
                 * @param stream Incoming bidirectional stream pair.
                 */
                (stream: unknown): void => {
                    this.spawnStreamReader((stream as WebTransportBidirectionalStream).readable);
                },
            ),
        );

        void this.monitorTransportClosed();
    }

    /**
     * Send the local client handshake frame and wait until the peer handshake arrives and all reply writes finish.
     *
     * @param timeoutMilliseconds Maximum wait time in milliseconds.
     * @returns Promise resolving on handshake completion or rejecting on timeout, error, or close.
     */
    public async completeHandshake(timeoutMilliseconds: number): Promise<void> {
        this.ensureHandshakeActive();

        const localHandshakeFrame: Uint8Array = encodeHandshakeFrame(this.wasm);
        const handshakeWrite: Promise<void> = this.writeReliable([localHandshakeFrame]);
        await handshakeWrite;

        this.ensureHandshakeActive();

        if (!this.handshakeCompleted) {
            let timeoutHandle: ReturnType<typeof setTimeout> | undefined = undefined;
            try {
                await new Promise<void>(
                    /**
                     * Register pending handshake completion and timeout handlers.
                     *
                     * @param resolve Handshake success resolver.
                     * @param reject Handshake failure rejector.
                     */
                    (resolve: () => void, reject: (error: Error) => void): void => {
                        this.handshakeWaiter = {
                            resolve: resolve,
                            reject: reject,
                        };
                        timeoutHandle = setTimeout(
                            /**
                             * Reject handshake waiter on timeout expiration.
                             */
                            (): void => {
                                reject(new Error(`Timed out after ${String(timeoutMilliseconds)} milliseconds waiting for WebTransport peer handshake`));
                            },
                            timeoutMilliseconds,
                        );
                    },
                );
            } finally {
                clearTimeout(timeoutHandle);
                this.handshakeWaiter = null;
            }
        }

        await this.reliableWriteChain;
    }

    /**
     * Throw if a fatal error or close transition occurred while awaiting handshake completion.
     */
    private ensureHandshakeActive(): void {
        if (this.fatalError !== null) {
            throw this.fatalError;
        }
        if (this.closing) {
            throw new Error("WebTransport closed before handshake completed");
        }
    }

    /**
     * Encode an outgoing message and transmit its wire frames asynchronously over WebTransport.
     *
     * @param topic Topic subject string.
     * @param payload Binary payload bytes or UTF-8 text string.
     * @param mode Target delivery reliability mode.
     * @returns Promise resolving after WebTransport accepts all frames of the message.
     */
    public async send(
        topic: string,
        payload: Uint8Array | string,
        mode: reliabilityMode,
    ): Promise<void> {
        if (this.closing) {
            throw new Error("Communication connection is closed");
        }

        const frames: Uint8Array[] = encodeWireFrames(this.wasm, topic, payload, mode);
        if (mode === reliabilityMode.reliable) {
            await this.writeReliable(frames);
            return;
        }

        try {
            for (const frame of frames) {
                await this.datagramWriter.write(frame);
            }
        } catch (writeError: unknown) {
            const error: Error = normalizeError(writeError);
            this.fail(error);
            throw error;
        }
    }

    /**
     * Run idempotent teardown, cancelling readers, closing writers and transport, and notifying handlers.
     *
     * @param closeInformation Optional WebTransport close code and reason.
     * @returns Promise resolving after cleanup finishes.
     */
    public close(closeInformation?: WebTransportCloseInfo): Promise<void> {
        if (this.closingPromise !== null) {
            return this.closingPromise;
        }

        this.closing = true;
        this.handlers?.onClosing();
        this.closingPromise = this.performClose(closeInformation);
        return this.closingPromise;
    }

    /**
     * Close WebTransport first to unblock streams, abort writers, cancel readers, await reader exit, and notify onClosed.
     *
     * @param closeInformation Optional WebTransport close code and reason.
     * @returns Promise resolving when all teardown tasks settle.
     */
    private async performClose(closeInformation?: WebTransportCloseInfo): Promise<void> {
        this.handshakeCompleted = false;
        this.handshakeWaiter?.reject(new Error("WebTransport closed before handshake completed"));

        try {
            if (closeInformation !== undefined) {
                this.transport.close(closeInformation);
            } else {
                this.transport.close();
            }
        } catch {
            // Ignore redundant close calls on an already terminated transport.
        }

        const cancelPromises: Promise<void>[] = [];
        for (const reader of this.activeReaders) {
            cancelPromises.push(reader.cancel().catch(
                /**
                 * Ignore stream cancellation errors during teardown.
                 */
                (): void => {
                    return;
                },
            ));
        }

        const reliableAbort: Promise<void> = this.reliableWriter.abort().catch(
            /**
             * Ignore reliable writer abort errors during teardown.
             */
            (): void => {
                return;
            },
        );
        const datagramAbort: Promise<void> = this.datagramWriter.abort().catch(
            /**
             * Ignore datagram writer abort errors during teardown.
             */
            (): void => {
                return;
            },
        );

        await Promise.allSettled([
            ...cancelPromises,
            reliableAbort,
            datagramAbort,
        ]);

        await Promise.allSettled(Array.from(this.readerTasks));
        this.handlers?.onClosed(closeInformation);
    }

    /**
     * Register an async reader task and remove it once settled so long-lived sessions never leak finished tasks.
     *
     * @param task Async reader loop promise.
     */
    private trackReaderTask(task: Promise<void>): void {
        this.readerTasks.add(task);
        void task.finally(
            /**
             * Remove settled reader task from tracking set.
             */
            (): void => {
                this.readerTasks.delete(task);
            },
        );
    }

    /**
     * Monitor WebTransport closure to run cleanup or report abnormal termination.
     *
     * @returns Promise that resolves once closure handling completes.
     */
    private async monitorTransportClosed(): Promise<void> {
        try {
            const closeInformation: WebTransportCloseInfo = await this.transport.closed;
            if (!this.closing) {
                await this.close(closeInformation);
            }
        } catch (closeError: unknown) {
            this.fail(normalizeError(closeError));
        }
    }

    /**
     * Write reliable frames sequentially onto the serialized reliable stream chain.
     *
     * @param frames Encoded reliable wire frames to write in order.
     * @returns Promise settling when all frames in this batch finish writing.
     */
    private writeReliable(frames: Uint8Array[]): Promise<void> {
        /**
         * Write queued reliable frames sequentially after prior writes finish.
         *
         * @returns Promise resolving after all frames are written.
         */
        const writeOperation: Promise<void> = this.reliableWriteChain.then(async (): Promise<void> => {
            for (const frame of frames) {
                if (this.closing) {
                    throw new Error("Communication connection is closed");
                }
                await this.reliableWriter.write(frame);
            }
        });

        this.reliableWriteChain = writeOperation.catch(
            /**
             * Trigger fatal session shutdown on write failure without leaking unhandled rejections.
             *
             * @param writeError Fatal write failure from WebTransport writer.
             */
            (writeError: unknown): void => {
                this.fail(normalizeError(writeError));
            },
        );

        return writeOperation;
    }

    /**
     * Spawn a chunk reader loop for one newly accepted incoming WebTransport stream.
     *
     * @param readable Readable byte stream to consume.
     */
    private spawnStreamReader(readable: unknown): void {
        const streamIdentifier: number = this.nextStreamIdentifier;
        this.nextStreamIdentifier = ((streamIdentifier >= maximumStreamIdentifier) ? 1 : (streamIdentifier + 1));

        this.trackReaderTask(
            this.consumeStream(
                readable,
                /**
                 * Ingest wire chunk bytes belonging to streamIdentifier.
                 *
                 * @param chunk Raw byte chunk read from WebTransport.
                 */
                (chunk: unknown): void => {
                    this.ingestChunk(streamIdentifier, chunk);
                },
                /**
                 * Release WASM decoder and reassembly state when this stream closes.
                 */
                (): void => {
                    purgeWireStream(this.wasm, streamIdentifier);
                },
            ),
        );
    }

    /**
     * Read items from any Web ReadableStream until end-of-stream, close, or fatal error.
     *
     * @param source ReadableStream yielding chunks or incoming stream handles.
     * @param onItem Synchronous callback invoked for each read item.
     * @param onDone Optional cleanup callback invoked after the reader terminates and releases its lock.
     * @returns Promise resolving when consumption terminates.
     */
    private async consumeStream(
        source: unknown,
        onItem: (item: unknown) => void,
        onDone?: () => void,
    ): Promise<void> {
        const reader: ReadableStreamDefaultReader<unknown> = (source as ReadableStream<unknown>).getReader();
        this.activeReaders.add(reader);
        try {
            for (; ;) {
                const result: ReadableStreamReadResult<unknown> = await reader.read();
                if (result.done || this.closing) {
                    break;
                }
                onItem(result.value);
            }
        } catch (streamError: unknown) {
            this.fail(normalizeError(streamError));
        } finally {
            this.activeReaders.delete(reader);
            reader.releaseLock();
            onDone?.();
        }
    }

    /**
     * Decode incoming wire bytes via WASM, send handshake replies, and forward decoded messages.
     *
     * @param streamIdentifier Stream identifier or zero for datagrams.
     * @param chunk Raw incoming wire chunk value.
     */
    private ingestChunk(streamIdentifier: number, chunk: unknown): void {
        const bytes: Uint8Array = chunk as Uint8Array;
        if (bytes.byteLength === 0) {
            return;
        }

        const decoded: decodedWireBatch = decodeWireChunk(this.wasm, streamIdentifier, bytes);

        if (decoded.handshakeReply !== null) {
            void this.writeReliable([decoded.handshakeReply]);
        }
        if (decoded.handshakeCompleted) {
            this.handshakeCompleted = true;
            this.handshakeWaiter?.resolve();
        }

        for (const decodedMessage of decoded.messages) {
            this.handlers?.onMessage(decodedMessage);
        }
    }

    /**
     * Record the first fatal error, notify onError once, reject any pending handshake, and start teardown.
     *
     * @param error Fatal transport or protocol error.
     */
    private fail(error: Error): void {
        if (this.closing) {
            return;
        }

        this.handshakeCompleted = false;

        if (this.fatalError === null) {
            this.fatalError = error;
            this.handlers?.onError(error);
        }

        this.handshakeWaiter?.reject(error);
        void this.close();
    }
}
