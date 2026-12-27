import {
    type message,
    type reliabilityMode,
} from "../types.js";

import {
    decodeBase64Bytes,
    nodeIdentifierBytes,
} from "./utilities.js";
import { embeddedWasmBase64 } from "./wasmBinary.js";

interface rawWasmExports {
    memory: WebAssembly.Memory;
    _initialize: () => void;
    wasm_get_buffer_pointer: () => number;
    wasm_get_buffer_capacity: () => number;
    wasm_get_wire_output_pointer: () => number;
    wasm_get_wire_output_capacity: () => number;
    wasm_set_node_identifier: (wordZero: number, wordOne: number, wordTwo: number, wordThree: number) => number;
    wasm_encode_handshake: () => number;
    wasm_ingest_wire: (streamIdentifier: number, byteLength: number) => number;
    wasm_prepare_outbound: (topicLength: number, payloadLength: number, mode: number) => number;
    wasm_next_outbound_chunk: () => number;
    wasm_purge_stream: (streamIdentifier: number) => void;
}

export interface wasmRuntime {
    readonly exports: rawWasmExports;
    readonly transferBuffer: Uint8Array;
    readonly transferHeaderView: DataView;
    readonly outboundChunkBuffer: Uint8Array;
}

export interface decodedWireBatch {
    readonly messages: message[];
    readonly handshakeCompleted: boolean;
    readonly handshakeReply: Uint8Array | null;
}

const wasiBadFileDescriptor: number = 8;

const wasmStatusNone: number = 0;
const wasmStatusMessageReady: number = 1;
const wasmStatusMessageReadyMore: number = 2;
const wasmStatusHandshakeReplyReady: number = 3;
const wasmStatusHandshakeCompleted: number = 4;

const wasmHeaderBytes: number = 32;
const wasmTimestampOffset: number = 16;
const wasmTopicLengthOffset: number = 24;
const wasmPayloadLengthOffset: number = 28;

const textEncoder: TextEncoder = new TextEncoder();
const textDecoder: TextDecoder = new TextDecoder();

const wasmErrorMessages: Record<number, string> = {
    [-1]: "WASM protocol violation detected",
    [-2]: "WASM rejected invalid argument",
    [-3]: "WASM buffer bounds or state guard violated",
    [-4]: "WASM wire encoding failed",
};

let compiledWasmModulePromise: Promise<WebAssembly.Module> | null = null;

/**
 * Format a negative WASM status code into a descriptive error string.
 *
 * @param errorCode Negative status code returned by WASM.
 * @returns Human-readable error message.
 */
function describeWasmError(errorCode: number): string {
    return (wasmErrorMessages[errorCode] ?? `WASM operation failed with code ${String(errorCode)}`);
}

/**
 * Compile and cache the embedded WebAssembly module once across sessions.
 *
 * @returns Promise resolving to the compiled WebAssembly module.
 */
function getCompiledWasmModule(): Promise<WebAssembly.Module> {
    compiledWasmModulePromise ??= WebAssembly.compile(decodeBase64Bytes(embeddedWasmBase64)).catch(
        /**
         * Clear cached compilation failure so subsequent attempts can retry cleanly.
         *
         * @param compileError Compilation failure from WebAssembly.compile.
         * @returns Never returns because it rethrows the error.
         */
        (compileError: unknown): never => {
            compiledWasmModulePromise = null;
            throw compileError;
        },
    );
    return compiledWasmModulePromise;
}

/**
 * Instantiate the cached WASM module, register the local node identifier, and bind linear memory views.
 *
 * @param nodeIdentifier Validated non-zero 16-byte binary node identifier.
 * @returns Initialized WASM exports and linear memory views.
 */
export async function createWasmRuntime(nodeIdentifier: Uint8Array): Promise<wasmRuntime> {
    /**
     * Return WASI EBADF errno for unsupported descriptor operations.
     *
     * @returns WASI EBADF status code.
     */
    function unsupportedDescriptor(): number {
        return wasiBadFileDescriptor;
    }

    const compiledModule: WebAssembly.Module = await getCompiledWasmModule();
    const instance: WebAssembly.Instance = await WebAssembly.instantiate(
        compiledModule,
        {
            env: {
                /**
                 * Read monotonic clock milliseconds for WASM eviction timers.
                 *
                 * @returns Monotonic clock milliseconds.
                 */
                monotonic_milliseconds: (): number => performance.now(),
                /**
                 * Read wall-clock milliseconds for outbound message timestamps.
                 *
                 * @returns Unix epoch milliseconds.
                 */
                wall_clock_milliseconds: (): number => Date.now(),
            },
            wasi_snapshot_preview1: {
                fd_close: unsupportedDescriptor,
                fd_seek: unsupportedDescriptor,
                fd_write: unsupportedDescriptor,
                /**
                 * Abort execution if WASI proc_exit is called.
                 *
                 * @param exitCode Process exit code emitted by WASI.
                 */
                proc_exit: (exitCode: number): never => {
                    throw new Error(`WASM aborted with exit code ${String(exitCode)}`);
                },
            },
        },
    );

    const exports: rawWasmExports = instance.exports as unknown as rawWasmExports;
    exports._initialize();

    const identifierView: DataView = new DataView(
        nodeIdentifier.buffer,
        nodeIdentifier.byteOffset,
        nodeIdentifier.byteLength,
    );
    const resultCode: number = exports.wasm_set_node_identifier(
        identifierView.getUint32(0, true),
        identifierView.getUint32(4, true),
        identifierView.getUint32(8, true),
        identifierView.getUint32(12, true),
    );
    if (resultCode < 0) {
        throw new Error(describeWasmError(resultCode));
    }

    const bufferPointer: number = (exports.wasm_get_buffer_pointer() >>> 0);
    const bufferCapacity: number = (exports.wasm_get_buffer_capacity() >>> 0);
    const outboundPointer: number = (exports.wasm_get_wire_output_pointer() >>> 0);
    const outboundCapacity: number = (exports.wasm_get_wire_output_capacity() >>> 0);

    return {
        exports: exports,
        transferBuffer: new Uint8Array(exports.memory.buffer, bufferPointer, bufferCapacity),
        transferHeaderView: new DataView(exports.memory.buffer, bufferPointer, bufferCapacity),
        outboundChunkBuffer: new Uint8Array(exports.memory.buffer, outboundPointer, outboundCapacity),
    };
}

interface encodedOutgoingLengths {
    readonly topicLength: number;
    readonly payloadLength: number;
}

/**
 * Write an outgoing topic and binary or UTF-8 string payload into transferBuffer ahead of wasm_prepare_outbound.
 *
 * Outbound layout in transferBuffer:
 * - [0 .. topicLength): UTF-8 topic bytes
 * - [topicLength .. topicLength + payloadLength): raw payload bytes
 *
 * @param runtime Bound WASM runtime instance.
 * @param topic Topic subject string.
 * @param payload Binary message payload bytes or UTF-8 text string.
 * @returns Written UTF-8 topic and payload byte lengths.
 */
function writeOutgoingToBuffer(
    runtime: wasmRuntime,
    topic: string,
    payload: Uint8Array | string,
): encodedOutgoingLengths {
    const encodedTopic: TextEncoderEncodeIntoResult = textEncoder.encodeInto(topic, runtime.transferBuffer);
    if (encodedTopic.read !== topic.length) {
        throw new Error("Outgoing topic and payload exceed shared WASM buffer capacity");
    }

    if (typeof payload === "string") {
        const encodedPayload: TextEncoderEncodeIntoResult = textEncoder.encodeInto(
            payload,
            runtime.transferBuffer.subarray(encodedTopic.written),
        );
        if (encodedPayload.read !== payload.length) {
            throw new Error("Outgoing topic and payload exceed shared WASM buffer capacity");
        }
        return {
            topicLength: encodedTopic.written,
            payloadLength: encodedPayload.written,
        };
    }

    if ((encodedTopic.written + payload.byteLength) > runtime.transferBuffer.byteLength) {
        throw new Error("Outgoing topic and payload exceed shared WASM buffer capacity");
    }

    runtime.transferBuffer.set(payload, encodedTopic.written);
    return {
        topicLength: encodedTopic.written,
        payloadLength: payload.byteLength,
    };
}

/**
 * Ask WASM for the next encoded wire chunk or handshake reply stored in outboundChunkBuffer.
 *
 * Outbound chunk layout in outboundChunkBuffer:
 * - [0 .. wireLength): serialized wire frame bytes
 *
 * @param runtime Bound WASM runtime instance.
 * @returns Copied wire chunk bytes, or null when no more chunks remain.
 */
function readNextOutboundChunk(runtime: wasmRuntime): Uint8Array | null {
    const wireLength: number = runtime.exports.wasm_next_outbound_chunk();
    if (wireLength < 0) {
        throw new Error(describeWasmError(wireLength));
    }
    if (wireLength === 0) {
        return null;
    }
    return runtime.outboundChunkBuffer.slice(0, wireLength);
}

/**
 * Extract one completed inbound message written by WASM into transferBuffer.
 *
 * Decoded inbound layout in transferBuffer:
 * - [0 .. 16): sourceNodeIdentifier
 * - [16 .. 24): timestampMilliseconds (int64 little-endian)
 * - [24 .. 28): topicLength (uint32 little-endian)
 * - [28 .. 32): payloadLength (uint32 little-endian)
 * - [32 .. 32 + topicLength): UTF-8 topic bytes
 * - [32 + topicLength .. +payloadLength): raw payload bytes
 *
 * @param runtime Bound WASM runtime instance.
 * @returns Decoded inbound message copied out of linear memory.
 */
function readDecodedMessageFromBuffer(runtime: wasmRuntime): message {
    const topicLength: number = runtime.transferHeaderView.getUint32(wasmTopicLengthOffset, true);
    const payloadLength: number = runtime.transferHeaderView.getUint32(wasmPayloadLengthOffset, true);
    const topicEnd: number = (wasmHeaderBytes + topicLength);

    return {
        sourceNodeIdentifier: runtime.transferBuffer.slice(0, nodeIdentifierBytes),
        timestampMilliseconds: runtime.transferHeaderView.getBigInt64(wasmTimestampOffset, true),
        topic: textDecoder.decode(runtime.transferBuffer.subarray(wasmHeaderBytes, topicEnd)),
        payload: runtime.transferBuffer.slice(topicEnd, (topicEnd + payloadLength)),
    };
}

/**
 * Encode an outgoing topic and binary or UTF-8 string payload into serialized wire frames via WASM linear memory.
 *
 * @param runtime Bound WASM runtime instance.
 * @param topic Topic subject string.
 * @param payload Binary message payload bytes or UTF-8 text string.
 * @param mode Target delivery reliability mode.
 * @returns Serialized wire frames ready for WebTransport transmission.
 */
export function encodeWireFrames(
    runtime: wasmRuntime,
    topic: string,
    payload: Uint8Array | string,
    mode: reliabilityMode,
): Uint8Array[] {
    const encodedLengths: encodedOutgoingLengths = writeOutgoingToBuffer(runtime, topic, payload);
    const plannedChunks: number = runtime.exports.wasm_prepare_outbound(
        (encodedLengths.topicLength >>> 0),
        (encodedLengths.payloadLength >>> 0),
        mode
    );
    if (plannedChunks <= 0) {
        throw new Error(describeWasmError(plannedChunks));
    }

    const frames: Uint8Array[] = [];
    for (let chunk: Uint8Array | null = readNextOutboundChunk(runtime); chunk !== null; chunk = readNextOutboundChunk(runtime)) {
        frames.push(chunk);
    }

    if (frames.length !== plannedChunks) {
        throw new Error(`Expected ${String(plannedChunks)} encoded chunks but emitted ${String(frames.length)}`);
    }

    return frames;
}

/**
 * Encode the local client handshake frame into outboundChunkBuffer and return a copy for immediate transmission.
 *
 * @param runtime Bound WASM runtime instance.
 * @returns Serialized varint-prefixed handshake frame bytes.
 */
export function encodeHandshakeFrame(runtime: wasmRuntime): Uint8Array {
    const wireLength: number = runtime.exports.wasm_encode_handshake();
    if (wireLength <= 0) {
        throw new Error(describeWasmError(wireLength));
    }
    return runtime.outboundChunkBuffer.slice(0, wireLength);
}

/**
 * Feed incoming wire bytes into transferBuffer[0 .. bytes.byteLength) and extract decoded messages and handshake replies.
 *
 * @param runtime Bound WASM runtime instance.
 * @param streamIdentifier Stream identifier or zero for datagrams.
 * @param bytes Incoming wire chunk bytes.
 * @returns Decoded messages, handshake completion flag, and optional reactive handshake reply frame.
 */
export function decodeWireChunk(
    runtime: wasmRuntime,
    streamIdentifier: number,
    bytes: Uint8Array,
): decodedWireBatch {
    if (bytes.byteLength > runtime.transferBuffer.byteLength) {
        throw new Error(
            `Incoming wire buffer (${String(bytes.byteLength)} bytes) exceeds shared buffer capacity (${String(runtime.transferBuffer.byteLength)} bytes)`,
        );
    }

    // Write raw wire bytes at transferBuffer[0 .. bytes.byteLength); WASM overwrites it with any decoded messages.
    runtime.transferBuffer.set(bytes, 0);

    const messages: message[] = [];
    let handshakeCompleted: boolean = false;
    let handshakeReply: Uint8Array | null = null;
    let status: number = runtime.exports.wasm_ingest_wire((streamIdentifier >>> 0), (bytes.byteLength >>> 0));

    while (status !== wasmStatusNone) {
        if (status < 0) {
            throw new Error(describeWasmError(status));
        }
        if (status === wasmStatusHandshakeReplyReady) {
            const replyChunk: Uint8Array | null = readNextOutboundChunk(runtime);
            if (replyChunk === null) {
                throw new Error(describeWasmError(0));
            }
            handshakeReply = replyChunk;
            handshakeCompleted = true;
            status = runtime.exports.wasm_ingest_wire(0, 0);
            continue;
        }
        if (status === wasmStatusHandshakeCompleted) {
            handshakeCompleted = true;
            status = runtime.exports.wasm_ingest_wire(0, 0);
            continue;
        }
        if ((status === wasmStatusMessageReady) || (status === wasmStatusMessageReadyMore)) {
            messages.push(readDecodedMessageFromBuffer(runtime));
            status = ((status === wasmStatusMessageReadyMore) ? runtime.exports.wasm_ingest_wire(0, 0) : wasmStatusNone);
            continue;
        }
        throw new Error(`Unexpected WASM ingest status code: ${String(status)}`);
    }

    return {
        messages: messages,
        handshakeCompleted: handshakeCompleted,
        handshakeReply: handshakeReply,
    };
}

/**
 * Release incomplete reassembly contexts and stream decoder buffers for a closed incoming stream.
 *
 * @param runtime Bound WASM runtime instance.
 * @param streamIdentifier Non-zero monotonic stream identifier that reached end-of-stream.
 */
export function purgeWireStream(runtime: wasmRuntime, streamIdentifier: number): void {
    if (streamIdentifier === 0) {
        return;
    }
    runtime.exports.wasm_purge_stream(streamIdentifier >>> 0);
}
