import assert from "node:assert/strict";
import test from "node:test";

import {
    reliabilityMode,
    type message,
} from "@sss/sss-communication";

import {
    concatBytes,
    connectCommunicationPair,
    waitUntil,
    type controllableByteStream,
    type pairedSessions,
} from "./harness.js";

/**
 * Verify multi-chunk reliable/unreliable round-trips, split interleaved streams, coalesced reads, and closed-send rejection.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testMultiChunkInterleavedAndCoalescedRoundTrips(): Promise<void> {
    const pair: pairedSessions = await connectCommunicationPair(0x40, 0x50);
    const largeWireChunks: Uint8Array[] = [];
    const smallStream2WireChunks: Uint8Array[] = [];
    const burstOneChunks: Uint8Array[] = [];
    const burstTwoChunks: Uint8Array[] = [];

    /**
     * Collect clientA outbound reliable chunks into activeWireBucket instead of immediate forwarding.
     */
    let activeWireBucket: Uint8Array[] = largeWireChunks;
    /**
     * Record reliable wire chunks emitted by clientA into activeWireBucket.
     *
     * @param chunk Raw reliable wire chunk emitted by clientA.
     */
    pair.endpointA.onOutboundReliableChunk = (chunk: Uint8Array): void => {
        activeWireBucket.push(chunk);
    };

    const largePayload: Uint8Array = new Uint8Array(220 * 1024);
    for (let index: number = 0; index < largePayload.byteLength; ++index) {
        largePayload[index] = (((index * 31) + 7) & 0xFF);
    }
    await pair.clientA.send("telemetry/large-stream", largePayload, reliabilityMode.reliable);
    assert.ok(largeWireChunks.length >= 4);

    activeWireBucket = smallStream2WireChunks;
    const stream2Payload: Uint8Array = new TextEncoder().encode("parallel stream 2 msg");
    await pair.clientA.send("control/stream2", stream2Payload, reliabilityMode.reliable);

    activeWireBucket = burstOneChunks;
    await pair.clientA.send("burst/one", new Uint8Array([10, 20]), reliabilityMode.reliable);

    activeWireBucket = burstTwoChunks;
    await pair.clientA.send("burst/two", new Uint8Array([30, 40, 50]), reliabilityMode.reliable);

    const mergedLarge: Uint8Array = concatBytes(largeWireChunks);
    const mergedStream2: Uint8Array = concatBytes(smallStream2WireChunks);
    const splitPoint1: number = 13;
    const splitPoint2: number = (mergedLarge.byteLength - 5);

    const incomingStream1: controllableByteStream = pair.endpointB.openIncomingUnidirectionalStream();
    const incomingStream2: controllableByteStream = pair.endpointB.openIncomingUnidirectionalStream();

    incomingStream1.push(mergedLarge.subarray(0, splitPoint1));
    incomingStream2.push(mergedStream2.subarray(0, 7));
    incomingStream1.push(mergedLarge.subarray(splitPoint1, splitPoint2));
    incomingStream2.push(mergedStream2.subarray(7));
    incomingStream2.close();

    await waitUntil((): boolean => (pair.recorderB.receivedMessages.length === 1));
    const deliveredStream2: message | undefined = pair.recorderB.receivedMessages.at(0);
    assert.notEqual(deliveredStream2, undefined);
    if (deliveredStream2 !== undefined) {
        assert.equal(deliveredStream2.topic, "control/stream2");
        assert.deepEqual(deliveredStream2.payload, stream2Payload);
    }

    incomingStream1.push(mergedLarge.subarray(splitPoint2));
    incomingStream1.close();

    await waitUntil((): boolean => (pair.recorderB.receivedMessages.length === 2));
    const deliveredStream1: message | undefined = pair.recorderB.receivedMessages.at(1);
    assert.notEqual(deliveredStream1, undefined);
    if (deliveredStream1 !== undefined) {
        assert.equal(deliveredStream1.topic, "telemetry/large-stream");
        assert.deepEqual(deliveredStream1.payload, largePayload);
        assert.deepEqual(deliveredStream1.sourceNodeIdentifier, pair.nodeIdA);
    }

    const coalescedBurst: Uint8Array = concatBytes([
        ...burstOneChunks,
        ...burstTwoChunks,
    ]);
    const incomingStream3: controllableByteStream = pair.endpointB.openIncomingUnidirectionalStream();
    incomingStream3.push(coalescedBurst);
    incomingStream3.close();

    await waitUntil((): boolean => (pair.recorderB.receivedMessages.length === 4));
    const burstOne: message | undefined = pair.recorderB.receivedMessages.at(2);
    const burstTwo: message | undefined = pair.recorderB.receivedMessages.at(3);
    assert.notEqual(burstOne, undefined);
    assert.notEqual(burstTwo, undefined);
    if ((burstOne !== undefined) && (burstTwo !== undefined)) {
        assert.equal(burstOne.topic, "burst/one");
        assert.deepEqual(burstOne.payload, new Uint8Array([10, 20]));
        assert.equal(burstTwo.topic, "burst/two");
        assert.deepEqual(burstTwo.payload, new Uint8Array([30, 40, 50]));
    }

    const datagramCountBefore: number = pair.endpointB.capturedDatagrams.length;
    const datagramPayload: Uint8Array = new Uint8Array(4096);
    for (let index: number = 0; index < datagramPayload.byteLength; ++index) {
        datagramPayload[index] = ((index ^ 0x5A) & 0xFF);
    }
    await pair.clientB.send("sensor/imu", datagramPayload, reliabilityMode.unreliable);
    assert.ok((pair.endpointB.capturedDatagrams.length - datagramCountBefore) >= 4);

    await waitUntil((): boolean => (pair.recorderA.receivedMessages.length === 1));
    const deliveredDatagram: message | undefined = pair.recorderA.receivedMessages.at(0);
    assert.notEqual(deliveredDatagram, undefined);
    if (deliveredDatagram !== undefined) {
        assert.equal(deliveredDatagram.topic, "sensor/imu");
        assert.deepEqual(deliveredDatagram.payload, datagramPayload);
        assert.deepEqual(deliveredDatagram.sourceNodeIdentifier, pair.nodeIdB);
    }

    await pair.clientA.close();
    await assert.rejects(pair.clientA.send("after/close", datagramPayload), /closed/i);
    await pair.clientB.close();
}

/**
 * Verify inbound datagrams, unidirectional streams, and bidirectional streams dispatch to onMessage.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testInboundStreamsAndDatagrams(): Promise<void> {
    const pair: pairedSessions = await connectCommunicationPair(0x51, 0x52);

    const datagramBytes: Uint8Array = new TextEncoder().encode("datagram payload");
    await pair.clientB.send("inbound/datagram", datagramBytes, reliabilityMode.unreliable);

    const unidiWireChunks: Uint8Array[] = [];
    const bidiWireChunks: Uint8Array[] = [];
    let captureTarget: Uint8Array[] = unidiWireChunks;
    /**
     * Collect clientB outbound reliable wire bytes for manual stream dispatch testing.
     *
     * @param chunk Raw reliable wire bytes emitted by clientB.
     */
    pair.endpointB.onOutboundReliableChunk = (chunk: Uint8Array): void => {
        captureTarget.push(chunk);
    };

    const unidiBytes: Uint8Array = new TextEncoder().encode("unidi stream payload");
    await pair.clientB.send("inbound/unidi", unidiBytes, reliabilityMode.reliable);

    captureTarget = bidiWireChunks;
    const bidiBytes: Uint8Array = new TextEncoder().encode("bidi stream payload");
    await pair.clientB.send("inbound/bidi", bidiBytes, reliabilityMode.reliable);

    const unidiStream: controllableByteStream = pair.endpointA.openIncomingUnidirectionalStream();
    for (const chunk of unidiWireChunks) {
        unidiStream.push(chunk);
    }
    unidiStream.close();

    const bidiStream: controllableByteStream = pair.endpointA.openIncomingBidirectionalStream();
    for (const chunk of bidiWireChunks) {
        bidiStream.push(chunk);
    }
    bidiStream.close();

    await waitUntil((): boolean => (pair.recorderA.receivedMessages.length === 3));

    const topics: string[] = pair.recorderA.receivedMessages.map(
        /**
         * Extract message topic string.
         *
         * @param received Recorded inbound message.
         * @returns Topic string.
         */
        (received: message): string => received.topic,
    ).sort();
    assert.deepEqual(topics, [
        "inbound/bidi",
        "inbound/datagram",
        "inbound/unidi",
    ]);

    for (const received of pair.recorderA.receivedMessages) {
        assert.deepEqual(received.sourceNodeIdentifier, pair.nodeIdB);
        assert.ok(received.timestampMilliseconds > 0n);
    }

    await pair.clientA.close();
    await pair.clientB.close();
}

/**
 * Verify over one thousand mixed reliable and unreliable round-trips complete cleanly between paired clients.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testHighVolumeMixedRoundTrips(): Promise<void> {
    const pair: pairedSessions = await connectCommunicationPair(0x60, 0x70);
    const totalMessages: number = 1050;
    const samplePayload: Uint8Array = new Uint8Array(1500);
    for (let index: number = 0; index < samplePayload.byteLength; ++index) {
        samplePayload[index] = (index & 0xFF);
    }

    for (let iteration: number = 0; iteration < totalMessages; ++iteration) {
        const mode: reliabilityMode = ((iteration % 2) === 0)
            ? reliabilityMode.reliable
            : reliabilityMode.unreliable;
        await pair.clientA.send("loop/metric", samplePayload, mode);
    }

    await waitUntil((): boolean => (pair.recorderB.receivedMessages.length === totalMessages));
    assert.equal(pair.recorderA.errors.length, 0);
    assert.equal(pair.recorderB.errors.length, 0);

    await pair.clientA.close();
    await pair.clientB.close();
}

/**
 * Verify send() encodes ASCII, multi-byte UTF-8, and empty string payloads accurately across both reliability modes.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testStringPayloads(): Promise<void> {
    const pair: pairedSessions = await connectCommunicationPair(0x81, 0x82);
    const encoder: TextEncoder = new TextEncoder();

    const cases: {
        topic: string;
        payload: string;
        mode: reliabilityMode;
    }[] = [
        {
            topic: "string/ascii",
            payload: "SYSTEM_ONLINE",
            mode: reliabilityMode.reliable,
        },
        {
            topic: "string/utf8",
            payload: "café 🚀 日本語",
            mode: reliabilityMode.unreliable,
        },
        {
            topic: "string/empty",
            payload: "",
            mode: reliabilityMode.reliable,
        },
    ];

    for (const testCase of cases) {
        await pair.clientA.send(testCase.topic, testCase.payload, testCase.mode);
    }

    await waitUntil((): boolean => (pair.recorderB.receivedMessages.length === cases.length));

    for (const testCase of cases) {
        const matched: message | undefined = pair.recorderB.receivedMessages.find(
            /**
             * Locate the received message matching the current test case topic.
             *
             * @param candidate Recorded inbound message.
             * @returns True when the topic matches.
             */
            (candidate: message): boolean => (candidate.topic === testCase.topic),
        );
        assert.notEqual(matched, undefined);
        if (matched !== undefined) {
            assert.deepEqual(matched.payload, encoder.encode(testCase.payload));
        }
    }

    await pair.clientA.close();
    await pair.clientB.close();
}

await test("communication handles multi-chunk reliable/unreliable round-trips, interleaved streams, and coalesced reads", testMultiChunkInterleavedAndCoalescedRoundTrips);
await test("communication dispatches inbound datagrams, unidi streams, and bidi streams", testInboundStreamsAndDatagrams);
await test("communication completes 1050 mixed reliable and unreliable round-trips cleanly", testHighVolumeMixedRoundTrips);
await test("communication encodes ASCII, UTF-8, and empty string payloads across reliability modes", testStringPayloads);
