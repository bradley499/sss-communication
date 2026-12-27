import assert from "node:assert/strict";
import test from "node:test";

import {
    communication,
    reliabilityMode,
    type message,
} from "@sss/sss-communication";

import {
    buildHandshakeWireFixture,
    concatBytes,
    connectCommunicationPair,
    connectWithMock,
    createSessionRecorder,
    makeNodeIdentifier,
    mockTransportEndpoint,
    waitUntil,
    withMockedWebTransport,
    type pairedSessions,
    type recordedSessionEvents,
} from "./harness.js";

/**
 * Verify communication construction and connect complete reactive handshake, generate nodeId, and clear state on close.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testConnectAndAutomaticHandshake(): Promise<void> {
    const serverNodeIdentifier: Uint8Array<ArrayBuffer> = makeNodeIdentifier(0x21);
    const endpoint: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(serverNodeIdentifier, 1, 4433));
    const recorder: recordedSessionEvents = createSessionRecorder();

    await withMockedWebTransport(endpoint, async (): Promise<void> => {
        const client: communication = new communication(
            recorder.onMessage,
            recorder.onError,
            recorder.onClose,
        );
        assert.equal(client.isConnected, false);

        await client.connect("https://127.0.0.1:8443/sss");

        assert.equal(endpoint.lastCapturedUrl, "https://127.0.0.1:8443/sss");
        assert.equal(client.isConnected, true);
        assert.equal(client.nodeIdentifier.byteLength, 16);
        assert.ok(endpoint.capturedReliableChunks.length >= 1);
        assert.equal(recorder.errors.length, 0);
        assert.equal(recorder.closeInfos.length, 0);
        await assert.rejects(client.connect("https://127.0.0.1:8443/sss"), /already active/i);

        await client.close();
        assert.equal(client.isConnected, false);
        assert.equal(recorder.closeInfos.length, 1);
    });

    const remoteEndpoint: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(serverNodeIdentifier, 1));
    const remoteRecorder: recordedSessionEvents = createSessionRecorder();
    await withMockedWebTransport(remoteEndpoint, async (): Promise<void> => {
        const client: communication = new communication(
            remoteRecorder.onMessage,
            remoteRecorder.onError,
            remoteRecorder.onClose,
        );
        await client.connect("https://127.0.0.1:8443/sss");
        assert.equal(client.isConnected, true);
        remoteEndpoint.simulateRemoteClose({
            closeCode: 1000,
            reason: "server shutdown",
        });

        await waitUntil((): boolean => ((remoteRecorder.closeInfos.length === 1) && !client.isConnected));
        assert.equal(remoteRecorder.errors.length, 0);
        assert.deepEqual(remoteRecorder.closeInfos.at(0), {
            closeCode: 1000,
            reason: "server shutdown",
        });
    });
}

/**
 * Verify zero nodeIdentifier rejection, self-UUID and bad-version rejection, pre-handshake data gating, and timeout.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testHandshakeValidationAndGating(): Promise<void> {
    const emptyRecorder: recordedSessionEvents = createSessionRecorder();
    assert.throws(
        /**
         * Attempt constructing a client with an all-zero node identifier.
         *
         * @returns Communication instance (never returns because constructor throws).
         */
        (): communication => new communication(
            emptyRecorder.onMessage,
            emptyRecorder.onError,
            emptyRecorder.onClose,
            {
                nodeIdentifier: new Uint8Array(16),
            },
        ),
        /invalid argument/i,
    );
    assert.throws(
        /**
         * Attempt constructing a client with an invalid-length node identifier.
         *
         * @returns Communication instance (never returns because constructor throws).
         */
        (): communication => new communication(
            emptyRecorder.onMessage,
            emptyRecorder.onError,
            emptyRecorder.onClose,
            {
                nodeIdentifier: new Uint8Array(8),
            },
        ),
        /16 bytes/i,
    );
    assert.equal(emptyRecorder.errors.length, 0);
    assert.equal(emptyRecorder.closeInfos.length, 0);

    const localIdentifier: Uint8Array<ArrayBuffer> = makeNodeIdentifier(0x22);
    const selfEndpoint: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(localIdentifier, 1, 4433));
    const selfRecorder: recordedSessionEvents = createSessionRecorder();
    await withMockedWebTransport(selfEndpoint, async (): Promise<void> => {
        const selfClient: communication = new communication(
            selfRecorder.onMessage,
            selfRecorder.onError,
            selfRecorder.onClose,
            {
                nodeIdentifier: localIdentifier,
            },
        );
        await assert.rejects(
            selfClient.connect("https://127.0.0.1:8443/sss"),
            /protocol violation/i,
        );
    });
    assert.equal(selfRecorder.errors.length, 0);
    assert.equal(selfRecorder.closeInfos.length, 0);

    const versionEndpoint: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(makeNodeIdentifier(0x23), 99, 4433));
    const versionRecorder: recordedSessionEvents = createSessionRecorder();
    await withMockedWebTransport(versionEndpoint, async (): Promise<void> => {
        const versionClient: communication = new communication(
            versionRecorder.onMessage,
            versionRecorder.onError,
            versionRecorder.onClose,
        );
        await assert.rejects(
            versionClient.connect("https://127.0.0.1:8443/sss"),
            /protocol violation/i,
        );
    });
    assert.equal(versionRecorder.errors.length, 0);
    assert.equal(versionRecorder.closeInfos.length, 0);

    const pair: pairedSessions = await connectCommunicationPair(0x24, 0x25);
    const capturedDataChunks: Uint8Array[] = [];
    /**
     * Capture raw encoded reliable data wire bytes from clientA before closing pair.
     *
     * @param chunk Raw reliable wire bytes emitted by clientA.
     */
    pair.endpointA.onOutboundReliableChunk = (chunk: Uint8Array): void => {
        capturedDataChunks.push(chunk);
    };
    await pair.clientA.send("early/topic", new Uint8Array([1, 2, 3]), reliabilityMode.reliable);
    const earlyDataWire: Uint8Array = concatBytes(capturedDataChunks);
    await pair.clientA.close();
    await pair.clientB.close();

    const preHandshakeEndpoint: mockTransportEndpoint = new mockTransportEndpoint(earlyDataWire);
    const preHandshakeRecorder: recordedSessionEvents = createSessionRecorder();
    await withMockedWebTransport(preHandshakeEndpoint, async (): Promise<void> => {
        const preHandshakeClient: communication = new communication(
            preHandshakeRecorder.onMessage,
            preHandshakeRecorder.onError,
            preHandshakeRecorder.onClose,
        );
        await assert.rejects(
            preHandshakeClient.connect("https://127.0.0.1:8443/sss"),
            /protocol violation/i,
        );
    });
    assert.equal(preHandshakeRecorder.errors.length, 0);
    assert.equal(preHandshakeRecorder.closeInfos.length, 0);

    const silentEndpoint: mockTransportEndpoint = new mockTransportEndpoint(null);
    const silentRecorder: recordedSessionEvents = createSessionRecorder();
    await withMockedWebTransport(silentEndpoint, async (): Promise<void> => {
        const silentClient: communication = new communication(
            silentRecorder.onMessage,
            silentRecorder.onError,
            silentRecorder.onClose,
            {
                handshakeTimeoutMilliseconds: 30,
            },
        );
        await assert.rejects(
            silentClient.connect("https://127.0.0.1:8443/sss"),
            /timed out/i,
        );
    });
    assert.equal(silentRecorder.errors.length, 0);
    assert.equal(silentRecorder.closeInfos.length, 0);
}

/**
 * Verify send-before-connect gating, onMessage exception isolation, and clean reconnect after close.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testLifecycleIsolationAndReconnect(): Promise<void> {
    const errors: Error[] = [];
    const closeInfos: (WebTransportCloseInfo | undefined)[] = [];
    const deliveredTopics: string[] = [];
    let shouldThrowInCallback: boolean = true;

    const client: communication = new communication(
        /**
         * Simulate a throwing application message callback on the first message only.
         *
         * @param inboundMessage Decoded inbound message.
         */
        (inboundMessage: message): void => {
            if (shouldThrowInCallback) {
                shouldThrowInCallback = false;
                throw new Error("Simulated user handler failure");
            }
            deliveredTopics.push(inboundMessage.topic);
        },
        /**
         * Record fatal session errors.
         *
         * @param error Fatal error raised by client.
         */
        (error: Error): void => {
            errors.push(error);
        },
        /**
         * Record session closure notifications.
         *
         * @param closeInformation Optional close code and reason.
         */
        (closeInformation?: WebTransportCloseInfo): void => {
            closeInfos.push(closeInformation);
        },
    );

    await assert.rejects(client.send("before/connect", new Uint8Array([1])), /closed/i);
    assert.equal(errors.length, 0);
    assert.equal(closeInfos.length, 0);

    const serverNodeIdentifier: Uint8Array<ArrayBuffer> = makeNodeIdentifier(0xA1);
    const firstEndpoint: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(serverNodeIdentifier, 1));
    await withMockedWebTransport(firstEndpoint, async (): Promise<void> => {
        await client.connect("https://127.0.0.1:8443/sss");
    });

    const senderEndpoint: mockTransportEndpoint = new mockTransportEndpoint(concatBytes(firstEndpoint.capturedReliableChunks));
    const senderRecorder: recordedSessionEvents = createSessionRecorder();
    const sender: communication = await connectWithMock(senderEndpoint, "https://sender.local:8443/sss", senderRecorder);
    /**
     * Forward sender datagrams into client's first session.
     *
     * @param chunk Datagram wire bytes.
     */
    senderEndpoint.onOutboundDatagram = (chunk: Uint8Array): void => {
        firstEndpoint.pushInboundDatagram(chunk);
    };

    const originalConsoleError: typeof console.error = console.error;
    const capturedConsoleErrors: unknown[][] = [];
    /**
     * Suppress expected callback exception log noise while recording call arguments.
     *
     * @param argumentsList Arguments passed to console.error.
     */
    console.error = (...argumentsList: unknown[]): void => {
        capturedConsoleErrors.push(argumentsList);
    };
    try {
        await sender.send("callback/throws", new Uint8Array([1]), reliabilityMode.unreliable);
        await sender.send("callback/recovers", new Uint8Array([2]), reliabilityMode.unreliable);
        await waitUntil((): boolean => (deliveredTopics.length === 1));
    } finally {
        console.error = originalConsoleError;
    }

    assert.equal(capturedConsoleErrors.length, 1);
    assert.deepEqual(deliveredTopics, ["callback/recovers"]);
    assert.equal(client.isConnected, true);
    assert.equal(errors.length, 0);

    await client.close();
    await sender.close();
    assert.equal(client.isConnected, false);
    assert.equal(closeInfos.length, 1);

    const secondEndpoint: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(serverNodeIdentifier, 1));
    await withMockedWebTransport(secondEndpoint, async (): Promise<void> => {
        await client.connect("https://127.0.0.1:8443/sss");
    });
    assert.equal(client.isConnected, true);

    // Late closure on the retired first transport must not affect the reconnected second session.
    firstEndpoint.simulateRemoteClose({
        closeCode: 1001,
        reason: "stale transport",
    });
    await new Promise<void>(
        /**
         * Yield briefly to confirm stale closure is ignored.
         *
         * @param resolve Timer promise resolver.
         */
        (resolve: () => void): void => {
            setTimeout(resolve, 10);
        },
    );
    assert.equal(client.isConnected, true);
    assert.equal(closeInfos.length, 1);

    await client.close();
    assert.equal(client.isConnected, false);
    assert.equal(closeInfos.length, 2);
}

/**
 * Verify close() cancels in-flight connect(), transport.ready honors timeout, and close() does not stall on writers.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testConnectCancellationTimeoutAndNonBlockingClose(): Promise<void> {
    const fetchEndpoint: mockTransportEndpoint = new mockTransportEndpoint(null);
    const fetchRecorder: recordedSessionEvents = createSessionRecorder();
    const originalFetch: typeof globalThis.fetch = globalThis.fetch;
    let fetchStarted: boolean = false;
    let fetchAborted: boolean = false;

    /**
     * Mock fetch that waits indefinitely until aborted by client.close().
     *
     * @param _input Ignored request URL or object.
     * @param init Request init carrying abort signal.
     * @returns Promise rejecting once the signal aborts.
     */
    function stalledCertificateFetch(_input: string | URL | Request, init?: RequestInit): Promise<Response> {
        fetchStarted = true;
        return new Promise<Response>(
            /**
             * Listen for abort event on init.signal.
             *
             * @param _resolve Unused success resolver.
             * @param reject Rejection callback triggered on abort.
             */
            (_resolve: (response: Response) => void, reject: (error: Error) => void): void => {
                init?.signal?.addEventListener(
                    "abort",
                    /**
                     * Record abort notification and reject pending fetch.
                     */
                    (): void => {
                        fetchAborted = true;
                        const reason: unknown = init.signal?.reason;
                        reject((reason instanceof Error) ? reason : new Error("fetch aborted"));
                    },
                    {
                        once: true,
                    },
                );
            },
        );
    }

    globalThis.fetch = stalledCertificateFetch;
    try {
        await withMockedWebTransport(fetchEndpoint, async (): Promise<void> => {
            const client: communication = new communication(
                fetchRecorder.onMessage,
                fetchRecorder.onError,
                fetchRecorder.onClose,
                {
                    certificateHashesUrl: "/certificate-hashes",
                },
            );
            const pendingConnect: Promise<void> = client.connect("https://127.0.0.1:8443/sss");
            await waitUntil((): boolean => fetchStarted);

            await client.close();
            await assert.rejects(pendingConnect, /closed before connection completed/i);
            assert.equal(fetchAborted, true);
            assert.equal(fetchEndpoint.lastCapturedUrl, null);
            assert.equal(client.isConnected, false);
            assert.equal(fetchRecorder.errors.length, 0);
            assert.equal(fetchRecorder.closeInfos.length, 0);
        });
    } finally {
        globalThis.fetch = originalFetch;
    }

    const pendingReadyEndpoint: mockTransportEndpoint = new mockTransportEndpoint(null, {
        readyPromise: new Promise<void>(
            /**
             * Leave WebTransport readiness pending indefinitely.
             */
            (): void => {
                return;
            },
        ),
    });
    const pendingReadyRecorder: recordedSessionEvents = createSessionRecorder();
    const cancelClient: communication = new communication(
        pendingReadyRecorder.onMessage,
        pendingReadyRecorder.onError,
        pendingReadyRecorder.onClose,
    );
    await withMockedWebTransport(pendingReadyEndpoint, async (): Promise<void> => {
        const pendingConnect: Promise<void> = cancelClient.connect("https://127.0.0.1:8443/sss");
        await waitUntil((): boolean => (pendingReadyEndpoint.lastCapturedUrl !== null));

        await cancelClient.close();
        await assert.rejects(pendingConnect, /closed before connection completed/i);
        assert.equal(pendingReadyEndpoint.closeCount, 1);
        assert.equal(cancelClient.isConnected, false);
        assert.equal(pendingReadyRecorder.errors.length, 0);
        assert.equal(pendingReadyRecorder.closeInfos.length, 0);
    });

    const reconnectEndpoint: mockTransportEndpoint = new mockTransportEndpoint(
        buildHandshakeWireFixture(makeNodeIdentifier(0xA4), 1),
    );
    await withMockedWebTransport(reconnectEndpoint, async (): Promise<void> => {
        await cancelClient.connect("https://127.0.0.1:8443/sss");
        assert.equal(cancelClient.isConnected, true);
        await cancelClient.close();
        assert.equal(cancelClient.isConnected, false);
        assert.equal(pendingReadyRecorder.closeInfos.length, 1);
    });

    const stalledReadyEndpoint: mockTransportEndpoint = new mockTransportEndpoint(null, {
        readyPromise: new Promise<void>(
            /**
             * Leave WebTransport readiness pending indefinitely to trigger timeout.
             */
            (): void => {
                return;
            },
        ),
    });
    const stalledReadyRecorder: recordedSessionEvents = createSessionRecorder();
    await withMockedWebTransport(stalledReadyEndpoint, async (): Promise<void> => {
        const timeoutClient: communication = new communication(
            stalledReadyRecorder.onMessage,
            stalledReadyRecorder.onError,
            stalledReadyRecorder.onClose,
            {
                handshakeTimeoutMilliseconds: 30,
            },
        );
        await assert.rejects(
            timeoutClient.connect("https://127.0.0.1:8443/sss"),
            /timed out/i,
        );
        assert.equal(stalledReadyEndpoint.closeCount, 1);
        assert.equal(timeoutClient.isConnected, false);
        assert.equal(stalledReadyRecorder.errors.length, 0);
        assert.equal(stalledReadyRecorder.closeInfos.length, 0);
    });

    const stalledCloseEndpoint: mockTransportEndpoint = new mockTransportEndpoint(
        buildHandshakeWireFixture(makeNodeIdentifier(0xA5), 1),
        {
            stallReliableClose: true,
        },
    );
    const stalledCloseRecorder: recordedSessionEvents = createSessionRecorder();
    await withMockedWebTransport(stalledCloseEndpoint, async (): Promise<void> => {
        const client: communication = new communication(
            stalledCloseRecorder.onMessage,
            stalledCloseRecorder.onError,
            stalledCloseRecorder.onClose,
        );
        await client.connect("https://127.0.0.1:8443/sss");
        assert.equal(client.isConnected, true);

        await client.close();
        assert.equal(stalledCloseEndpoint.closeCount, 1);
        assert.equal(client.isConnected, false);
        assert.equal(stalledCloseRecorder.errors.length, 0);
        assert.equal(stalledCloseRecorder.closeInfos.length, 1);
    });
}

/**
 * Verify duplicate handshake handling, peer identity swap rejection, and truncated stream cleanup on EOF.
 *
 * @returns Promise resolving after assertions finish.
 */
async function testDuplicateHandshakeAndTruncatedStreamPurge(): Promise<void> {
    const serverNodeIdentifier: Uint8Array<ArrayBuffer> = makeNodeIdentifier(0xB1);
    const endpoint: mockTransportEndpoint = new mockTransportEndpoint(buildHandshakeWireFixture(serverNodeIdentifier, 1, 4433));
    const recorder: recordedSessionEvents = createSessionRecorder();

    await withMockedWebTransport(endpoint, async (): Promise<void> => {
        const client: communication = new communication(
            recorder.onMessage,
            recorder.onError,
            recorder.onClose,
        );
        await client.connect("https://127.0.0.1:8443/sss");
        const initialReplyCount: number = endpoint.capturedReliableChunks.length;

        const duplicateStream: ReturnType<mockTransportEndpoint["openIncomingUnidirectionalStream"]> = endpoint.openIncomingUnidirectionalStream();
        duplicateStream.push(buildHandshakeWireFixture(serverNodeIdentifier, 1, 4433));
        duplicateStream.close();

        await new Promise<void>(
            /**
             * Yield briefly so duplicate handshake frame is ingested.
             *
             * @param resolve Timer promise resolver.
             */
            (resolve: () => void): void => {
                setTimeout(resolve, 10);
            },
        );
        assert.equal(client.isConnected, true);
        assert.equal(recorder.errors.length, 0);
        assert.equal(recorder.closeInfos.length, 0);
        assert.equal(endpoint.capturedReliableChunks.length, initialReplyCount);

        const spoofedStream: ReturnType<mockTransportEndpoint["openIncomingUnidirectionalStream"]> = endpoint.openIncomingUnidirectionalStream();
        spoofedStream.push(buildHandshakeWireFixture(makeNodeIdentifier(0xB2), 1, 4433));
        spoofedStream.close();

        await waitUntil((): boolean => (
            (recorder.errors.length === 1) &&
            !client.isConnected &&
            (recorder.closeInfos.length === 1)
        ));
        const violationError: Error | undefined = recorder.errors.at(0);
        assert.notEqual(violationError, undefined);
        if (violationError !== undefined) {
            assert.match(violationError.message, /protocol violation/i);
        }
    });

    const pair: pairedSessions = await connectCommunicationPair(0xB3, 0xB4);
    for (let index: number = 0; index < 24; ++index) {
        const truncatedStream: ReturnType<mockTransportEndpoint["openIncomingUnidirectionalStream"]> = pair.endpointB.openIncomingUnidirectionalStream();
        truncatedStream.push(new Uint8Array([0x80, 0x01, 0x12]));
        truncatedStream.close();
    }

    await new Promise<void>(
        /**
         * Yield so all truncated streams hit end-of-stream and purge their decoder buffers.
         *
         * @param resolve Timer promise resolver.
         */
        (resolve: () => void): void => {
            setTimeout(resolve, 20);
        },
    );

    const expectedPayload: Uint8Array = new Uint8Array([7, 8, 9]);
    await pair.clientA.send("after/truncated-streams", expectedPayload, reliabilityMode.reliable);
    await waitUntil((): boolean => (pair.recorderB.receivedMessages.length === 1));

    const delivered: message | undefined = pair.recorderB.receivedMessages.at(0);
    assert.notEqual(delivered, undefined);
    if (delivered !== undefined) {
        assert.equal(delivered.topic, "after/truncated-streams");
        assert.deepEqual(delivered.payload, expectedPayload);
    }
    assert.equal(pair.recorderA.errors.length, 0);
    assert.equal(pair.recorderB.errors.length, 0);

    await pair.clientA.close();
    await pair.clientB.close();
}

await test("new communication and connect() complete reactive handshake, generate nodeId, and clear state on close", testConnectAndAutomaticHandshake);
await test("communication enforces zero-id, self-UUID, protocol version, pre-handshake gating, and timeout", testHandshakeValidationAndGating);
await test("communication isolates callback failures and reconnects cleanly without stale transport interference", testLifecycleIsolationAndReconnect);
await test("communication cancels in-flight connect(), times out transport.ready, and closes without stalling on writers", testConnectCancellationTimeoutAndNonBlockingClose);
await test("communication ignores duplicate handshakes, rejects identity swaps, and purges truncated streams", testDuplicateHandshakeAndTruncatedStreamPurge);
