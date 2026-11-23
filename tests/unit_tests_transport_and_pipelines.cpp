#include "unit_test_fixture.hpp"

// ============================================================================
// StreamFrameDecoder Tests
// ============================================================================

TEST(StreamFrameDecoderSuite, SingularCompleteFrameDecoding)
{
    StreamFrameDecoder decoder;
    struct lws *mock_stream_instance = reinterpret_cast<struct lws *>(0x1000);
    struct lws *mock_session_instance = reinterpret_cast<struct lws *>(0x1000);
    std::vector<uint8_t> fallback_buffer;

    std::string const test_payload = "test_payload_12345";
    uint8_t wire_data[128] = {0};
    std::size_t const prefix_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(test_payload.size()));
    variable_length_integer_codec::encode_uint32(wire_data, static_cast<uint32_t>(test_payload.size()));
    std::memcpy((wire_data + prefix_length), test_payload.data(), test_payload.size());
    std::size_t const total_wire_length = (prefix_length + test_payload.size());

    std::size_t frames_received = 0;
    std::string decoded_content;

    bool const decode_result = decoder.decode_payload(
        mock_stream_instance, mock_session_instance, fallback_buffer, wire_data, total_wire_length, 65536,
        [&frames_received, &decoded_content](uint8_t const *frame_payload_pointer, std::size_t const frame_payload_length, uint8_t const *, std::size_t const, std::size_t const) -> bool
        {
            ++frames_received;
            decoded_content.assign(reinterpret_cast<char const *>(frame_payload_pointer), frame_payload_length);
            return true;
        },
        []()
        {
            FAIL() << "Violation handler must not be invoked for valid frame";
        });

    EXPECT_TRUE(decode_result);
    EXPECT_EQ(frames_received, 1u);
    EXPECT_EQ(decoded_content, test_payload);
    EXPECT_FALSE(decoder.has_accumulated_bytes(mock_stream_instance));
}

TEST(StreamFrameDecoderSuite, MultiFrameInSinglePayload)
{
    StreamFrameDecoder decoder;
    struct lws *mock_stream_instance = reinterpret_cast<struct lws *>(0x1000);
    struct lws *mock_session_instance = reinterpret_cast<struct lws *>(0x1000);
    std::vector<uint8_t> fallback_buffer;

    std::string const payload_one = "first_frame";
    std::string const payload_two = "second_frame_longer";

    std::vector<uint8_t> concatenated_wire;
    {
        uint8_t prefix_buffer[10] = {0};
        std::size_t const prefix_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(payload_one.size()));
        variable_length_integer_codec::encode_uint32(prefix_buffer, static_cast<uint32_t>(payload_one.size()));
        concatenated_wire.insert(concatenated_wire.end(), prefix_buffer, (prefix_buffer + prefix_length));
        concatenated_wire.insert(concatenated_wire.end(), payload_one.begin(), payload_one.end());
    }
    {
        uint8_t prefix_buffer[10] = {0};
        std::size_t const prefix_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(payload_two.size()));
        variable_length_integer_codec::encode_uint32(prefix_buffer, static_cast<uint32_t>(payload_two.size()));
        concatenated_wire.insert(concatenated_wire.end(), prefix_buffer, (prefix_buffer + prefix_length));
        concatenated_wire.insert(concatenated_wire.end(), payload_two.begin(), payload_two.end());
    }

    std::vector<std::string> decoded_frames;
    bool const decode_result = decoder.decode_payload(
        mock_stream_instance, mock_session_instance, fallback_buffer, concatenated_wire.data(), concatenated_wire.size(), 65536,
        [&decoded_frames](uint8_t const *frame_payload_pointer, std::size_t const frame_payload_length, uint8_t const *, std::size_t const, std::size_t const) -> bool
        {
            decoded_frames.emplace_back(reinterpret_cast<char const *>(frame_payload_pointer), frame_payload_length);
            return true;
        },
        []()
        {
            FAIL() << "Violation handler must not be invoked for valid concatenated frames";
        });

    EXPECT_TRUE(decode_result);
    EXPECT_EQ(decoded_frames.size(), 2u);
    EXPECT_EQ(decoded_frames[0], payload_one);
    EXPECT_EQ(decoded_frames[1], payload_two);
}

TEST(StreamFrameDecoderSuite, FragmentedFrameAcrossChunks)
{
    StreamFrameDecoder decoder;
    struct lws *mock_stream_instance = reinterpret_cast<struct lws *>(0x2000);
    struct lws *mock_session_instance = reinterpret_cast<struct lws *>(0x1000);
    std::vector<uint8_t> fallback_buffer;

    std::string const test_payload = "fragmented_payload_sample";
    std::vector<uint8_t> wire_data;
    uint8_t prefix_buffer[10] = {0};
    std::size_t const prefix_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(test_payload.size()));
    variable_length_integer_codec::encode_uint32(prefix_buffer, static_cast<uint32_t>(test_payload.size()));
    wire_data.insert(wire_data.end(), prefix_buffer, (prefix_buffer + prefix_length));
    wire_data.insert(wire_data.end(), test_payload.begin(), test_payload.end());

    std::size_t const split_point = (prefix_length + 5);
    std::vector<std::string> decoded_frames;

    bool const chunk_one_result = decoder.decode_payload(
        mock_stream_instance, mock_session_instance, fallback_buffer, wire_data.data(), split_point, 65536,
        [&decoded_frames](uint8_t const *frame_payload_pointer, std::size_t const frame_payload_length, uint8_t const *, std::size_t const, std::size_t const) -> bool
        {
            decoded_frames.emplace_back(reinterpret_cast<char const *>(frame_payload_pointer), frame_payload_length);
            return true;
        },
        []()
        {
        });

    EXPECT_TRUE(chunk_one_result);
    EXPECT_EQ(decoded_frames.size(), 0u);
    EXPECT_TRUE(decoder.has_accumulated_bytes(mock_stream_instance));

    bool const chunk_two_result = decoder.decode_payload(
        mock_stream_instance, mock_session_instance, fallback_buffer, (wire_data.data() + split_point), (wire_data.size() - split_point), 65536,
        [&decoded_frames](uint8_t const *frame_payload_pointer, std::size_t const frame_payload_length, uint8_t const *, std::size_t const, std::size_t const) -> bool
        {
            decoded_frames.emplace_back(reinterpret_cast<char const *>(frame_payload_pointer), frame_payload_length);
            return true;
        },
        []()
        {
        });

    EXPECT_TRUE(chunk_two_result);
    EXPECT_EQ(decoded_frames.size(), 1u);
    EXPECT_EQ(decoded_frames[0], test_payload);
    EXPECT_FALSE(decoder.has_accumulated_bytes(mock_stream_instance));
}

TEST(StreamFrameDecoderSuite, OversizedFrameTriggersViolation)
{
    StreamFrameDecoder decoder;
    struct lws *mock_stream_instance = reinterpret_cast<struct lws *>(0x1000);
    struct lws *mock_session_instance = reinterpret_cast<struct lws *>(0x1000);
    std::vector<uint8_t> fallback_buffer;

    uint8_t wire_data[16] = {0};
    uint32_t const declared_frame_size = 100000;
    std::size_t const prefix_length = variable_length_integer_codec::encoded_size_uint32(declared_frame_size);
    variable_length_integer_codec::encode_uint32(wire_data, declared_frame_size);

    bool violation_triggered = false;
    bool const decode_result = decoder.decode_payload(
        mock_stream_instance, mock_session_instance, fallback_buffer, wire_data, prefix_length, 1000,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t) -> bool
        {
            return true;
        },
        [&violation_triggered]()
        {
            violation_triggered = true;
        });

    EXPECT_FALSE(decode_result);
    EXPECT_TRUE(violation_triggered);
}

TEST(StreamFrameDecoderSuite, PurgeAndEraseStreamBuffer)
{
    StreamFrameDecoder decoder;
    struct lws *stream_alpha = reinterpret_cast<struct lws *>(0x100);
    struct lws *stream_beta = reinterpret_cast<struct lws *>(0x200);
    struct lws *session_root = reinterpret_cast<struct lws *>(0x999);
    std::vector<uint8_t> fallback_buffer;

    uint8_t partial_data[5] = {0x80, 0x01, 0x02, 0x03, 0x04};
    decoder.decode_payload(
        stream_alpha, session_root, fallback_buffer, partial_data, 5, 65536,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
        {
            return true;
        },
        []()
        {
        });
    decoder.decode_payload(
        stream_beta, session_root, fallback_buffer, partial_data, 5, 65536,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
        {
            return true;
        },
        []()
        {
        });

    EXPECT_EQ(decoder.active_stream_buffers_count(), 2u);

    decoder.erase_stream_buffer(stream_alpha);
    EXPECT_EQ(decoder.active_stream_buffers_count(), 1u);
    EXPECT_FALSE(decoder.has_accumulated_bytes(stream_alpha));
    EXPECT_TRUE(decoder.has_accumulated_bytes(stream_beta));

    decoder.purge_buffers_matching(
        [](struct lws *stream_instance)
        {
            return (stream_instance == reinterpret_cast<struct lws *>(0x200));
        });
    EXPECT_EQ(decoder.active_stream_buffers_count(), 0u);
}

/**
 * @brief Verify that StreamFrameDecoder purge_buffers_matching safely handles a null callable.
 */
TEST(StreamFrameDecoderSuite, PurgeBuffersMatchingNullCallableGuard)
{
    StreamFrameDecoder decoder;
    EXPECT_NO_THROW(decoder.purge_buffers_matching(nullptr));
}

/**
 * @brief Test that StreamFrameDecoder cleans both stream and fallback buffers upon violation or handler failure.
 */
TEST(StreamFrameDecoderSuite, BufferCleanedOnViolationAndHandlerFailure)
{
    StreamFrameDecoder decoder;
    auto *stream_instance = reinterpret_cast<struct lws *>(0x301);
    auto *session_root = reinterpret_cast<struct lws *>(0x300);
    std::vector<uint8_t> fallback_buffer;

    // 1. Dedicated child stream: accumulate partial bytes first
    uint8_t partial_bytes[4] = {0x0A, 0x01, 0x02, 0x03}; // frame length 10, only 3 payload bytes provided
    bool decode_result = decoder.decode_payload(
        stream_instance, session_root, fallback_buffer, partial_bytes, sizeof(partial_bytes), 65536,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
        {
            return true;
        },
        []()
        {
        });
    EXPECT_TRUE(decode_result);
    EXPECT_TRUE(decoder.has_accumulated_bytes(stream_instance));

    // Now send data where frame handler fails: buffer must be erased
    uint8_t continuation_bytes[7] = {0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A};
    decode_result = decoder.decode_payload(
        stream_instance, session_root, fallback_buffer, continuation_bytes, sizeof(continuation_bytes), 65536,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
        {
            return false;
        },
        []()
        {
        });
    EXPECT_FALSE(decode_result);
    EXPECT_FALSE(decoder.has_accumulated_bytes(stream_instance));

    // 2. Fallback session buffer: accumulate partial bytes first
    decode_result = decoder.decode_payload(
        session_root, session_root, fallback_buffer, partial_bytes, sizeof(partial_bytes), 65536,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
        {
            return true;
        },
        []()
        {
        });
    EXPECT_TRUE(decode_result);
    EXPECT_FALSE(fallback_buffer.empty());

    // Send continuation where frame handler fails: fallback buffer must be cleared
    decode_result = decoder.decode_payload(
        session_root, session_root, fallback_buffer, continuation_bytes, sizeof(continuation_bytes), 65536,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
        {
            return false;
        },
        []()
        {
        });
    EXPECT_FALSE(decode_result);
    EXPECT_TRUE(fallback_buffer.empty());
}

/*---------------------------------------------------------------------------*/
/* PeerSessionManager Suite                                                  */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test peer session registration, direct lookup, and resolution by child stream.
 */
TEST(PeerSessionManagerSuite, PeerSessionRegistrationAndLookup)
{
    auto configuration = create_test_configuration("test160.yaml", 26160);
    TestCommunicationManager communication_orchestrator(configuration);
    PeerSessionStore &session_store = communication_orchestrator.peer_session_manager().session_store();

    EXPECT_TRUE(session_store.empty());
    EXPECT_EQ(session_store.size(), 0u);
    EXPECT_EQ(session_store.connected_peers_count(), 0u);

    auto *primary_connection = reinterpret_cast<struct lws *>(0x1000);
    auto *child_stream = reinterpret_cast<struct lws *>(0x1001);

    PeerSession *mock_peer = CommunicationTestAccess::register_mock_peer(communication_orchestrator, primary_connection, "127.0.0.1:45678", true, PeerLimit{});

    ASSERT_NE(mock_peer, nullptr);
    EXPECT_FALSE(session_store.empty());
    EXPECT_EQ(session_store.size(), 1u);
    EXPECT_EQ(session_store.connected_peers_count(), 1u);

    // Direct lookup
    EXPECT_EQ(session_store.find(primary_connection), mock_peer);
    EXPECT_EQ(session_store.find(reinterpret_cast<struct lws *>(0x9999)), nullptr);

    // Child stream resolution
    mock_peer->attach_active_stream(child_stream, 1u, test_node_identifier);
    struct lws *resolved_parent_instance = nullptr;
    PeerSession *resolved_session = session_store.resolve_session(child_stream, resolved_parent_instance);
    EXPECT_EQ(resolved_session, mock_peer);
    EXPECT_EQ(resolved_parent_instance, primary_connection);
}

/**
 * @brief Test individual session erasure and full clearing of sessions and cooldowns.
 */
TEST(PeerSessionManagerSuite, PeerSessionEraseAndClear)
{
    auto configuration = create_test_configuration("test161.yaml", 26161);
    TestCommunicationManager communication_orchestrator(configuration);
    PeerSessionStore &session_store = communication_orchestrator.peer_session_manager().session_store();

    auto *connection_one = reinterpret_cast<struct lws *>(0x2001);
    auto *connection_two = reinterpret_cast<struct lws *>(0x2002);

    CommunicationTestAccess::register_mock_peer(communication_orchestrator, connection_one, "127.0.0.1:4001", false, PeerLimit{});
    CommunicationTestAccess::register_mock_peer(communication_orchestrator, connection_two, "127.0.0.1:4002", false, PeerLimit{});
    EXPECT_EQ(session_store.size(), 2u);

    session_store.erase(connection_one);
    EXPECT_EQ(session_store.size(), 1u);
    EXPECT_EQ(session_store.find(connection_one), nullptr);
    EXPECT_NE(session_store.find(connection_two), nullptr);

    session_store.clear();
    EXPECT_TRUE(session_store.empty());
    EXPECT_EQ(session_store.size(), 0u);
}

/**
 * @brief Test recording and evaluation of reconnection cooldown timestamps.
 */
TEST(PeerSessionManagerSuite, PeerSessionReconnectCooldownTracking)
{
    auto configuration = create_test_configuration("test162.yaml", 26162);
    TestCommunicationManager communication_orchestrator(configuration);
    PeerSessionStore &session_store = communication_orchestrator.peer_session_manager().session_store();

    std::string const target_peer_address = "127.0.0.1:9090";
    auto const record_time = std::chrono::steady_clock::now();

    session_store.record_reconnect_cooldown(target_peer_address, record_time);

    // Clear verifies that cooldown storage is emptied cleanly without exception
    session_store.clear();
    EXPECT_TRUE(session_store.empty());
}

/**
 * @brief Test registration of peer sessions and clearing storage.
 */
TEST(PeerSessionManagerSuite, PeerSessionMockSessionsRegistrationAndClear)
{
    auto configuration = create_test_configuration("test163.yaml", 26163);
    TestCommunicationManager communication_orchestrator(configuration);
    PeerSessionStore &session_store = communication_orchestrator.peer_session_manager().session_store();

    EXPECT_TRUE(session_store.empty());

    auto *connection_instance = reinterpret_cast<struct lws *>(0x3001);
    CommunicationTestAccess::register_mock_peer(communication_orchestrator, connection_instance, "127.0.0.1:5001", true, PeerLimit{});

    EXPECT_FALSE(session_store.empty());
    EXPECT_EQ(session_store.size(), 1u);

    session_store.clear();
    EXPECT_TRUE(session_store.empty());
}

/*---------------------------------------------------------------------------*/
/* WebSocketReactor Suite                                                    */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test WebSocket reactor lifecycle, context access, and cleanup.
 */
TEST(WebSocketReactorSuite, WebSocketReactorLifecycleAndContext)
{
    auto configuration = create_test_configuration("test164.yaml", 26164);
    TestCommunicationManager communication_orchestrator(configuration);
    NetworkReactor &reactor = communication_orchestrator.network_reactor();

    EXPECT_NE(reactor.context(), nullptr);
}

/**
 * @brief Test WebSocket reactor TLS certificate credentials access and rotation.
 */
TEST(WebSocketReactorSuite, WebSocketReactorTransportLayerSecurityCertificateAccess)
{
    auto configuration = create_test_configuration("test165.yaml", 26165);
    TestCommunicationManager communication_orchestrator(configuration);
    NetworkReactor &reactor = communication_orchestrator.network_reactor();

    EXPECT_FALSE(reactor.tls_credentials().certificate_pem().empty());
    EXPECT_FALSE(reactor.tls_credentials().private_key_pem().empty());

    std::string const initial_certificate_pem = reactor.tls_credentials().certificate_pem();
    reactor.rotate_tls_certificate();

    EXPECT_FALSE(reactor.tls_credentials().certificate_pem().empty());
}

/**
 * @brief Test WebSocket reactor cancellation and event loop cycle dispatching.
 */
TEST(WebSocketReactorSuite, WebSocketReactorServiceAndCancellation)
{
    auto configuration = create_test_configuration("test166.yaml", 26166);
    TestCommunicationManager communication_orchestrator(configuration);
    NetworkReactor &reactor = communication_orchestrator.network_reactor();

    reactor.request_poll();
    int const service_result = reactor.service(0);
    EXPECT_GE(service_result, 0);
}

/**
 * @brief Test NetworkReactor bounded service wait duration using SUL timer.
 */
TEST(WebSocketReactorSuite, WebSocketReactorServiceTimeoutBoundedDuration)
{
    auto configuration = create_test_configuration("test166_sul.yaml", 26167);
    TestCommunicationManager communication_orchestrator(configuration);
    NetworkReactor &reactor = communication_orchestrator.network_reactor();

    int64_t maximum_elapsed_milliseconds = 0;
    for (int loop_index = 0; loop_index < 5; ++loop_index)
    {
        auto const start_timestamp = std::chrono::steady_clock::now();
        int const service_result = reactor.service(30);
        auto const elapsed_duration = std::chrono::duration_cast<std::chrono::milliseconds>((std::chrono::steady_clock::now() - start_timestamp));
        maximum_elapsed_milliseconds = std::max(maximum_elapsed_milliseconds, elapsed_duration.count());
        EXPECT_GE(service_result, 0);
    }
    EXPECT_GE(maximum_elapsed_milliseconds, 15);
    EXPECT_LE(maximum_elapsed_milliseconds, 1000);
}

/*---------------------------------------------------------------------------*/
/* IngressFrameProcessor Suite                                               */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test rejection of malformed protobuf bytes during ingress frame processing.
 */
TEST(IngressFrameProcessorSuite, IngressProcessorInvalidMeshFrameRejection)
{
    auto configuration = create_test_configuration("test167.yaml", 26167);
    TestCommunicationManager communication_orchestrator(configuration);
    InboundMessagePipeline &ingress_processor = communication_orchestrator.ingress_processor();

    auto *connection_instance = reinterpret_cast<struct lws *>(0x4001);
    PeerSession *mock_peer = communication_orchestrator.register_mock_peer(connection_instance, "127.0.0.1:4001", false);
    ASSERT_NE(mock_peer, nullptr);

    uint8_t invalid_bytes[8] = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};
    bool const process_result = ingress_processor.ingress_dispatcher().process_incoming_frame(connection_instance, mock_peer, invalid_bytes, sizeof(invalid_bytes), invalid_bytes, sizeof(invalid_bytes), 0, connection_instance);

    EXPECT_FALSE(process_result);
}

/**
 * @brief Test rejection of incoming mesh frame carrying all-zero source node identifier.
 */
TEST(IngressFrameProcessorSuite, IngressProcessorZeroSourceIdentifierRejection)
{
    auto configuration = create_test_configuration("test168.yaml", 26168);
    TestCommunicationManager communication_orchestrator(configuration);
    InboundMessagePipeline &ingress_processor = communication_orchestrator.ingress_processor();

    auto *connection_instance = reinterpret_cast<struct lws *>(0x4002);
    PeerSession *mock_peer = communication_orchestrator.register_mock_peer(connection_instance, "127.0.0.1:4002", false);
    ASSERT_NE(mock_peer, nullptr);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    NodeIdentifier const zero_identifier{};
    frame.set_source_universally_unique_identifier(zero_identifier.data(), zero_identifier.size());

    std::string const serialized_payload = frame.SerializeAsString();
    bool const process_result = ingress_processor.ingress_dispatcher().process_incoming_frame(connection_instance, mock_peer, reinterpret_cast<uint8_t const *>(serialized_payload.data()), serialized_payload.size(), reinterpret_cast<uint8_t const *>(serialized_payload.data()), serialized_payload.size(), 0, connection_instance);

    EXPECT_FALSE(process_result);
}

/**
 * @brief Test non-handshake data frame rejection before handshake has been completed.
 */
TEST(IngressFrameProcessorSuite, IngressProcessorNonHandshakeBeforeHandshakeCompleted)
{
    auto configuration = create_test_configuration("test169.yaml", 26169);
    TestCommunicationManager communication_orchestrator(configuration);
    InboundMessagePipeline &ingress_processor = communication_orchestrator.ingress_processor();

    auto *connection_instance = reinterpret_cast<struct lws *>(0x4003);
    PeerSession *mock_peer = communication_orchestrator.register_mock_peer(connection_instance, "127.0.0.1:4003", false);
    ASSERT_NE(mock_peer, nullptr);
    mock_peer->set_handshake_completed(false);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    NodeIdentifier const valid_identifier = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    frame.set_source_universally_unique_identifier(valid_identifier.data(), valid_identifier.size());
    auto *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(100);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("sensor/test");

    std::string const serialized_payload = frame.SerializeAsString();
    bool const process_result = ingress_processor.ingress_dispatcher().process_incoming_frame(connection_instance, mock_peer, reinterpret_cast<uint8_t const *>(serialized_payload.data()), serialized_payload.size(), reinterpret_cast<uint8_t const *>(serialized_payload.data()), serialized_payload.size(), 0, connection_instance);

    EXPECT_FALSE(process_result);
}

/**
 * @brief Test drop table sequence suppression during ingress processing.
 */
TEST(IngressFrameProcessorSuite, IngressProcessorDuplicateSequenceDropTableSuppression)
{
    auto configuration = create_test_configuration("test170.yaml", 26170);
    TestCommunicationManager communication_orchestrator(configuration);
    InboundMessagePipeline &ingress_processor = communication_orchestrator.ingress_processor();

    auto *connection_instance = reinterpret_cast<struct lws *>(0x4004);
    PeerSession *mock_peer = communication_orchestrator.register_mock_peer(connection_instance, "127.0.0.1:4004", false);
    ASSERT_NE(mock_peer, nullptr);
    mock_peer->set_handshake_completed(true);

    NodeIdentifier const valid_identifier = {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17};
    uint64_t const dropped_sequence = 999;
    communication_orchestrator.drop_table().insert(valid_identifier, dropped_sequence);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
    frame.set_source_universally_unique_identifier(valid_identifier.data(), valid_identifier.size());
    auto *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(dropped_sequence);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("telemetry/metrics");

    std::string const serialized_payload = frame.SerializeAsString();
    bool const process_result = ingress_processor.ingress_dispatcher().process_incoming_frame(connection_instance, mock_peer, reinterpret_cast<uint8_t const *>(serialized_payload.data()), serialized_payload.size(), reinterpret_cast<uint8_t const *>(serialized_payload.data()), serialized_payload.size(), 0, connection_instance);

    EXPECT_TRUE(process_result);
    // Message should be suppressed and not delivered to staged message
    EXPECT_FALSE(communication_orchestrator.pop_message().has_value());
}

/*
 * OutboundBroadcastPipeline Unit Test Suite (Tests 171-174)
 */

/**
 * @brief Test subject, size, and null payload validation in OutboundBroadcastPipeline.
 */
TEST(OutboundBroadcastPipelineSuite, OutboundPipelineSubjectAndPayloadValidation)
{
    auto configuration = create_test_configuration("test171.yaml", 26171);
    TestCommunicationManager communication_orchestrator(configuration);
    OutboundBroadcastPipeline &outbound_pipeline = communication_orchestrator.outbound_pipeline();

    uint8_t const sample_payload[] = {1, 2, 3, 4};
    std::size_t const sample_length = sizeof(sample_payload);

    // Empty subject rejected
    EXPECT_FALSE(outbound_pipeline.broadcast("", sample_payload, sample_length, ReliabilityMode::RELIABLE));

    // Excessive subject length rejected
    std::string const oversized_subject((MAXIMUM_SUBJECT_LENGTH + 1), 'a');
    EXPECT_FALSE(outbound_pipeline.broadcast(oversized_subject, sample_payload, sample_length, ReliabilityMode::RELIABLE));

    // Null payload data with non-zero size rejected
    EXPECT_FALSE(outbound_pipeline.broadcast("telemetry", nullptr, sample_length, ReliabilityMode::RELIABLE));

    // Payload size exceeding configured maximum rejected
    std::size_t const excessive_length = (static_cast<std::size_t>(communication_orchestrator.configuration().maximum_message_size_bytes()) + 1);
    EXPECT_FALSE(outbound_pipeline.broadcast("telemetry", sample_payload, excessive_length, ReliabilityMode::RELIABLE));
}

/**
 * @brief Test outbound broadcast rejection when no active peers are connected.
 */
TEST(OutboundBroadcastPipelineSuite, OutboundPipelineNoPeersRejection)
{
    auto configuration = create_test_configuration("test172.yaml", 26172);
    TestCommunicationManager communication_orchestrator(configuration);
    OutboundBroadcastPipeline &outbound_pipeline = communication_orchestrator.outbound_pipeline();

    uint8_t const sample_payload[] = {10, 20, 30};
    bool const broadcast_result = outbound_pipeline.broadcast("diagnostics/alerts", sample_payload, sizeof(sample_payload), ReliabilityMode::UNRELIABLE);

    EXPECT_FALSE(broadcast_result);
}

/**
 * @brief Test outbound message slicing, sequence registration, and queue draining.
 */
TEST(OutboundBroadcastPipelineSuite, OutboundPipelineMessageSlicingAndQueueServicing)
{
    auto configuration = create_test_configuration("test173.yaml", 26173);
    TestCommunicationManager communication_orchestrator(configuration);
    OutboundBroadcastPipeline &outbound_pipeline = communication_orchestrator.outbound_pipeline();

    auto *connection_instance = reinterpret_cast<struct lws *>(0x5001);
    PeerSession *mock_peer = communication_orchestrator.register_mock_peer(connection_instance, "127.0.0.1:5001", false);
    ASSERT_NE(mock_peer, nullptr);
    mock_peer->set_handshake_completed(true);

    uint8_t const test_payload[] = {'H', 'E', 'L', 'L', 'O'};
    std::size_t const payload_length = sizeof(test_payload);

    bool const broadcast_result = outbound_pipeline.broadcast("telemetry/sensor", test_payload, payload_length, ReliabilityMode::RELIABLE);

    EXPECT_TRUE(broadcast_result);

    // Verify chunk enqueued to mock peer upon servicing outbound queue
    outbound_pipeline.service_outbound_queue();
    EXPECT_GT(mock_peer->pending_count(), 0U);
}

/**
 * @brief Test broadcast sequence rollback removes entries from central registry and ring buffer.
 */
TEST(OutboundBroadcastPipelineSuite, OutboundPipelineRollbackSequence)
{
    auto configuration = create_test_configuration("test174.yaml", 26174);
    TestCommunicationManager communication_orchestrator(configuration);
    OutboundBroadcastPipeline &outbound_pipeline = communication_orchestrator.outbound_pipeline();

    uint64_t const arbitrary_sequence = 12345;
    uint8_t const sample_payload[] = {42, 43, 44};
    auto sliced_chunks = outbound_pipeline.slice_message("control/system", sample_payload, sizeof(sample_payload), ReliabilityMode::RELIABLE, arbitrary_sequence);
    ASSERT_FALSE(sliced_chunks.empty());

    communication_orchestrator.central_registry().register_sequence(arbitrary_sequence, sliced_chunks,
                                                                    [](uint64_t) noexcept
                                                                    {
                                                                        return false;
                                                                    });

    EXPECT_FALSE(communication_orchestrator.central_registry().get_sequence_chunks(arbitrary_sequence).empty());

    outbound_pipeline.rollback_broadcast_sequence(arbitrary_sequence, false);

    EXPECT_TRUE(communication_orchestrator.central_registry().get_sequence_chunks(arbitrary_sequence).empty());
}

/**
 * @brief Verify that single-chunk unreliable messages do not create child streams.
 */
TEST(OutboundBroadcastPipelineSuite, UnreliableSingleChunkDoesNotAllocateChildStream)
{
    auto configuration = create_test_configuration("test175.yaml", 26175);
    TestCommunicationManager communication_orchestrator(configuration);
    OutboundBroadcastPipeline &outbound_pipeline = communication_orchestrator.outbound_pipeline();

    auto *connection_instance = reinterpret_cast<struct lws *>(0x5002);
    PeerSession *mock_peer = communication_orchestrator.register_mock_peer(connection_instance, "127.0.0.1:5002", false);
    ASSERT_NE(mock_peer, nullptr);
    mock_peer->set_handshake_completed(true);

    uint8_t const sample_payload[] = {1, 2, 3, 4};
    uint64_t const arbitrary_sequence = 9999;
    auto sliced_chunks = outbound_pipeline.slice_message("telemetry/fast", sample_payload, sizeof(sample_payload), ReliabilityMode::UNRELIABLE, arbitrary_sequence);

    ASSERT_EQ(sliced_chunks.size(), 1U);
    EXPECT_TRUE(sliced_chunks.front()->is_terminal_chunk());
    EXPECT_EQ(sliced_chunks.front()->reliability_mode(), ReliabilityMode::UNRELIABLE);

    // Mock peer active stream must remain nullptr
    EXPECT_EQ(mock_peer->active_stream_websocket_instance(), nullptr);
}

/**
 * @brief Test ScheduledEventManager periodic event repetition and rescheduling.
 */
TEST(ScheduledEventManagerSuite, ScheduledEventManager_PeriodicExecutionAndRescheduling)
{
    sss::utility::ScheduledEventManager event_manager;

    uint32_t execution_count = 0;
    event_manager.schedule_periodic(std::chrono::milliseconds(100),
                                    [&execution_count](std::chrono::steady_clock::time_point const &)
                                    {
                                        ++execution_count;
                                    });

    EXPECT_EQ(event_manager.size(), 1u);
    ASSERT_TRUE(event_manager.next_due_deadline().has_value());
    auto const first_deadline = event_manager.next_due_deadline().value();

    // First cycle
    event_manager.dispatch_due_events(first_deadline);
    EXPECT_EQ(execution_count, 1u);
    EXPECT_EQ(event_manager.size(), 1u);

    // Second cycle
    event_manager.dispatch_due_events((first_deadline + std::chrono::milliseconds(100)));
    EXPECT_EQ(execution_count, 2u);
    EXPECT_EQ(event_manager.size(), 1u);

    // Third cycle
    event_manager.dispatch_due_events((first_deadline + std::chrono::milliseconds(200)));
    EXPECT_EQ(execution_count, 3u);
    EXPECT_EQ(event_manager.size(), 1u);
}

/**
 * @brief Test ScheduledEventManager empty state, size reporting, and clear method.
 */
TEST(ScheduledEventManagerSuite, ScheduledEventManager_EmptyAndClearSemantics)
{
    sss::utility::ScheduledEventManager event_manager;
    EXPECT_TRUE(event_manager.is_empty());
    EXPECT_EQ(event_manager.size(), 0u);
    EXPECT_FALSE(event_manager.next_due_deadline().has_value());

    event_manager.schedule_periodic(std::chrono::milliseconds(500),
                                    [](std::chrono::steady_clock::time_point const &)
                                    {
                                    });

    EXPECT_FALSE(event_manager.is_empty());
    EXPECT_EQ(event_manager.size(), 1u);
    EXPECT_TRUE(event_manager.next_due_deadline().has_value());

    event_manager.clear();
    EXPECT_TRUE(event_manager.is_empty());
    EXPECT_EQ(event_manager.size(), 0u);
    EXPECT_FALSE(event_manager.next_due_deadline().has_value());
}

/**
 * @brief Test TestCommunicationManager integration with ScheduledEventManager background events.
 */
TEST(ScheduledEventManagerSuite, CommunicationManager_ScheduledEventManagerIntegration)
{
    auto configuration = create_test_configuration("test179.yaml", 26179);
    TestCommunicationManager communication_orchestrator(configuration);

    sss::utility::ScheduledEventManager &event_manager = communication_orchestrator.scheduled_event_manager();

    // Verify default recurring events are registered (TLS rotation, handshake retransmission, peer reconnection, reassembly eviction).
    EXPECT_GE(event_manager.size(), 4u);
    EXPECT_TRUE(event_manager.next_due_deadline().has_value());

    // Process pass should execute due scheduled events cleanly
    EXPECT_FALSE(communication_orchestrator.process(0));
}

/**
 * @brief Test ScheduledEventManager periodic event deadline advancement preserves harmonic cadence without drift.
 */
TEST(ScheduledEventManagerSuite, PeriodicEventMonotonicAdvancementWithoutDrift)
{
    sss::utility::ScheduledEventManager event_manager;

    uint32_t execution_count = 0;
    event_manager.schedule_periodic(std::chrono::milliseconds(100),
                                    [&execution_count](std::chrono::steady_clock::time_point const &)
                                    {
                                        ++execution_count;
                                    });

    ASSERT_TRUE(event_manager.next_due_deadline().has_value());
    auto const first_deadline = event_manager.next_due_deadline().value();

    // Simulate 15ms latency jitter on first dispatch (arriving at first_deadline + 15ms)
    event_manager.dispatch_due_events((first_deadline + std::chrono::milliseconds(15)));
    EXPECT_EQ(execution_count, 1u);

    // Verify next deadline advanced monotonically to first_deadline + 100ms rather than drifting by 15ms
    EXPECT_EQ(event_manager.next_due_deadline().value(), (first_deadline + std::chrono::milliseconds(100)));

    // Dispatch at exact deadline
    event_manager.dispatch_due_events((first_deadline + std::chrono::milliseconds(100)));
    EXPECT_EQ(execution_count, 2u);
    EXPECT_EQ(event_manager.next_due_deadline().value(), (first_deadline + std::chrono::milliseconds(200)));
}

/**
 * @brief Test ScheduledEventManager rejection of non-positive intervals.
 */
TEST(ScheduledEventManagerSuite, PeriodicEventRejectsNonPositiveIntervals)
{
    sss::utility::ScheduledEventManager event_manager;

    EXPECT_THROW(
        {
            event_manager.schedule_periodic(std::chrono::milliseconds(0),
                                            [](std::chrono::steady_clock::time_point const &)
                                            {
                                            });
        },
        std::invalid_argument);

    EXPECT_THROW(
        {
            event_manager.schedule_periodic(std::chrono::milliseconds(-10),
                                            [](std::chrono::steady_clock::time_point const &)
                                            {
                                            });
        },
        std::invalid_argument);
}

/**
 * @brief Verify that ScheduledEventManager executes all due callbacks even when an earlier callback throws.
 */
TEST(ScheduledEventManagerSuite, ExceptionIsolationEnsuresSubsequentCallbacksExecute)
{
    sss::utility::ScheduledEventManager event_manager;

    bool task_after_exception_executed = false;

    event_manager.schedule_periodic(std::chrono::milliseconds(100),
                                    [](std::chrono::steady_clock::time_point const &)
                                    {
                                        throw std::runtime_error("Simulated callback failure");
                                    });

    event_manager.schedule_periodic(std::chrono::milliseconds(100),
                                    [&task_after_exception_executed](std::chrono::steady_clock::time_point const &)
                                    {
                                        task_after_exception_executed = true;
                                    });

    EXPECT_THROW({ event_manager.dispatch_due_events((std::chrono::steady_clock::now() + std::chrono::milliseconds(500))); }, std::runtime_error);

    EXPECT_TRUE(task_after_exception_executed);
    EXPECT_EQ(event_manager.size(), 2u);
}

/**
 * @brief Test SharedTransportContext accessor methods and clock delegation.
 */
TEST(SharedTransportContextSuite, SharedTransportContext_AccessorsAndClockDelegation)
{
    auto configuration = create_test_configuration("test180.yaml", 26180);
    TestCommunicationManager communication_orchestrator(configuration);

    sss::communication::SharedTransportContext &transport_context = communication_orchestrator.transport_context();

    EXPECT_EQ(transport_context.configuration().listen_port(), 26180);
    EXPECT_EQ(transport_context.node_identifier_bytes(), communication_orchestrator.node_identifier_bytes());
    EXPECT_EQ(transport_context.machine_boot_identifier().size(), 16u);

    // Advance clock on orchestrator and verify transport_context returns synchronized timestamp
    auto const initial_timestamp = transport_context.now();
    communication_orchestrator.advance_simulated_clock(std::chrono::milliseconds(500));
    auto const advanced_timestamp = transport_context.now();

    EXPECT_GE(std::chrono::duration_cast<std::chrono::milliseconds>((advanced_timestamp - initial_timestamp)).count(), 500);
}

/**
 * @brief Test PeerSession dynamic shared memory channel switching.
 */
TEST(TransportChannelSuite, TransportChannel_WireAndSharedMemoryPolymorphism)
{
    PeerSession session(nullptr, "127.0.0.1:9099", false, 64);
    EXPECT_FALSE(session.is_local_shared_memory());

    session.set_is_local_shared_memory(true);
    EXPECT_TRUE(session.is_local_shared_memory());

    session.set_is_local_shared_memory(false);
    EXPECT_FALSE(session.is_local_shared_memory());
}

/**
 * @brief Test CommunicationTestAccess fixture methods for privileged test operations.
 */
TEST(TestHooksSeparationSuite, CommunicationTestAccess_FixtureOperations)
{
    auto configuration = create_test_configuration("test182.yaml", 26182);
    TestCommunicationManager communication_orchestrator(configuration);

    // Mock peer registration via test access fixture
    auto mock_websocket_instance = reinterpret_cast<struct lws *>(0x9999);
    PeerSession *mock_session = CommunicationTestAccess::register_mock_peer(communication_orchestrator, mock_websocket_instance, "127.0.0.1:9099", true);
    ASSERT_NE(mock_session, nullptr);
    EXPECT_TRUE(mock_session->is_handshake_completed());

    // Clock advancement via test access fixture
    auto const initial_timestamp = communication_orchestrator.now();
    CommunicationTestAccess::advance_simulated_clock(communication_orchestrator, std::chrono::milliseconds(250));
    auto const advanced_timestamp = communication_orchestrator.now();
    EXPECT_GE(std::chrono::duration_cast<std::chrono::milliseconds>((advanced_timestamp - initial_timestamp)).count(), 250);

    // Node identifier modification via test access fixture
    NodeIdentifier new_identifier{};
    new_identifier.fill(0xAA);
    CommunicationTestAccess::set_node_identifier_bytes(communication_orchestrator, new_identifier);
    EXPECT_EQ(communication_orchestrator.node_identifier_bytes(), new_identifier);

    // Inject chunk via test access fixture
    std::vector<uint8_t> payload = {1, 2, 3, 4};
    bool const injection_result = CommunicationTestAccess::inject_test_chunk(communication_orchestrator, test_node_identifier, 500, 0, 1, payload, "test/fixture", ReliabilityMode::RELIABLE);
    EXPECT_TRUE(injection_result);

    // Verify injected message can be popped
    auto received_message = communication_orchestrator.pop_message();
    ASSERT_TRUE(received_message.has_value());
    EXPECT_EQ(received_message->subject, "test/fixture");
    EXPECT_EQ(received_message->payload_size, payload.size());
}

/**
 * @brief Test SharedMemoryManager stale segment cleanup and kernel advisory locking.
 */
TEST(MeshRoutingSuite, SharedMemoryManager_OrphanReclamationAndLocking)
{
    std::string const orphaned_segment_name = "/sss_112233445566778899aabbccddeeff00.shm";
    std::string const active_segment_name = "/sss_aabbccddeeff00112233445566778899.shm";

    std::filesystem::path const orphaned_filesystem_path = ("/dev/shm" + orphaned_segment_name);
    std::filesystem::path const active_filesystem_path = ("/dev/shm" + active_segment_name);

    // Clean up any remnants first
    shm_unlink(orphaned_segment_name.c_str());
    shm_unlink(active_segment_name.c_str());

    // 1. Create an orphaned segment and close file descriptor (unlocked)
    int const orphaned_file_descriptor = shm_open(orphaned_segment_name.c_str(), O_RDWR | O_CREAT, 0666);
    ASSERT_GE(orphaned_file_descriptor, 0);
    EXPECT_EQ(ftruncate(orphaned_file_descriptor, 4096), 0);
    close(orphaned_file_descriptor);

    // 2. Create an active segment and hold kernel advisory lock
    int const active_file_descriptor = shm_open(active_segment_name.c_str(), O_RDWR | O_CREAT, 0666);
    ASSERT_GE(active_file_descriptor, 0);
    EXPECT_EQ(ftruncate(active_file_descriptor, 4096), 0);
    EXPECT_EQ(flock(active_file_descriptor, LOCK_EX | LOCK_NB), 0);

    // Verify both files exist in /dev/shm
    EXPECT_TRUE(std::filesystem::exists(orphaned_filesystem_path));
    EXPECT_TRUE(std::filesystem::exists(active_filesystem_path));

    // 3. Execute orphan cleanup sweep
    SharedMemoryManager::cleanup_orphaned_segments();

    // 4. Verify orphaned segment was removed and active locked segment remains
    EXPECT_FALSE(std::filesystem::exists(orphaned_filesystem_path));
    EXPECT_TRUE(std::filesystem::exists(active_filesystem_path));

    // Clean up active segment
    flock(active_file_descriptor, LOCK_UN);
    close(active_file_descriptor);
    shm_unlink(active_segment_name.c_str());
}

/*---------------------------------------------------------------------------*/
/* ObjectPool Suite                                                          */
/*---------------------------------------------------------------------------*/

namespace
{
    class PooledTestItem
    {
    private:
        bool m_is_pooled{true};
        uint32_t m_value{0};

    public:
        void set_pooled(bool const is_pooled) noexcept
        {
            this->m_is_pooled = is_pooled;
        }

        [[nodiscard]] bool is_pooled() const noexcept
        {
            return this->m_is_pooled;
        }

        void set_value(uint32_t const value) noexcept
        {
            this->m_value = value;
        }

        [[nodiscard]] uint32_t value() const noexcept
        {
            return this->m_value;
        }
    };
} // namespace

/**
 * @brief Test ObjectPool instance acquisition, capacity exhaustion, and recycling.
 */
TEST(ObjectPoolSuite, ObjectPool_AcquisitionExhaustionAndRecycling)
{
    MemoryArena test_arena(4, 64, 0);
    ObjectPool<PooledTestItem> item_pool(test_arena, 4);

    EXPECT_EQ(item_pool.capacity(), 4u);
    EXPECT_EQ(item_pool.available_count(), 4u);

    // Acquire all 4 preallocated instances
    std::vector<PooledTestItem *> acquired_items;
    for (std::size_t index = 0; index < 4; ++index)
    {
        PooledTestItem *item_pointer = item_pool.acquire_raw();
        ASSERT_NE(item_pointer, nullptr);
        EXPECT_TRUE(item_pointer->is_pooled());
        item_pointer->set_value(static_cast<uint32_t>((index + 10)));
        acquired_items.push_back(item_pointer);
    }

    EXPECT_EQ(item_pool.available_count(), 0u);

    // 5th acquisition fails because arena has zero overflow budget
    PooledTestItem *exhausted_pointer = item_pool.acquire_raw();
    EXPECT_EQ(exhausted_pointer, nullptr);

    // Release first item back to pool
    item_pool.release_raw(acquired_items[0]);
    EXPECT_EQ(item_pool.available_count(), 1u);

    // Re-acquire recycles the released instance
    PooledTestItem *recycled_pointer = item_pool.acquire_raw();
    EXPECT_EQ(recycled_pointer, acquired_items[0]);
    EXPECT_EQ(recycled_pointer->value(), 10u);
    EXPECT_EQ(item_pool.available_count(), 0u);

    // Clean up all acquired items
    item_pool.release_raw(recycled_pointer);
    for (std::size_t index = 1; index < acquired_items.size(); ++index)
        item_pool.release_raw(acquired_items[index]);

    EXPECT_EQ(item_pool.available_count(), 4u);
}

/**
 * @brief Test ObjectPool concurrent acquisition and release across multiple worker threads.
 */
TEST(ObjectPoolSuite, ObjectPool_ConcurrentThreadSafety)
{
    MemoryArena test_arena(32, 64, 0);
    ObjectPool<PooledTestItem> item_pool(test_arena, 32);

    std::atomic<bool> start_flag{false};
    std::vector<std::thread> worker_threads;
    std::atomic<uint32_t> successful_operations{0};

    for (std::size_t thread_index = 0; thread_index < 4; ++thread_index)
    {
        worker_threads.emplace_back(
            [&item_pool, &start_flag, &successful_operations]()
            {
                while (!start_flag.load(std::memory_order_acquire))
                    std::this_thread::yield();

                for (std::size_t iteration = 0; iteration < 200; ++iteration)
                {
                    PooledTestItem *item_pointer = item_pool.acquire_raw();
                    if (item_pointer != nullptr)
                    {
                        item_pointer->set_value(static_cast<uint32_t>(iteration));
                        std::this_thread::yield();
                        item_pool.release_raw(item_pointer);
                        successful_operations.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
    }

    start_flag.store(true, std::memory_order_release);
    for (auto &thread : worker_threads)
        thread.join();

    EXPECT_GT(successful_operations.load(), 0u);
    EXPECT_EQ(item_pool.available_count(), 32u);
}

/**
 * @brief Test ObjectPool move construction and move assignment operators.
 */
TEST(ObjectPoolSuite, ObjectPool_MoveConstructionAndAssignment)
{
    MemoryArena test_arena(8, 64, 0);
    ObjectPool<PooledTestItem> source_pool(test_arena, 8);

    PooledTestItem *first_item = source_pool.acquire_raw();
    PooledTestItem *second_item = source_pool.acquire_raw();
    ASSERT_NE(first_item, nullptr);
    ASSERT_NE(second_item, nullptr);
    EXPECT_EQ(source_pool.available_count(), 6u);

    // Move construct
    ObjectPool<PooledTestItem> moved_constructed_pool(std::move(source_pool));
    EXPECT_EQ(source_pool.capacity(), 0u);
    EXPECT_EQ(moved_constructed_pool.capacity(), 8u);
    EXPECT_EQ(moved_constructed_pool.available_count(), 6u);

    // Release to moved pool
    moved_constructed_pool.release_raw(first_item);
    EXPECT_EQ(moved_constructed_pool.available_count(), 7u);

    // Move assign
    MemoryArena secondary_arena(2, 64, 0);
    ObjectPool<PooledTestItem> assigned_pool(secondary_arena, 2);
    assigned_pool = std::move(moved_constructed_pool);

    EXPECT_EQ(assigned_pool.capacity(), 8u);
    EXPECT_EQ(assigned_pool.available_count(), 7u);

    assigned_pool.release_raw(second_item);
    EXPECT_EQ(assigned_pool.available_count(), 8u);
}

/*---------------------------------------------------------------------------*/
/* ReliableRelayTracker Suite                                                */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test sequence registration and acknowledgment tracking in ReliableRelayTracker.
 */
TEST(ReliableRelayTrackerSuite, ReliableRelayTracker_SequenceRegistrationAndAckTracking)
{
    ReliableRelayTracker relay_tracker;

    EXPECT_EQ(relay_tracker.relay_count(), 0u);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 0u);

    auto *peer_one_websocket = reinterpret_cast<struct lws *>(0x5001);
    auto *peer_two_websocket = reinterpret_cast<struct lws *>(0x5002);

    MeshPendingReliableRelay pending_relay{};
    pending_relay.source_identifier = test_node_identifier;
    pending_relay.sequence_number = 101;
    pending_relay.subject = "telemetry/status";
    pending_relay.pending_peers = {peer_one_websocket, peer_two_websocket};
    pending_relay.creation_time = std::chrono::steady_clock::now();

    relay_tracker.add_relay(std::move(pending_relay));
    EXPECT_EQ(relay_tracker.relay_count(), 1u);

    MeshPendingReliableRelay *found_relay = relay_tracker.find_relay(test_node_identifier, 101);
    ASSERT_NE(found_relay, nullptr);
    EXPECT_EQ(found_relay->sequence_number, 101u);
    EXPECT_EQ(found_relay->subject, "telemetry/status");
    EXPECT_EQ(found_relay->pending_peers.size(), 2u);

    // Non-existent sequence lookup returns nullptr
    EXPECT_EQ(relay_tracker.find_relay(test_node_identifier, 999), nullptr);
}

/**
 * @brief Test purging peer references upon disconnection in ReliableRelayTracker.
 */
TEST(ReliableRelayTrackerSuite, ReliableRelayTracker_PurgePeerReferencesOnDisconnect)
{
    ReliableRelayTracker relay_tracker;

    auto *peer_alpha_websocket = reinterpret_cast<struct lws *>(0x6001);
    auto *peer_beta_websocket = reinterpret_cast<struct lws *>(0x6002);

    MeshPendingReliableRelay pending_relay{};
    pending_relay.source_identifier = test_node_identifier;
    pending_relay.sequence_number = 202;
    pending_relay.pending_peers = {peer_alpha_websocket, peer_beta_websocket};
    pending_relay.creation_time = std::chrono::steady_clock::now();

    relay_tracker.add_relay(std::move(pending_relay));

    auto is_matching_alpha = [peer_alpha_websocket](struct lws *candidate)
    {
        return (candidate == peer_alpha_websocket);
    };

    // Purge references to peer alpha
    relay_tracker.purge_peer_references(peer_alpha_websocket, is_matching_alpha, test_node_identifier);

    MeshPendingReliableRelay *found_relay = relay_tracker.find_relay(test_node_identifier, 202);
    ASSERT_NE(found_relay, nullptr);
    ASSERT_EQ(found_relay->pending_peers.size(), 1u);
    EXPECT_EQ(found_relay->pending_peers[0], peer_beta_websocket);

    // Purge references to peer beta
    auto is_matching_beta = [peer_beta_websocket](struct lws *candidate)
    {
        return (candidate == peer_beta_websocket);
    };
    relay_tracker.purge_peer_references(peer_beta_websocket, is_matching_beta, test_node_identifier);

    found_relay = relay_tracker.find_relay(test_node_identifier, 202);
    ASSERT_NE(found_relay, nullptr);
    EXPECT_TRUE(found_relay->pending_peers.empty());
}

/**
 * @brief Test purging child stream references matching predicate in ReliableRelayTracker.
 */
TEST(ReliableRelayTrackerSuite, ReliableRelayTracker_PurgeChildStreamMatching)
{
    ReliableRelayTracker relay_tracker;

    auto *parent_websocket = reinterpret_cast<struct lws *>(0x7001);
    auto *child_websocket = reinterpret_cast<struct lws *>(0x7002);

    MeshPendingReliableRelay pending_relay{};
    pending_relay.source_identifier = test_node_identifier;
    pending_relay.sequence_number = 303;
    pending_relay.source_websocket_instance = child_websocket;
    pending_relay.deferred_acknowledgment_peer = child_websocket;
    pending_relay.creation_time = std::chrono::steady_clock::now();

    relay_tracker.add_relay(std::move(pending_relay));

    auto is_matching_family = [parent_websocket, child_websocket](struct lws *candidate)
    {
        return ((candidate == parent_websocket) || (candidate == child_websocket));
    };

    // Purge when parent websocket is destroyed
    relay_tracker.purge_peer_references(parent_websocket, is_matching_family, test_node_identifier);

    MeshPendingReliableRelay *found_relay = relay_tracker.find_relay(test_node_identifier, 303);
    ASSERT_NE(found_relay, nullptr);
    EXPECT_EQ(found_relay->source_websocket_instance, nullptr);
    EXPECT_EQ(found_relay->deferred_acknowledgment_peer, nullptr);
}

/**
 * @brief Test duplicate acknowledgment suppression and draining in ReliableRelayTracker.
 */
TEST(ReliableRelayTrackerSuite, ReliableRelayTracker_DuplicateAcknowledgmentSuppression)
{
    ReliableRelayTracker relay_tracker;

    auto *peer_websocket = reinterpret_cast<struct lws *>(0x7001);
    auto const timestamp = std::chrono::steady_clock::now();

    // Record initial acknowledgment
    relay_tracker.record_acknowledgment(peer_websocket, 303, test_node_identifier, timestamp);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 1u);

    // Re-recording identical acknowledgment is suppressed
    relay_tracker.record_acknowledgment(peer_websocket, 303, test_node_identifier, timestamp);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 1u);

    // Record distinct sequence acknowledgment
    relay_tracker.record_acknowledgment(peer_websocket, 304, test_node_identifier, timestamp);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 2u);

    // Drain acknowledgments
    std::vector<MeshPendingAcknowledgment> drained = relay_tracker.pop_pending_acknowledgments();
    EXPECT_EQ(drained.size(), 2u);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 0u);
}

/**
 * @brief Test that purging peer references clears pending acknowledgments stored with endpoint identifier.
 */
TEST(ReliableRelayTrackerSuite, ReliableRelayTracker_PurgePendingAcknowledgmentsWithoutWebsocketHandle)
{
    ReliableRelayTracker relay_tracker;
    std::chrono::steady_clock::time_point const timestamp = std::chrono::steady_clock::now();

    NodeIdentifier const origin_peer = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};
    EndpointIdentifier const endpoint_id = static_cast<EndpointIdentifier>(42);

    relay_tracker.record_acknowledgment(endpoint_id, 777, origin_peer, timestamp);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 1u);

    // Purge references for non-matching peer does not remove it
    NodeIdentifier const different_peer = {0xFF, 0xEE, 0xDD, 0xCC, 0xBB, 0xAA, 0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11, 0x00};
    relay_tracker.purge_peer_references(
        nullptr,
        [](struct lws *)
        {
            return false;
        },
        different_peer);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 1u);

    // Purge references with matching origin_peer cleanly purges it
    relay_tracker.purge_peer_references(
        nullptr,
        [](struct lws *)
        {
            return false;
        },
        origin_peer);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 0u);
}

/*---------------------------------------------------------------------------*/
/* MeshRelayRouter Suite                                                     */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test split-horizon exclusion when evaluating relay targets in MeshRelayRouter.
 */
TEST(MeshRelayRouterSuite, MeshRelayRouter_SplitHorizonExclusion)
{
    auto configuration = create_test_configuration("test190.yaml", 26190);
    TestCommunicationManager communication_orchestrator(configuration);

    auto *peer_source_websocket = reinterpret_cast<struct lws *>(0x8001);
    auto *peer_target_websocket = reinterpret_cast<struct lws *>(0x8002);

    NodeIdentifier const source_node_identifier = {1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1};
    NodeIdentifier const target_node_identifier = {2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2};

    PeerSession *source_session = communication_orchestrator.register_mock_peer(peer_source_websocket, "127.0.0.1:8001", false);
    PeerSession *target_session = communication_orchestrator.register_mock_peer(peer_target_websocket, "127.0.0.1:8002", true);

    ASSERT_NE(source_session, nullptr);
    ASSERT_NE(target_session, nullptr);
    source_session->set_handshake_completed(true);
    target_session->set_handshake_completed(true);
    source_session->set_remote_identifier(source_node_identifier);
    target_session->set_remote_identifier(target_node_identifier);

    MeshRelayRouter &router = communication_orchestrator.outbound_pipeline().relay_router();

    // Evaluate targets arriving on peer_source_websocket
    MeshRelayDecision decision = router.evaluate_relay_targets(peer_source_websocket, source_node_identifier, 401, "control/heartbeat");

    // Ingress peer must be excluded by split horizon, downstream peer included
    EXPECT_TRUE(decision.has_remote_peers);
    ASSERT_EQ(decision.remote_endpoint_targets.size(), 1u);
    EXPECT_EQ(decision.remote_endpoint_targets[0], target_session->endpoint_identifier());
}

/**
 * @brief Test subject passing filter enforcement in MeshRelayRouter.
 */
TEST(MeshRelayRouterSuite, MeshRelayRouter_PassingFilterExclusion)
{
    auto configuration = create_test_configuration("test191.yaml", 26191);
    TestCommunicationManager communication_orchestrator(configuration);

    auto *peer_ingress = reinterpret_cast<struct lws *>(0x8011);
    auto *peer_restricted = reinterpret_cast<struct lws *>(0x8012);
    auto *peer_unrestricted = reinterpret_cast<struct lws *>(0x8013);

    PeerSession *session_ingress = communication_orchestrator.register_mock_peer(peer_ingress, "127.0.0.1:8011", false);
    PeerSession *session_restricted = communication_orchestrator.register_mock_peer(peer_restricted, "127.0.0.1:8012", true);
    PeerSession *session_unrestricted = communication_orchestrator.register_mock_peer(peer_unrestricted, "127.0.0.1:8013", true);

    ASSERT_NE(session_ingress, nullptr);
    ASSERT_NE(session_restricted, nullptr);
    ASSERT_NE(session_unrestricted, nullptr);

    session_ingress->set_handshake_completed(true);
    session_restricted->set_handshake_completed(true);
    session_unrestricted->set_handshake_completed(true);

    // Restrict passing on peer_restricted to only allowed subjects
    PeerLimit restricted_limit{};
    restricted_limit.passing = SubjectFilter({"telemetry/allowed"}, {});
    session_restricted->set_limit(restricted_limit);

    MeshRelayRouter &router = communication_orchestrator.outbound_pipeline().relay_router();

    NodeIdentifier const origin_identifier = {3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3};
    MeshRelayDecision decision = router.evaluate_relay_targets(peer_ingress, origin_identifier, 501, "telemetry/forbidden");

    // peer_restricted must be excluded because passing filter rejects telemetry/forbidden
    // peer_unrestricted must be included
    EXPECT_TRUE(decision.has_remote_peers);
    ASSERT_EQ(decision.remote_endpoint_targets.size(), 1u);
    EXPECT_EQ(decision.remote_endpoint_targets[0], session_unrestricted->endpoint_identifier());
}

/**
 * @brief Test segregation of local shared memory and remote network targets in MeshRelayRouter.
 */
TEST(MeshRelayRouterSuite, MeshRelayRouter_LocalSharedMemoryAndRemoteTargetSegregation)
{
    auto configuration = create_test_configuration("test192.yaml", 26192);
    TestCommunicationManager communication_orchestrator(configuration);

    auto *peer_ingress = reinterpret_cast<struct lws *>(0x8021);
    auto *peer_shm = reinterpret_cast<struct lws *>(0x8022);
    auto *peer_remote = reinterpret_cast<struct lws *>(0x8023);

    NodeIdentifier const shm_node_identifier = {4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4};
    NodeIdentifier const remote_node_identifier = {5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5};

    PeerSession *session_ingress = communication_orchestrator.register_mock_peer(peer_ingress, "127.0.0.1:8021", false);
    PeerSession *session_shm = communication_orchestrator.register_mock_peer(peer_shm, "127.0.0.1:8022", true);
    PeerSession *session_remote = communication_orchestrator.register_mock_peer(peer_remote, "127.0.0.1:8023", true);

    ASSERT_NE(session_ingress, nullptr);
    ASSERT_NE(session_shm, nullptr);
    ASSERT_NE(session_remote, nullptr);

    session_ingress->set_handshake_completed(true);
    session_shm->set_handshake_completed(true);
    session_shm->set_remote_identifier(shm_node_identifier);
    session_shm->set_is_local_shared_memory(true);

    session_remote->set_handshake_completed(true);
    session_remote->set_remote_identifier(remote_node_identifier);
    session_remote->set_is_local_shared_memory(false);

    MeshRelayRouter &router = communication_orchestrator.outbound_pipeline().relay_router();

    NodeIdentifier const origin_identifier = {6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6};
    MeshRelayDecision decision = router.evaluate_relay_targets(peer_ingress, origin_identifier, 601, "data/sample");

    // Decision must segregate shared memory peer from remote network peer
    if (decision.can_support_shared_memory)
    {
        EXPECT_TRUE(decision.has_local_shared_memory_peers);
        ASSERT_EQ(decision.target_local_shared_memory_peers.size(), 1u);
        EXPECT_EQ(decision.target_local_shared_memory_peers[0], shm_node_identifier);
    }

    EXPECT_TRUE(decision.has_remote_peers);
    EXPECT_GE(decision.remote_endpoint_targets.size(), 1u);
}

/*---------------------------------------------------------------------------*/
/* PeerSessionStore Suite                                                    */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test multi-index session lookup and resolution in PeerSessionStore.
 */
TEST(PeerSessionStoreSuite, PeerSessionStore_MultiIndexLookupAndResolution)
{
    PeerSessionStore session_store;

    auto *connection_websocket = reinterpret_cast<struct lws *>(0x9001);
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0x9002);

    NodeIdentifier const remote_identifier = {7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7};
    std::string const endpoint_address = "127.0.0.1:9001";

    auto new_session = std::make_unique<PeerSession>(connection_websocket, endpoint_address, true, 100u, PeerLimit{});
    new_session->set_remote_identifier(remote_identifier);

    PeerSession *raw_session_pointer = session_store.insert(connection_websocket, std::move(new_session));
    ASSERT_NE(raw_session_pointer, nullptr);

    // 1. Lookup by libwebsockets connection instance
    EXPECT_EQ(session_store.find(connection_websocket), raw_session_pointer);
    EXPECT_EQ(session_store.find(reinterpret_cast<struct lws *>(0xDEAD)), nullptr);

    // 2. Lookup by remote endpoint address
    {
        std::lock_guard<sss::communication::concurrency::RecursiveMutex> session_lock(session_store.mutex());
        EXPECT_EQ(session_store.find_by_address_locked(endpoint_address), raw_session_pointer);
        EXPECT_EQ(session_store.find_by_address_locked("127.0.0.1:9999"), nullptr);

        // 3. Lookup by binary node identifier
        EXPECT_EQ(session_store.find_by_identifier_locked(remote_identifier), raw_session_pointer);
        NodeIdentifier const unknown_identifier{};
        EXPECT_EQ(session_store.find_by_identifier_locked(unknown_identifier), nullptr);
    }

    // 4. Resolve child stream instance to primary session
    raw_session_pointer->attach_active_stream(child_stream_websocket, 1u, remote_identifier);
    struct lws *resolved_parent = nullptr;
    PeerSession *resolved_session = session_store.resolve_session(child_stream_websocket, resolved_parent);
    EXPECT_EQ(resolved_session, raw_session_pointer);
    EXPECT_EQ(resolved_parent, connection_websocket);

    // Erase and verify multi-index clean up
    EXPECT_TRUE(session_store.erase(connection_websocket));
    EXPECT_TRUE(session_store.empty());
    EXPECT_EQ(session_store.find(connection_websocket), nullptr);
    {
        std::lock_guard<sss::communication::concurrency::RecursiveMutex> session_lock(session_store.mutex());
        EXPECT_EQ(session_store.find_by_address_locked(endpoint_address), nullptr);
        EXPECT_EQ(session_store.find_by_identifier_locked(remote_identifier), nullptr);
    }
}

/**
 * @brief Test reconnect cooldown timing and clearing in PeerSessionStore.
 */
TEST(PeerSessionStoreSuite, PeerSessionStore_ReconnectCooldownEvaluationAndClearing)
{
    PeerSessionStore session_store;
    std::string const peer_address = "192.168.1.100:443";
    auto const baseline_timestamp = std::chrono::steady_clock::now();
    std::chrono::milliseconds const cooldown_threshold(3000);

    // Initially not in cooldown
    {
        std::lock_guard<sss::communication::concurrency::RecursiveMutex> session_lock(session_store.mutex());
        EXPECT_FALSE(session_store.is_reconnect_cooldown_active_locked(peer_address, baseline_timestamp, cooldown_threshold));
    }

    // Record cooldown timestamp
    session_store.record_reconnect_cooldown(peer_address, baseline_timestamp);

    // Within cooldown threshold (1 second later) -> active
    auto const within_cooldown_timestamp = (baseline_timestamp + std::chrono::milliseconds(1000));
    // After cooldown threshold (4 seconds later) -> inactive
    auto const after_cooldown_timestamp = (baseline_timestamp + std::chrono::milliseconds(4000));
    {
        std::lock_guard<sss::communication::concurrency::RecursiveMutex> session_lock(session_store.mutex());
        EXPECT_TRUE(session_store.is_reconnect_cooldown_active_locked(peer_address, within_cooldown_timestamp, cooldown_threshold));
        EXPECT_FALSE(session_store.is_reconnect_cooldown_active_locked(peer_address, after_cooldown_timestamp, cooldown_threshold));
    }

    // Explicit clear removes cooldown immediately
    session_store.record_reconnect_cooldown(peer_address, baseline_timestamp);
    {
        std::lock_guard<sss::communication::concurrency::RecursiveMutex> session_lock(session_store.mutex());
        EXPECT_TRUE(session_store.is_reconnect_cooldown_active_locked(peer_address, within_cooldown_timestamp, cooldown_threshold));

        session_store.clear_reconnect_cooldown_locked(peer_address);
        EXPECT_FALSE(session_store.is_reconnect_cooldown_active_locked(peer_address, within_cooldown_timestamp, cooldown_threshold));
    }
}

/**
 * @brief Test immutable routing snapshot generation and updates in PeerSessionStore.
 */
TEST(PeerSessionStoreSuite, PeerSessionStore_ImmutableRoutingSnapshotUpdates)
{
    PeerSessionStore session_store;

    // Initial snapshot is empty
    auto initial_snapshot = session_store.routing_snapshot();
    ASSERT_NE(initial_snapshot, nullptr);
    EXPECT_EQ(initial_snapshot->connected_peers.size(), 0u);

    // Insert session and complete handshake triggers snapshot rebuild
    auto *connection_websocket = reinterpret_cast<struct lws *>(0x9021);
    PeerSession *raw_session = session_store.insert(connection_websocket, std::make_unique<PeerSession>(connection_websocket, "10.0.0.1:4000", true, 100u, PeerLimit{}));
    ASSERT_NE(raw_session, nullptr);
    raw_session->set_handshake_completed(true);

    auto updated_snapshot = session_store.routing_snapshot();
    ASSERT_NE(updated_snapshot, nullptr);
    EXPECT_EQ(updated_snapshot->connected_peers.size(), 1u);

    // Old snapshot remains immutable
    EXPECT_EQ(initial_snapshot->connected_peers.size(), 0u);

    // Clear triggers snapshot rebuild
    session_store.clear();
    auto cleared_snapshot = session_store.routing_snapshot();
    ASSERT_NE(cleared_snapshot, nullptr);
    EXPECT_EQ(cleared_snapshot->connected_peers.size(), 0u);
}

/**
 * @brief Test that endpoint identifier allocation avoids collision and skips reserved IDs.
 */
TEST(PeerSessionStoreSuite, PeerSessionStore_EndpointIdentifierCollisionResilience)
{
    PeerSessionStore session_store;

    auto *connection_websocket_1 = reinterpret_cast<struct lws *>(0x9031);
    PeerSession *session_1 = session_store.insert(connection_websocket_1, std::make_unique<PeerSession>(connection_websocket_1, "10.0.0.1:4001", true, 100u, PeerLimit{}));
    ASSERT_NE(session_1, nullptr);
    EXPECT_NE(session_1->endpoint_identifier(), EndpointIdentifier::INVALID);
    EXPECT_NE(session_1->endpoint_identifier(), EndpointIdentifier::LOCAL_NODE);

    auto *connection_websocket_2 = reinterpret_cast<struct lws *>(0x9032);
    PeerSession *session_2 = session_store.insert(connection_websocket_2, std::make_unique<PeerSession>(connection_websocket_2, "10.0.0.2:4002", true, 100u, PeerLimit{}));
    ASSERT_NE(session_2, nullptr);
    EXPECT_NE(session_2->endpoint_identifier(), session_1->endpoint_identifier());
    EXPECT_NE(session_2->endpoint_identifier(), EndpointIdentifier::INVALID);
    EXPECT_NE(session_2->endpoint_identifier(), EndpointIdentifier::LOCAL_NODE);
}

/**
 * @brief Test that inserting a replacement session on existing handle unmaps old endpoint identifier.
 */
TEST(PeerSessionStoreSuite, PeerSessionStore_InsertReplacesExistingUnmapsOldEndpointIdentifier)
{
    PeerSessionStore session_store;
    auto *websocket_instance = reinterpret_cast<struct lws *>(0x5050);

    auto session_first = std::make_unique<PeerSession>(websocket_instance, "127.0.0.1:5050", true, 64);
    PeerSession *inserted_first = session_store.insert(websocket_instance, std::move(session_first));
    ASSERT_NE(inserted_first, nullptr);
    EndpointIdentifier const first_endpoint_id = inserted_first->endpoint_identifier();

    EXPECT_EQ(session_store.find(first_endpoint_id), inserted_first);

    // Replace session on same websocket instance
    auto session_second = std::make_unique<PeerSession>(websocket_instance, "127.0.0.1:5050", true, 64);
    PeerSession *inserted_second = session_store.insert(websocket_instance, std::move(session_second));
    ASSERT_NE(inserted_second, nullptr);
    EndpointIdentifier const second_endpoint_id = inserted_second->endpoint_identifier();

    EXPECT_NE(first_endpoint_id, second_endpoint_id);
    // Old endpoint identifier must no longer resolve to any session
    EXPECT_EQ(session_store.find(first_endpoint_id), nullptr);
    // New endpoint identifier resolves to second session
    EXPECT_EQ(session_store.find(second_endpoint_id), inserted_second);
}

/*---------------------------------------------------------------------------*/
/* InboundMessagePipeline Suite                                              */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test stream purging on disconnection in InboundMessagePipeline.
 */
TEST(InboundMessagePipelineSuite, InboundMessagePipeline_PurgeStreamOnDisconnection)
{
    auto configuration = create_test_configuration("test196.yaml", 26196);
    TestCommunicationManager communication_orchestrator(configuration);

    InboundMessagePipeline &inbound_pipeline = communication_orchestrator.mesh_engine().inbound_pipeline();
    auto *stream_instance = reinterpret_cast<struct lws *>(0x9101);

    // Purging a stream instance with no pending reassembly executes cleanly
    EXPECT_NO_THROW(inbound_pipeline.purge_stream(stream_instance));

    // Accessors return valid references
    EXPECT_EQ(inbound_pipeline.drop_sequence_cache().size(), 0u);
    EXPECT_EQ(inbound_pipeline.deduplication_sequence_cache().size(), 0u);
}

/**
 * @brief Test strict pending chunk eviction in InboundMessagePipeline.
 */
TEST(InboundMessagePipelineSuite, InboundMessagePipeline_StrictPendingChunkEvictionOnTimeout)
{
    auto configuration = create_test_configuration("test197.yaml", 26197);
    TestCommunicationManager communication_orchestrator(configuration);

    InboundMessagePipeline &inbound_pipeline = communication_orchestrator.mesh_engine().inbound_pipeline();

    // Evicting on clean state completes cleanly
    EXPECT_NO_THROW(inbound_pipeline.evict_stale_reassemblies(communication_orchestrator.now()));

    // Advancing simulated clock past timeout threshold
    communication_orchestrator.advance_simulated_clock(std::chrono::milliseconds(5000));
    EXPECT_NO_THROW(inbound_pipeline.evict_stale_reassemblies(communication_orchestrator.now()));
}

/*---------------------------------------------------------------------------*/
/* MeshEngine Suite                                                          */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test consolidated outbound transmission servicing loop in MeshEngine.
 */
TEST(MeshEngineSuite, MeshEngine_ServiceOutboundTransmissionsConsolidatedLoop)
{
    auto configuration = create_test_configuration("test198.yaml", 26198);
    TestCommunicationManager communication_orchestrator(configuration);

    MeshEngine &mesh_engine = communication_orchestrator.mesh_engine();

    // Consolidated servicing loop executes cleanly when queues are empty
    EXPECT_NO_THROW(mesh_engine.service_outbound_transmissions());

    // Verified accessor components are valid
    EXPECT_EQ(mesh_engine.session_manager().session_store().size(), 0u);
    EXPECT_EQ(mesh_engine.outbound_pipeline().outbound_queue().size(), 0u);
}

/**
 * @brief Test connection established and destroyed lifecycle dispatching in MeshEngine.
 */
TEST(MeshEngineSuite, MeshEngine_LifecycleRegistrationAndTeardownCallbacks)
{
    auto configuration = create_test_configuration("test199.yaml", 26199);
    TestCommunicationManager communication_orchestrator(configuration);

    MeshEngine &mesh_engine = communication_orchestrator.mesh_engine();
    auto *connection_websocket = reinterpret_cast<struct lws *>(0x9201);

    // Register mock peer through test access fixture
    PeerSession *mock_peer = CommunicationTestAccess::register_mock_peer(communication_orchestrator, connection_websocket, "127.0.0.1:9201", true);
    ASSERT_NE(mock_peer, nullptr);
    EXPECT_EQ(mesh_engine.session_manager().session_store().size(), 1u);

    // Connection established hook attaches drop callbacks cleanly
    EXPECT_NO_THROW(mesh_engine.on_connection_established(connection_websocket));

    // Disconnecting mock peer triggers cleanup and destroyed notification
    mesh_engine.disconnect_peer(connection_websocket);
    EXPECT_EQ(mesh_engine.session_manager().session_store().size(), 0u);
}

/**
 * @brief Verify that InboundStreamBuffer compacts unconsumed bytes when appending near maximum capacity.
 */
TEST(InboundStreamBufferSuite, CompactsWhenApproachingCapacity)
{
    InboundStreamBuffer stream_buffer;
    std::vector<uint8_t> initial_data(600, 0xAA);
    EXPECT_TRUE(stream_buffer.append(initial_data.data(), initial_data.size(), 1000));
    EXPECT_EQ(stream_buffer.size(), 600U);

    stream_buffer.consume(200);
    EXPECT_EQ(stream_buffer.size(), 400U);

    // Appending 500 bytes with maximum_capacity = 1000 succeeds because 400 + 500 = 900 <= 1000.
    std::vector<uint8_t> additional_data(500, 0xBB);
    EXPECT_TRUE(stream_buffer.append(additional_data.data(), additional_data.size(), 1000));
    EXPECT_EQ(stream_buffer.size(), 900U);

    // Appending 200 bytes exceeds 1000 (900 + 200 = 1100) and must return false.
    std::vector<uint8_t> overflowing_data(200, 0xCC);
    EXPECT_FALSE(stream_buffer.append(overflowing_data.data(), overflowing_data.size(), 1000));
}

/**
 * @brief Verify that InboundStreamBuffer consume with huge count or beyond size resets cleanly without integer overflow.
 */
TEST(InboundStreamBufferSuite, ConsumeBeyondSizeOrMaxUintResetsCleanlyWithoutOverflow)
{
    InboundStreamBuffer stream_buffer;
    std::vector<uint8_t> const initial_data = {1, 2, 3, 4, 5};
    EXPECT_TRUE(stream_buffer.append(initial_data.data(), initial_data.size(), 100));
    EXPECT_EQ(stream_buffer.size(), 5U);
    EXPECT_FALSE(stream_buffer.empty());

    // Consuming std::numeric_limits<std::size_t>::max() must not wrap around; it should clear the buffer
    stream_buffer.consume(std::numeric_limits<std::size_t>::max());
    EXPECT_EQ(stream_buffer.size(), 0U);
    EXPECT_TRUE(stream_buffer.empty());

    // Subsequent append must work as expected
    EXPECT_TRUE(stream_buffer.append(initial_data.data(), initial_data.size(), 100));
    EXPECT_EQ(stream_buffer.size(), 5U);
    EXPECT_FALSE(stream_buffer.empty());

    // Consuming more than current size but not max must also clear
    stream_buffer.consume(10);
    EXPECT_EQ(stream_buffer.size(), 0U);
    EXPECT_TRUE(stream_buffer.empty());
}

/**
 * @brief Verify that moving a PeerSession resets endpoint identifier on the moved-from instance.
 */
TEST(PeerSessionSuite, MoveOperationsResetEndpointIdentifier)
{
    auto *mock_websocket_instance = reinterpret_cast<struct lws *>(0x8001);
    PeerSession original_session(mock_websocket_instance, "127.0.0.1:8001", false, 100);
    original_session.set_endpoint_identifier(static_cast<EndpointIdentifier>(42));
    EXPECT_EQ(original_session.endpoint_identifier(), static_cast<EndpointIdentifier>(42));

    PeerSession moved_session(std::move(original_session));
    EXPECT_EQ(moved_session.endpoint_identifier(), static_cast<EndpointIdentifier>(42));
    EXPECT_EQ(original_session.endpoint_identifier(), EndpointIdentifier::INVALID);

    PeerSession target_session(reinterpret_cast<struct lws *>(0x8002), "127.0.0.1:8002", false, 100);
    target_session = std::move(moved_session);
    EXPECT_EQ(target_session.endpoint_identifier(), static_cast<EndpointIdentifier>(42));
    EXPECT_EQ(moved_session.endpoint_identifier(), EndpointIdentifier::INVALID);
}

/**
 * @brief Verify that set_ingress_paused does not call pause controller twice when active stream matches session handle.
 */
TEST(PeerSessionSuite, SetIngressPausedDoesNotDuplicatePauseOnSharedHandle)
{
    auto *mock_websocket_instance = reinterpret_cast<struct lws *>(0x8003);
    PeerSession session(mock_websocket_instance, "127.0.0.1:8003", false, 100);
    session.attach_active_stream(mock_websocket_instance, 1u, NodeIdentifier{});

    std::size_t pause_invocation_count = 0;
    session.set_stream_pause_controller(
        [&pause_invocation_count](struct lws *const, bool const)
        {
            ++pause_invocation_count;
        });

    session.set_ingress_paused(true);
    EXPECT_EQ(pause_invocation_count, 1U);
}

/**
 * @brief Verify that connect_to_peer safely ignores uninitialized endpoints.
 */
TEST(MeshSessionManagerSuite, ConnectToPeerRejectsEmptyOrZeroPortEndpoint)
{
    auto configuration = create_test_configuration("test176.yaml", 26176);
    TestCommunicationManager communication_orchestrator(configuration);

    PeerEndpoint const uninitialized_endpoint;
    EXPECT_NO_THROW(communication_orchestrator.mesh_engine().session_manager().connect_to_peer(uninitialized_endpoint));
}
