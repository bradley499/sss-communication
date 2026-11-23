#include "unit_test_fixture.hpp"

TEST(MeshRoutingSuite, EmptySubjectAndOutOfOrderContinuationSubjectFilteringEnforcement)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test137.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21137\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    // Ingress peer that sends messages
    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x137001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34618", false);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0xAA;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Configure incoming filter on ingress peer: only allow "authorized_topic"
    PeerLimit ingress_limit{};
    ingress_limit.incoming = SubjectFilter({"authorized_topic"}, {});
    ingress_session->set_limit(ingress_limit);

    // Downstream peer that only accepts "authorized_topic" for passing
    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x137002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34619", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0xBB;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing = SubjectFilter({"authorized_topic"}, {});
    downstream_session->set_limit(downstream_limit);

    // 1. Send single-chunk message with empty subject from ingress peer
    proto::MeshFrame empty_subject_frame;
    empty_subject_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    empty_subject_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame = empty_subject_frame.mutable_data();
    data_frame->set_sequence_number(1001);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_payload("payload");
    // Explicitly NO subject or empty subject

    std::string serialized_frame;
    empty_subject_frame.SerializeToString(&serialized_frame);

    uint8_t wire_buffer[512] = {0};
    std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));

    // Because ingress filter permits only "authorized_topic", empty subject message must be rejected and not queued to downstream peer
    EXPECT_EQ(downstream_session->pending_count(), 0u);

    // 2. Send continuation chunk (chunk_index = 1, total_chunks = 2) for a new sequence without chunk 0 having arrived
    proto::MeshFrame out_of_order_frame;
    out_of_order_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    out_of_order_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *out_of_order_data_frame = out_of_order_frame.mutable_data();
    out_of_order_data_frame->set_sequence_number(2002);
    out_of_order_data_frame->set_chunk_index(1);
    out_of_order_data_frame->set_total_chunks(2);
    out_of_order_data_frame->set_payload("continuation_payload");

    std::string serialized_out_of_order;
    out_of_order_frame.SerializeToString(&serialized_out_of_order);

    uint8_t out_of_order_wire_buffer[512] = {0};
    std::size_t const out_of_order_varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_out_of_order.size()));
    variable_length_integer_codec::encode_uint32(out_of_order_wire_buffer, static_cast<uint32_t>(serialized_out_of_order.size()));
    std::memcpy((out_of_order_wire_buffer + out_of_order_varint_bytes), serialized_out_of_order.data(), serialized_out_of_order.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, out_of_order_wire_buffer, (out_of_order_varint_bytes + serialized_out_of_order.size()));

    // Because downstream passing filter has restrictions and chunk 0 has not established authorization, continuation chunk must NOT be relayed
    EXPECT_EQ(downstream_session->pending_count(), 0u);
}

TEST(MeshRoutingSuite, StrictPassingMode_BuffersContinuationChunksBeforeChunkZeroAndReleasesOnAllowedChunkZero)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test138.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21138\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    // Ingress peer that sends chunks
    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x138001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34621", false);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0x11;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Downstream peer that allows passing "telemetry" with strict passing mode enabled
    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x138002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34622", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0x22;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing = SubjectFilter({"telemetry"}, {});
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    EXPECT_TRUE(hub_manager.is_strict_passing_active());

    // 1. Send chunk 1 of 2 first (continuation chunk arrived before chunk zero)
    proto::MeshFrame chunk_one_frame;
    chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame_one = chunk_one_frame.mutable_data();
    data_frame_one->set_sequence_number(3001);
    data_frame_one->set_chunk_index(1);
    data_frame_one->set_total_chunks(2);
    data_frame_one->set_payload("part_two");

    std::string serialized_chunk_one;
    chunk_one_frame.SerializeToString(&serialized_chunk_one);

    uint8_t wire_buffer_one[512] = {0};
    std::size_t const varint_bytes_one = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_chunk_one.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer_one, static_cast<uint32_t>(serialized_chunk_one.size()));
    std::memcpy((wire_buffer_one + varint_bytes_one), serialized_chunk_one.data(), serialized_chunk_one.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer_one, (varint_bytes_one + serialized_chunk_one.size()));

    // In strict passing mode, chunk 1 must be buffered and NOT relayed onwards before chunk zero arrives
    EXPECT_EQ(downstream_session->pending_count(), 0u);
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);

    // 2. Now send chunk 0 of 2 with allowed subject "telemetry"
    proto::MeshFrame chunk_zero_frame;
    chunk_zero_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame_zero = chunk_zero_frame.mutable_data();
    data_frame_zero->set_sequence_number(3001);
    data_frame_zero->set_chunk_index(0);
    data_frame_zero->set_total_chunks(2);
    data_frame_zero->set_subject("telemetry");
    data_frame_zero->set_payload("part_one");

    std::string serialized_chunk_zero;
    chunk_zero_frame.SerializeToString(&serialized_chunk_zero);

    uint8_t wire_buffer_zero[512] = {0};
    std::size_t const varint_bytes_zero = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_chunk_zero.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer_zero, static_cast<uint32_t>(serialized_chunk_zero.size()));
    std::memcpy((wire_buffer_zero + varint_bytes_zero), serialized_chunk_zero.data(), serialized_chunk_zero.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer_zero, (varint_bytes_zero + serialized_chunk_zero.size()));

    // After chunk zero verifies authorization, downstream peer must have received BOTH chunk 0 and chunk 1
    EXPECT_EQ(downstream_session->pending_count(), 2u);
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);

    // Verify ordering: chunk 0, then chunk 1
    auto queued_chunk_zero = downstream_session->pop_next_chunk();
    ASSERT_TRUE((queued_chunk_zero != nullptr));
    EXPECT_EQ(queued_chunk_zero->chunk_index(), 0u);

    auto queued_chunk_one = downstream_session->pop_next_chunk();
    ASSERT_TRUE((queued_chunk_one != nullptr));
    EXPECT_EQ(queued_chunk_one->chunk_index(), 1u);
}

TEST(MeshRoutingSuite, StrictPassingMode_DiscardsAndDropsBufferedContinuationChunksWhenChunkZeroDisallowed)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test139.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21139\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x139001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34623", false);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0x33;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Downstream peer that permits only "allowed_topic" with strict passing mode enabled
    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x139002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34624", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0x44;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing = SubjectFilter({"allowed_topic"}, {});
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    EXPECT_TRUE(hub_manager.is_strict_passing_active());

    // 1. Send chunk 1 of 2 first
    proto::MeshFrame chunk_one_frame;
    chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame_one = chunk_one_frame.mutable_data();
    data_frame_one->set_sequence_number(4001);
    data_frame_one->set_chunk_index(1);
    data_frame_one->set_total_chunks(2);
    data_frame_one->set_payload("secret_continuation");

    std::string serialized_chunk_one;
    chunk_one_frame.SerializeToString(&serialized_chunk_one);

    uint8_t wire_buffer_one[512] = {0};
    std::size_t const varint_bytes_one = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_chunk_one.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer_one, static_cast<uint32_t>(serialized_chunk_one.size()));
    std::memcpy((wire_buffer_one + varint_bytes_one), serialized_chunk_one.data(), serialized_chunk_one.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer_one, (varint_bytes_one + serialized_chunk_one.size()));

    EXPECT_EQ(downstream_session->pending_count(), 0u);
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);

    // 2. Now send chunk 0 with forbidden subject "forbidden_topic"
    proto::MeshFrame chunk_zero_frame;
    chunk_zero_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame_zero = chunk_zero_frame.mutable_data();
    data_frame_zero->set_sequence_number(4001);
    data_frame_zero->set_chunk_index(0);
    data_frame_zero->set_total_chunks(2);
    data_frame_zero->set_subject("forbidden_topic");
    data_frame_zero->set_payload("secret_chunk_zero");

    std::string serialized_chunk_zero;
    chunk_zero_frame.SerializeToString(&serialized_chunk_zero);

    uint8_t wire_buffer_zero[512] = {0};
    std::size_t const varint_bytes_zero = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_chunk_zero.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer_zero, static_cast<uint32_t>(serialized_chunk_zero.size()));
    std::memcpy((wire_buffer_zero + varint_bytes_zero), serialized_chunk_zero.data(), serialized_chunk_zero.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer_zero, (varint_bytes_zero + serialized_chunk_zero.size()));

    // Both chunk 0 and buffered chunk 1 must be discarded and dropped for downstream peer
    EXPECT_EQ(downstream_session->pending_count(), 0u);
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
}

TEST(MeshRoutingSuite, StrictPassingMode_PerPeerConfigurationAndYamlParsing)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test140.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21140\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"127.0.0.1\"\n";
        configuration_file << "    port: 34625\n";
        configuration_file << "    limit:\n";
        configuration_file << "      passing:\n";
        configuration_file << "        strict: true\n";
        configuration_file << "        allow:\n";
        configuration_file << "          - \"per_peer_topic\"\n";
        configuration_file << "  - hostname: \"127.0.0.1\"\n";
        configuration_file << "    port: 34626\n";
        configuration_file << "    limit:\n";
        configuration_file << "      passing:\n";
        configuration_file << "        allow:\n";
        configuration_file << "          - \"per_peer_topic\"\n";
        configuration_file.close();
    }

    Configuration parsed_configuration(configuration_file_path);
    ASSERT_EQ(parsed_configuration.known_peers().size(), 2u);
    EXPECT_TRUE(parsed_configuration.known_peers()[0].limit().passing.is_strict());
    EXPECT_TRUE(parsed_configuration.known_peers()[0].limit().passing.is_allowed("per_peer_topic"));
    EXPECT_FALSE(parsed_configuration.known_peers()[0].limit().passing.is_allowed("other_topic"));

    // Peer 2 has strict omitted (defaults to false)
    EXPECT_FALSE(parsed_configuration.known_peers()[1].limit().passing.is_strict());

    // Verify rejection if strict is placed directly under limit
    {
        std::filesystem::path const invalid_file_path = (temporary_directory / "test140_invalid_limit.yaml");
        std::ofstream invalid_file(invalid_file_path);
        invalid_file << "listen_port: 21141\n";
        invalid_file << "known_peers:\n";
        invalid_file << "  - hostname: \"127.0.0.1\"\n";
        invalid_file << "    port: 34627\n";
        invalid_file << "    limit:\n";
        invalid_file << "      strict: true\n";
        invalid_file.close();

        EXPECT_THROW({ Configuration invalid_configuration(invalid_file_path); }, std::invalid_argument);
    }

    // Verify rejection if strict is placed under incoming
    {
        std::filesystem::path const invalid_file_path = (temporary_directory / "test140_invalid_incoming.yaml");
        std::ofstream invalid_file(invalid_file_path);
        invalid_file << "listen_port: 21142\n";
        invalid_file << "known_peers:\n";
        invalid_file << "  - hostname: \"127.0.0.1\"\n";
        invalid_file << "    port: 34628\n";
        invalid_file << "    limit:\n";
        invalid_file << "      incoming:\n";
        invalid_file << "        strict: true\n";
        invalid_file.close();

        EXPECT_THROW({ Configuration invalid_configuration(invalid_file_path); }, std::invalid_argument);
    }
}

TEST(MeshRoutingSuite, StrictPassingMode_PerPeerAsymmetricRelay_NonStrictPeerReceivesEarlyChunksWhileStrictPeerBuffers)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test141.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21143\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    // Ingress peer
    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x141001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34631", false);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0x55;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Strict downstream peer (Peer A)
    auto *strict_websocket_instance = reinterpret_cast<struct lws *>(0x141002);
    PeerSession *strict_session = hub_manager.register_mock_peer(strict_websocket_instance, "127.0.0.1:34632", false);
    ASSERT_TRUE((strict_session != nullptr));
    strict_session->set_handshake_completed(true);

    NodeIdentifier strict_node_identifier{};
    strict_node_identifier[0] = 0x66;
    strict_session->set_remote_identifier(strict_node_identifier);

    PeerLimit strict_limit{};
    strict_limit.passing = SubjectFilter();
    strict_limit.passing.set_strict(true);
    strict_session->set_limit(strict_limit);

    // Non-strict downstream peer (Peer B) - unrestricted
    auto *non_strict_websocket_instance = reinterpret_cast<struct lws *>(0x141003);
    PeerSession *non_strict_session = hub_manager.register_mock_peer(non_strict_websocket_instance, "127.0.0.1:34633", false);
    ASSERT_TRUE((non_strict_session != nullptr));
    non_strict_session->set_handshake_completed(true);

    NodeIdentifier non_strict_node_identifier{};
    non_strict_node_identifier[0] = 0x77;
    non_strict_session->set_remote_identifier(non_strict_node_identifier);

    PeerLimit non_strict_limit{};
    non_strict_limit.passing = SubjectFilter();
    non_strict_limit.passing.set_strict(false);
    non_strict_session->set_limit(non_strict_limit);

    EXPECT_TRUE(hub_manager.is_strict_passing_active());

    // 1. Send chunk 1 of 2 first
    proto::MeshFrame chunk_one_frame;
    chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame_one = chunk_one_frame.mutable_data();
    data_frame_one->set_sequence_number(5001);
    data_frame_one->set_chunk_index(1);
    data_frame_one->set_total_chunks(2);
    data_frame_one->set_payload("payload_chunk_one");

    std::string serialized_chunk_one;
    chunk_one_frame.SerializeToString(&serialized_chunk_one);

    uint8_t wire_buffer_one[512] = {0};
    std::size_t const varint_bytes_one = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_chunk_one.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer_one, static_cast<uint32_t>(serialized_chunk_one.size()));
    std::memcpy((wire_buffer_one + varint_bytes_one), serialized_chunk_one.data(), serialized_chunk_one.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer_one, (varint_bytes_one + serialized_chunk_one.size()));

    // Non-strict peer received chunk 1 immediately; strict peer received 0 chunks
    EXPECT_EQ(non_strict_session->pending_count(), 1u);
    EXPECT_EQ(strict_session->pending_count(), 0u);
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);

    // 2. Send chunk 0 of 2 with allowed subject "telemetry"
    proto::MeshFrame chunk_zero_frame;
    chunk_zero_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame_zero = chunk_zero_frame.mutable_data();
    data_frame_zero->set_sequence_number(5001);
    data_frame_zero->set_chunk_index(0);
    data_frame_zero->set_total_chunks(2);
    data_frame_zero->set_subject("telemetry");
    data_frame_zero->set_payload("payload_chunk_zero");

    std::string serialized_chunk_zero;
    chunk_zero_frame.SerializeToString(&serialized_chunk_zero);

    uint8_t wire_buffer_zero[512] = {0};
    std::size_t const varint_bytes_zero = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_chunk_zero.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer_zero, static_cast<uint32_t>(serialized_chunk_zero.size()));
    std::memcpy((wire_buffer_zero + varint_bytes_zero), serialized_chunk_zero.data(), serialized_chunk_zero.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer_zero, (varint_bytes_zero + serialized_chunk_zero.size()));

    // Both peers now have 2 chunks, and the buffer is cleared
    EXPECT_EQ(non_strict_session->pending_count(), 2u);
    EXPECT_EQ(strict_session->pending_count(), 2u);
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);

    // Verify ordering for strict peer: chunk 0, then chunk 1
    auto strict_popped_zero = strict_session->pop_next_chunk();
    ASSERT_TRUE((strict_popped_zero != nullptr));
    EXPECT_EQ(strict_popped_zero->chunk_index(), 0u);

    auto strict_popped_one = strict_session->pop_next_chunk();
    ASSERT_TRUE((strict_popped_one != nullptr));
    EXPECT_EQ(strict_popped_one->chunk_index(), 1u);

    // Verify ordering for non-strict peer: chunk 1 (received first), then chunk 0
    auto non_strict_popped_one = non_strict_session->pop_next_chunk();
    ASSERT_TRUE((non_strict_popped_one != nullptr));
    EXPECT_EQ(non_strict_popped_one->chunk_index(), 1u);

    auto non_strict_popped_zero = non_strict_session->pop_next_chunk();
    ASSERT_TRUE((non_strict_popped_zero != nullptr));
    EXPECT_EQ(non_strict_popped_zero->chunk_index(), 0u);
}

TEST(MeshRoutingSuite, StrictPassingMode_EvictsExpiredSequencesWhenChunkZeroNeverArrives)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test142.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21144\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "reliable_reassembly_timeout_milliseconds: 5000\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"127.0.0.1\"\n";
        configuration_file << "    port: 34634\n";
        configuration_file << "    limit:\n";
        configuration_file << "      passing:\n";
        configuration_file << "        strict: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x142001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34635", false);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0x88;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Send chunk 1 of 2 (chunk 0 never arrives)
    proto::MeshFrame chunk_one_frame;
    chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

    auto *data_frame_one = chunk_one_frame.mutable_data();
    data_frame_one->set_sequence_number(6001);
    data_frame_one->set_chunk_index(1);
    data_frame_one->set_total_chunks(2);
    data_frame_one->set_payload("abandoned_continuation");

    std::string serialized_chunk_one;
    chunk_one_frame.SerializeToString(&serialized_chunk_one);

    uint8_t wire_buffer_one[512] = {0};
    std::size_t const varint_bytes_one = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_chunk_one.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer_one, static_cast<uint32_t>(serialized_chunk_one.size()));
    std::memcpy((wire_buffer_one + varint_bytes_one), serialized_chunk_one.data(), serialized_chunk_one.size());

    hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer_one, (varint_bytes_one + serialized_chunk_one.size()));

    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);

    // Advance simulated time past reliable reassembly timeout (5000 ms)
    hub_manager.advance_simulated_clock(std::chrono::milliseconds(6000));
    EXPECT_FALSE(hub_manager.process(0));

    // Stale sequence must be evicted
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
}

TEST(MeshRoutingSuite, StrictPassingMode_CapacityBoundingRejectsExcessSequences)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test143.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21145\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "reassembly_context_pool_capacity: 3\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"127.0.0.1\"\n";
        configuration_file << "    port: 34636\n";
        configuration_file << "    limit:\n";
        configuration_file << "      passing:\n";
        configuration_file << "        strict: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x143001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34637", false);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0x99;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    auto *strict_websocket_instance = reinterpret_cast<struct lws *>(0x143002);
    PeerSession *strict_session = hub_manager.register_mock_peer(strict_websocket_instance, "127.0.0.1:34638", true);
    ASSERT_TRUE((strict_session != nullptr));
    strict_session->set_handshake_completed(true);
    PeerLimit strict_limit{};
    strict_limit.passing = SubjectFilter();
    strict_limit.passing.set_strict(true);
    strict_session->set_limit(strict_limit);

    // Buffer chunk 1 for sequences 101, 102, 103 (up to capacity of 3)
    for (uint64_t sequence_number = 101; sequence_number <= 103; ++sequence_number)
    {
        proto::MeshFrame frame;
        frame.set_mode(proto::ReliabilityMode::RELIABLE);
        frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = frame.mutable_data();
        data_frame->set_sequence_number(sequence_number);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("payload");

        std::string serialized_frame;
        frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 3u);

    // Attempt to buffer 4th UNRELIABLE sequence (exceeds capacity of 3 -> must be rejected)
    {
        proto::MeshFrame excess_unreliable_frame;
        excess_unreliable_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
        excess_unreliable_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = excess_unreliable_frame.mutable_data();
        data_frame->set_sequence_number(104);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("excess_unreliable_payload");

        std::string serialized_excess;
        excess_unreliable_frame.SerializeToString(&serialized_excess);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_excess.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_excess.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_excess.data(), serialized_excess.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_excess.size()));
    }

    // Capacity must prevent 4th UNRELIABLE sequence from being allocated
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 3u);

    // Attempt to buffer 4th RELIABLE sequence (exceeds capacity of 3 -> buffered with backpressure so reliable sequence is never corrupted)
    {
        proto::MeshFrame excess_reliable_frame;
        excess_reliable_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        excess_reliable_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = excess_reliable_frame.mutable_data();
        data_frame->set_sequence_number(105);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("excess_reliable_payload");

        std::string serialized_excess;
        excess_reliable_frame.SerializeToString(&serialized_excess);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_excess.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_excess.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_excess.data(), serialized_excess.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_excess.size()));
    }

    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 4u);
    EXPECT_TRUE(hub_manager.is_stream_arena_paused(ingress_websocket_instance));
}

TEST(MeshRoutingSuite, StrictPassingMode_InvalidStrictTypeThrowsInvalidArgument)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test144_invalid.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21146\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"127.0.0.1\"\n";
        configuration_file << "    port: 34638\n";
        configuration_file << "    limit:\n";
        configuration_file << "      passing:\n";
        configuration_file << "        strict: \"not_a_boolean\"\n";
        configuration_file.close();
    }

    EXPECT_THROW({ Configuration parsed_configuration(configuration_file_path); }, std::invalid_argument);
}

TEST(MeshRoutingSuite, IngressMalformedFrameDrop)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test145_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21149\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x145001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34641", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0x81;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x145002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34642", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0x82;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    // Frame with total_chunks == 0
    {
        proto::MeshFrame malformed_frame;
        malformed_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        malformed_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = malformed_frame.mutable_data();
        data_frame->set_sequence_number(4001);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(0);
        data_frame->set_payload("invalid_zero_chunks");

        std::string serialized_frame;
        malformed_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(downstream_session->pending_count(), 0u);
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
    }

    // Frame with chunk_index >= total_chunks
    {
        proto::MeshFrame malformed_frame;
        malformed_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        malformed_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = malformed_frame.mutable_data();
        data_frame->set_sequence_number(4002);
        data_frame->set_chunk_index(3);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("invalid_index_exceeds_total");

        std::string serialized_frame;
        malformed_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(downstream_session->pending_count(), 0u);
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
    }

    // Frame with total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE
    {
        proto::MeshFrame malformed_frame;
        malformed_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        malformed_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = malformed_frame.mutable_data();
        data_frame->set_sequence_number(4003);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks((MAXIMUM_CHUNKS_PER_SEQUENCE + 1));
        data_frame->set_payload("invalid_excessive_chunks");

        std::string serialized_frame;
        malformed_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(downstream_session->pending_count(), 0u);
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
    }
}

TEST(MeshRoutingSuite, StrictPassingDropParity_UnreliableQueueSaturationDoesNotDispatchContinuationChunks)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test146_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21150\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x146001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34651", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0x91;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Downstream strict peer
    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x146002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34652", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0x92;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    // Buffer continuation chunk 1 first for sequence 5001
    {
        proto::MeshFrame chunk_one_frame;
        chunk_one_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
        chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_one_frame.mutable_data();
        data_frame->set_sequence_number(5001);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("continuation_content");

        std::string serialized_frame;
        chunk_one_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);
        EXPECT_EQ(downstream_session->pending_count(), 0u);
    }

    // Artificially saturate downstream peer queue to maximum_pending_packets_per_peer (10)
    for (uint32_t saturation_index = 0; saturation_index < 10u; ++saturation_index)
    {
        auto dummy_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, (8000 + saturation_index), 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "dummy", downstream_node_identifier);
        EXPECT_TRUE(downstream_session->enqueue_chunk(dummy_chunk, false, 5000, std::chrono::steady_clock::now()));
    }
    EXPECT_EQ(downstream_session->pending_count(), 10u);

    // Send chunk 0 for sequence 5001 under UNRELIABLE mode
    {
        proto::MeshFrame chunk_zero_frame;
        chunk_zero_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
        chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_zero_frame.mutable_data();
        data_frame->set_sequence_number(5001);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("head_content");

        std::string serialized_frame;
        chunk_zero_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    // Because chunk 0 was dropped due to queue saturation, continuation chunk 1 must NOT be dispatched!
    EXPECT_EQ(downstream_session->pending_count(), 10u);
    // Strict pending buffer must be cleared
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
}

TEST(MeshRoutingSuite, StrictPassingDropParity_DisallowedSubjectOnOneStrictPeerOnlyRelaysToAdmittedPeer)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test147_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21151\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x147001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34661", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0xA1;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Strict Peer A: allows "allowed_subject"
    auto *strict_websocket_instance_a = reinterpret_cast<struct lws *>(0x147002);
    PeerSession *strict_session_a = hub_manager.register_mock_peer(strict_websocket_instance_a, "127.0.0.1:34662", false);
    ASSERT_TRUE((strict_session_a != nullptr));
    strict_session_a->set_handshake_completed(true);

    NodeIdentifier strict_node_identifier_a{};
    strict_node_identifier_a[0] = 0xA2;
    strict_session_a->set_remote_identifier(strict_node_identifier_a);

    PeerLimit limit_a{};
    limit_a.passing = SubjectFilter({"allowed_subject"}, {});
    limit_a.passing.set_strict(true);
    strict_session_a->set_limit(limit_a);

    // Strict Peer B: allows "other_subject" only
    auto *strict_websocket_instance_b = reinterpret_cast<struct lws *>(0x147003);
    PeerSession *strict_session_b = hub_manager.register_mock_peer(strict_websocket_instance_b, "127.0.0.1:34663", false);
    ASSERT_TRUE((strict_session_b != nullptr));
    strict_session_b->set_handshake_completed(true);

    NodeIdentifier strict_node_identifier_b{};
    strict_node_identifier_b[0] = 0xA3;
    strict_session_b->set_remote_identifier(strict_node_identifier_b);

    PeerLimit limit_b{};
    limit_b.passing = SubjectFilter({"other_subject"}, {});
    limit_b.passing.set_strict(true);
    strict_session_b->set_limit(limit_b);

    // Send chunk 1 first for sequence 6001
    {
        proto::MeshFrame chunk_one_frame;
        chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_one_frame.mutable_data();
        data_frame->set_sequence_number(6001);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("payload_one");

        std::string serialized_frame;
        chunk_one_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);
        EXPECT_EQ(strict_session_a->pending_count(), 0u);
        EXPECT_EQ(strict_session_b->pending_count(), 0u);
    }

    // Send chunk 0 with subject "allowed_subject"
    {
        proto::MeshFrame chunk_zero_frame;
        chunk_zero_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_zero_frame.mutable_data();
        data_frame->set_sequence_number(6001);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(2);
        data_frame->set_subject("allowed_subject");
        data_frame->set_payload("payload_zero");

        std::string serialized_frame;
        chunk_zero_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    // Peer A admitted chunk 0 and should receive both chunk 0 and chunk 1
    EXPECT_EQ(strict_session_a->pending_count(), 2u);
    // Peer B disallowed chunk 0 and must receive zero chunks
    EXPECT_EQ(strict_session_b->pending_count(), 0u);
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
}

TEST(ConfigurationSuite, ConfigurationLimitsPluralKeyRejected)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test148_limits.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21148\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"127.0.0.1\"\n";
        configuration_file << "    port: 34671\n";
        configuration_file << "    limits:\n";
        configuration_file << "      passing:\n";
        configuration_file << "        strict: true\n";
        configuration_file << "        allow:\n";
        configuration_file << "          - \"plural_topic\"\n";
        configuration_file.close();
    }

    EXPECT_THROW({ Configuration parsed_configuration(configuration_file_path); }, std::invalid_argument);
}

TEST(ConfigurationSuite, ConfigurationBufferSizeLowerBoundValidation)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);

    // Buffer size below 512 bytes is rejected
    {
        std::filesystem::path const small_buffer_path = (temporary_directory / "test154_small_buffer.yaml");
        std::ofstream configuration_file(small_buffer_path);
        configuration_file << "listen_port: 21154\n";
        configuration_file << "buffer_size_bytes: 256\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration parsed_configuration(small_buffer_path); }, std::invalid_argument);
    }

    // Zero buffer size is rejected
    {
        std::filesystem::path const zero_buffer_path = (temporary_directory / "test154_zero_buffer.yaml");
        std::ofstream configuration_file(zero_buffer_path);
        configuration_file << "listen_port: 21155\n";
        configuration_file << "buffer_size_bytes: 0\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration parsed_configuration(zero_buffer_path); }, std::invalid_argument);
    }

    // Buffer size of 512 bytes is accepted
    {
        std::filesystem::path const valid_buffer_512_path = (temporary_directory / "test154_valid_buffer_512.yaml");
        std::ofstream configuration_file(valid_buffer_512_path);
        configuration_file << "listen_port: 21156\n";
        configuration_file << "buffer_size_bytes: 512\n";
        configuration_file.close();

        EXPECT_NO_THROW({ Configuration parsed_configuration(valid_buffer_512_path); });
    }

    // Buffer size of 1024 bytes is accepted
    {
        std::filesystem::path const valid_buffer_path = (temporary_directory / "test154_valid_buffer.yaml");
        std::ofstream configuration_file(valid_buffer_path);
        configuration_file << "listen_port: 21157\n";
        configuration_file << "buffer_size_bytes: 1024\n";
        configuration_file.close();

        EXPECT_NO_THROW({ Configuration parsed_configuration(valid_buffer_path); });
    }
}

TEST(ConfigurationSuite, ConfigurationPermissiveUnknownKeysAndNestedSections)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);

    // 1. Direct configuration with unknown arbitrary keys alongside valid keys
    {
        std::filesystem::path const unknown_keys_path = (temporary_directory / "test184_unknown_keys.yaml");
        std::ofstream configuration_file(unknown_keys_path);
        configuration_file << "listen_port: 21184\n";
        configuration_file << "extra_unknown_property: \"arbitrary_value\"\n";
        configuration_file << "future_schema_extension:\n";
        configuration_file << "  sub_field: 42\n";
        configuration_file.close();

        EXPECT_NO_THROW({
            Configuration const parsed_configuration(unknown_keys_path);
            EXPECT_EQ(parsed_configuration.listen_port(), 21184);
        });
    }

    // 2. Nested communication section with peer root keys alongside communication
    {
        std::filesystem::path const nested_sections_path = (temporary_directory / "test184_nested_sections.yaml");
        std::ofstream configuration_file(nested_sections_path);
        configuration_file << "application_name: \"sample_application\"\n";
        configuration_file << "logging:\n";
        configuration_file << "  level: \"debug\"\n";
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21185\n";
        configuration_file << "  buffer_size_bytes: 2048\n";
        configuration_file << "  extra_subsystem_flag: true\n";
        configuration_file.close();

        EXPECT_NO_THROW({
            Configuration const parsed_configuration(nested_sections_path);
            EXPECT_EQ(parsed_configuration.listen_port(), 21185);
            EXPECT_EQ(parsed_configuration.buffer_size_bytes(), 2048u);
        });
    }
}

/**
 * @brief Test default values, YAML parsing, setters, and bounds validation for hardened configuration fields.
 */
TEST(ConfigurationSuite, NetworkReactorAndSecurityHardeningParametersValidation)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);

    // 1. Verify default values
    std::filesystem::path const default_configuration_path = (temporary_directory / "default_hardening_config.yaml");
    {
        std::ofstream configuration_file(default_configuration_path);
        configuration_file << "listen_port: 21190\n";
        configuration_file.close();
    }

    Configuration default_configuration(default_configuration_path);
    EXPECT_EQ(default_configuration.listen_address(), "0.0.0.0");
    EXPECT_EQ(default_configuration.deduplication_cache_size(), 10000u);
    EXPECT_EQ(default_configuration.reliable_stream_pool_size(), 4u);

    // 2. Verify explicit YAML parsing
    std::filesystem::path const custom_configuration_path = (temporary_directory / "custom_hardening_config.yaml");
    {
        std::ofstream configuration_file(custom_configuration_path);
        configuration_file << "listen_port: 21191\n";
        configuration_file << "listen_address: \"127.0.0.1\"\n";
        configuration_file << "deduplication_cache_size: 50000\n";
        configuration_file << "reliable_stream_pool_size: 16\n";
        configuration_file.close();
    }

    Configuration custom_configuration(custom_configuration_path);
    EXPECT_EQ(custom_configuration.listen_address(), "127.0.0.1");
    EXPECT_EQ(custom_configuration.deduplication_cache_size(), 50000u);
    EXPECT_EQ(custom_configuration.reliable_stream_pool_size(), 16u);

    Configuration const minimum_pool_configuration(YAML::Load("listen_port: 21190\nreliable_stream_pool_size: 1\n"));
    EXPECT_EQ(minimum_pool_configuration.reliable_stream_pool_size(), 1u);

    Configuration const maximum_pool_configuration(YAML::Load("listen_port: 21190\nreliable_stream_pool_size: 64\n"));
    EXPECT_EQ(maximum_pool_configuration.reliable_stream_pool_size(), 64u);

    // 3. Verify explicit YAML validation for listen_address, deduplication_cache_size, and reliable_stream_pool_size
    EXPECT_THROW({ Configuration const empty_address_configuration(YAML::Load("listen_port: 21190\nlisten_address: \"\"\n")); }, std::invalid_argument);
    EXPECT_THROW({ Configuration const truncated_address_configuration(YAML::Load("listen_port: 21190\nlisten_address: \"10.0.0\"\n")); }, std::invalid_argument);
    EXPECT_THROW({ Configuration const out_of_range_address_configuration(YAML::Load("listen_port: 21190\nlisten_address: \"999.1.1.1\"\n")); }, std::invalid_argument);
    EXPECT_THROW({ Configuration const ipv6_address_configuration(YAML::Load("listen_port: 21190\nlisten_address: \"::1\"\n")); }, std::invalid_argument);
    EXPECT_THROW({ Configuration const zero_cache_configuration(YAML::Load("listen_port: 21190\ndeduplication_cache_size: 0\n")); }, std::invalid_argument);
    EXPECT_THROW({ Configuration const zero_pool_configuration(YAML::Load("listen_port: 21190\nreliable_stream_pool_size: 0\n")); }, std::invalid_argument);
    EXPECT_THROW({ Configuration const oversized_pool_configuration(YAML::Load("listen_port: 21190\nreliable_stream_pool_size: 65\n")); }, std::invalid_argument);

    std::filesystem::path const invalid_address_path = (temporary_directory / "invalid_addr_config.yaml");
    {
        std::ofstream configuration_file(invalid_address_path);
        configuration_file << "listen_port: 21192\n";
        configuration_file << "listen_address: \"malformed_ip\"\n";
        configuration_file.close();
    }
    EXPECT_THROW({ Configuration const invalid_configuration(invalid_address_path); }, std::invalid_argument);

    std::filesystem::path const invalid_cache_path = (temporary_directory / "invalid_cache_config.yaml");
    {
        std::ofstream configuration_file(invalid_cache_path);
        configuration_file << "listen_port: 21193\n";
        configuration_file << "deduplication_cache_size: 0\n";
        configuration_file.close();
    }
    EXPECT_THROW({ Configuration const invalid_configuration(invalid_cache_path); }, std::invalid_argument);
}

TEST(MeshRoutingSuite, StrictPassingDropParity_InOrderChunkZeroDroppedPreventsContinuationChunks)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test149_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21152\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x149001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34681", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0xB1;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    // Strict downstream peer
    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x149002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34682", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0xB2;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    // 1. Artificially saturate downstream peer queue to maximum_pending_packets_per_peer (10)
    for (uint32_t saturation_index = 0; saturation_index < 10u; ++saturation_index)
    {
        auto dummy_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, (8100 + saturation_index), 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "dummy", downstream_node_identifier);
        EXPECT_TRUE(downstream_session->enqueue_chunk(dummy_chunk, false, 5000, std::chrono::steady_clock::now()));
    }
    EXPECT_EQ(downstream_session->pending_count(), 10u);

    // 2. Send chunk 0 first for sequence 7001 under UNRELIABLE mode
    // Because downstream queue is saturated, chunk 0 must be dropped and recorded as dropped for downstream peer
    {
        proto::MeshFrame chunk_zero_frame;
        chunk_zero_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
        chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_zero_frame.mutable_data();
        data_frame->set_sequence_number(7001);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(2);
        data_frame->set_subject("sensor_data");
        data_frame->set_payload("chunk_zero_head");

        std::string serialized_frame;
        chunk_zero_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    // Downstream peer queue remains at 10 (chunk 0 was not enqueued)
    EXPECT_EQ(downstream_session->pending_count(), 10u);

    // 3. Now drain one packet from downstream queue so space is available
    auto popped_chunk = downstream_session->pop_next_chunk();
    EXPECT_TRUE((popped_chunk != nullptr));
    EXPECT_EQ(downstream_session->pending_count(), 9u);

    // 4. Send chunk 1 for sequence 7001
    // Even though space is available and topic was allowed on chunk 0, continuation chunk 1 MUST NOT be enqueued!
    {
        proto::MeshFrame chunk_one_frame;
        chunk_one_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
        chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_one_frame.mutable_data();
        data_frame->set_sequence_number(7001);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("chunk_one_tail");

        std::string serialized_frame;
        chunk_one_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    // Downstream peer queue must still be 9 (chunk 1 was dropped, not enqueued!)
    EXPECT_EQ(downstream_session->pending_count(), 9u);
}

TEST(MeshRoutingSuite, BufferStrictPendingChunk_RejectsConflictingTotalChunks)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test150_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21153\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x150001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34691", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0xC1;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x150002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34692", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0xC2;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    // 1. Send chunk 1 with total_chunks = 3
    {
        proto::MeshFrame chunk_one_frame;
        chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_one_frame.mutable_data();
        data_frame->set_sequence_number(8001);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(3);
        data_frame->set_payload("part_one");

        std::string serialized_frame;
        chunk_one_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);
    }

    // 2. Send chunk 2 with conflicting total_chunks = 5
    // Conflicting chunk must trigger purge of strict pending buffer for sequence 8001
    {
        proto::MeshFrame conflicting_frame;
        conflicting_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        conflicting_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = conflicting_frame.mutable_data();
        data_frame->set_sequence_number(8001);
        data_frame->set_chunk_index(2);
        data_frame->set_total_chunks(5);
        data_frame->set_payload("conflicting_part");

        std::string serialized_frame;
        conflicting_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
    }
}

TEST(MeshRoutingSuite, MultiMachineClockDisparity_RemoteOriginTimestampSeparatedFromLocalEvictionClock)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test151_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21154\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x151001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34701", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0xD1;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x151002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34702", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0xD2;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    // Send chunk 1 first with an epoch timestamp of 0 (distant past relative to current epoch)
    {
        proto::MeshFrame chunk_one_frame;
        chunk_one_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
        chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_one_frame.mutable_data();
        data_frame->set_sequence_number(9001);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_timestamp_milliseconds(0);
        data_frame->set_payload("part_one");

        std::string serialized_frame;
        chunk_one_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);
    }

    // Call eviction routine. Under the fix, arrival_time uses local monotonic clock, so it must not be evicted
    hub_manager.ingress_processor().evict_stale_reassemblies(hub_manager.now());
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);

    // Send chunk 0 to complete sequence
    {
        proto::MeshFrame chunk_zero_frame;
        chunk_zero_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
        chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_zero_frame.mutable_data();
        data_frame->set_sequence_number(9001);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(2);
        data_frame->set_timestamp_milliseconds(0);
        data_frame->set_subject("clock_test");
        data_frame->set_payload("part_zero");

        std::string serialized_frame;
        chunk_zero_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
    EXPECT_EQ(downstream_session->pending_count(), 2u);
}

TEST(MeshRoutingSuite, IngressSocketDestructionPurgesStrictPendingChunksEvenForMultiHopOriginIdentifier)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test152_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21155\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x152001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34711", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0xE1;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x152002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34712", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0xE2;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    // Multi-hop origin identifier (different from ingress_node_identifier)
    NodeIdentifier multi_hop_origin_identifier{};
    multi_hop_origin_identifier[0] = 0xE9;

    // Ingress delivers chunk 1 with multi_hop_origin_identifier
    {
        proto::MeshFrame chunk_one_frame;
        chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        chunk_one_frame.set_source_universally_unique_identifier(multi_hop_origin_identifier.data(), multi_hop_origin_identifier.size());

        auto *data_frame = chunk_one_frame.mutable_data();
        data_frame->set_sequence_number(9100);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("routed_hop_data");

        std::string serialized_frame;
        chunk_one_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
        EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);
    }

    // Ingress connection terminates
    hub_manager.handle_destroy(ingress_websocket_instance);

    // All strict pending chunks received across the destroyed ingress socket must be purged
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
}

TEST(MeshRoutingSuite, StrictPendingChunkBufferingUnderArenaSaturationAppliesBackpressureToReliableStream)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test153_config.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21156\n";
        configuration_file << "arena_size_bytes: 131072\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: 0\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *ingress_websocket_instance = reinterpret_cast<struct lws *>(0x153001);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket_instance, "127.0.0.1:34721", true);
    ASSERT_TRUE((ingress_session != nullptr));
    ingress_session->set_handshake_completed(true);

    NodeIdentifier ingress_node_identifier{};
    ingress_node_identifier[0] = 0xF1;
    ingress_session->set_remote_identifier(ingress_node_identifier);

    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x153002);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34722", false);
    ASSERT_TRUE((downstream_session != nullptr));
    downstream_session->set_handshake_completed(true);

    NodeIdentifier downstream_node_identifier{};
    downstream_node_identifier[0] = 0xF2;
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing.set_strict(true);
    downstream_session->set_limit(downstream_limit);

    // Exhaust arena slots completely so acquire_slot will fail
    std::vector<SlotDescriptor> exhausted_slots;
    while (hub_manager.arena().available_slots() > 0)
        exhausted_slots.push_back(hub_manager.arena().acquire_slot(65536));
    EXPECT_EQ(hub_manager.arena().available_slots(), 0u);

    // Ingress delivers RELIABLE continuation chunk 1 while arena is exhausted
    {
        proto::MeshFrame chunk_one_frame;
        chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        chunk_one_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_one_frame.mutable_data();
        data_frame->set_sequence_number(9200);
        data_frame->set_chunk_index(1);
        data_frame->set_total_chunks(2);
        data_frame->set_payload("saturated_reliable_chunk");

        std::string serialized_frame;
        chunk_one_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    // Because memory was saturated, RELIABLE chunk was buffered in fallback wire storage and ingress stream was paused
    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 1u);
    EXPECT_TRUE(hub_manager.is_stream_arena_paused(ingress_websocket_instance));

    // Release slots to restore arena capacity
    exhausted_slots.clear();
    EXPECT_GT(hub_manager.arena().available_slots(), 0u);

    // Now deliver chunk 0 for sequence 9200 and verify both chunk 0 and chunk 1 are delivered to the strict downstream peer
    {
        proto::MeshFrame chunk_zero_frame;
        chunk_zero_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        chunk_zero_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());

        auto *data_frame = chunk_zero_frame.mutable_data();
        data_frame->set_sequence_number(9200);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(2);
        data_frame->set_subject("allowed/strict/topic");
        data_frame->set_payload("head_reliable_chunk");

        std::string serialized_frame;
        chunk_zero_frame.SerializeToString(&serialized_frame);

        uint8_t wire_buffer[512] = {0};
        std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_frame.size()));
        variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket_instance, wire_buffer, (varint_bytes + serialized_frame.size()));
    }

    EXPECT_EQ(hub_manager.strict_pending_sequences_count(), 0u);
    EXPECT_EQ(downstream_session->pending_count(), 2u);
}

TEST(MeshRoutingSuite, PeerHandshakeSynchronizationOutgoingRestrictionsEnforcement)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test138.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21138\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: 127.0.0.1\n";
        configuration_file << "    port: 34620\n";
        configuration_file << "    limit:\n";
        configuration_file << "      outgoing:\n";
        configuration_file << "        allow:\n";
        configuration_file << "          - authorized_topic\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    // Register an active sequence in central registry with empty subject (unresolvable)
    uint64_t const test_sequence_number = 7701;
    SlotDescriptor slot = hub_manager.arena().acquire_slot(256);
    ASSERT_TRUE(slot.is_valid());

    auto descriptor = hub_manager.descriptor_pool()->acquire_descriptor(std::move(slot), nullptr, 0, 128, 1, 127, test_sequence_number, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "", hub_manager.node_identifier_bytes());
    ASSERT_TRUE((descriptor != nullptr));

    hub_manager.central_registry().register_sequence(test_sequence_number, descriptor);
    EXPECT_TRUE(hub_manager.central_registry().is_full_message(test_sequence_number));

    // Connect mock peer matching known peer configuration with outgoing subject filter
    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x138001);

    PeerLimit peer_limit{};
    peer_limit.outgoing = SubjectFilter({"authorized_topic"}, {});
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34620", false, peer_limit);
    ASSERT_TRUE((peer_session != nullptr));

    proto::MeshFrame handshake_frame;
    handshake_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    NodeIdentifier remote_identifier{};
    remote_identifier[0] = 0xBB;
    handshake_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());

    auto *handshake = handshake_frame.mutable_handshake();
    handshake->set_protocol_version(proto::PROTOCOL_VERSION_1);
    handshake->set_listen_port(34620);

    std::string serialized_handshake;
    handshake_frame.SerializeToString(&serialized_handshake);

    uint8_t wire_buffer[512] = {0};
    std::size_t const varint_bytes = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(serialized_handshake.size()));
    variable_length_integer_codec::encode_uint32(wire_buffer, static_cast<uint32_t>(serialized_handshake.size()));
    std::memcpy((wire_buffer + varint_bytes), serialized_handshake.data(), serialized_handshake.size());

    hub_manager.handle_incoming_payload(peer_websocket_instance, wire_buffer, (varint_bytes + serialized_handshake.size()));

    EXPECT_TRUE(peer_session->is_handshake_completed());
    EXPECT_TRUE(peer_session->limit().outgoing.has_restrictions());

    // Because the active sequence had an empty unresolvable subject, it must not be enqueued to this restricted peer
    EXPECT_FALSE(peer_session->contains_chunk(descriptor));
    EXPECT_EQ(peer_session->pending_count(), 0u);
}

TEST(MeshRoutingSuite, PeerSaturationCapacityOverflowSafeArithmetic)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_overflow_arithmetic.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21139\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x139001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34621", false);
    ASSERT_TRUE((peer_session != nullptr));

    NodeIdentifier remote_node_identifier{};
    remote_node_identifier[0] = 0xAA;
    peer_session->set_remote_identifier(remote_node_identifier);
    peer_session->set_handshake_completed(true);
    peer_session->set_is_local_shared_memory(false);

    // Pre-fill remote peer queue to saturation (pending_count == maximum_pending_packets_per_peer == 2)
    auto dummy_chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "dummy/topic_one", hub_manager.node_identifier_bytes());
    auto dummy_chunk_two = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 11, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "dummy/topic_two", hub_manager.node_identifier_bytes());

    EXPECT_TRUE(peer_session->enqueue_chunk(dummy_chunk_one, false, 0, hub_manager.now()));
    EXPECT_TRUE(peer_session->enqueue_chunk(dummy_chunk_two, false, 0, hub_manager.now()));
    EXPECT_EQ(peer_session->pending_count(), 2u);

    // Any broadcast attempt must fail without integer overflow
    std::vector<uint8_t> payload = {1, 2, 3, 4};
    bool const broadcast_result = hub_manager.broadcast("test/topic", payload.data(), payload.size(), ReliabilityMode::RELIABLE);
    EXPECT_FALSE(broadcast_result);

    // Pop one chunk so pending_count becomes 1 (capacity remaining is 1)
    auto popped_chunk = peer_session->pop_next_chunk();
    EXPECT_TRUE((popped_chunk != nullptr));
    EXPECT_EQ(peer_session->pending_count(), 1u);

    // Multi-chunk broadcast requiring 2 chunks must still be rejected (2 > (2 - 1))
    std::vector<uint8_t> large_payload((hub_manager.arena().slot_size_bytes() * 2), 0x55);
    bool const large_broadcast_result = hub_manager.broadcast("test/topic", large_payload.data(), large_payload.size(), ReliabilityMode::RELIABLE);
    EXPECT_FALSE(large_broadcast_result);
}
