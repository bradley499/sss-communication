#include "unit_test_fixture.hpp"

TEST(MeshRoutingSuite, SharedMemoryIngressSplitHorizonRelayingToRemotePeer)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test98.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21098\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1024\n";
        configuration_file << "unreliable_reassembly_timeout_milliseconds: 50\n";
        configuration_file << "reliable_reassembly_timeout_milliseconds: 30000\n";
        configuration_file << "unreliable_stagnation_timeout_milliseconds: 100\n";
        configuration_file << "drop_stagnant_unreliable_on_peer_backpressure: true\n";
        configuration_file << "enable_ingress_saturation_drop: true\n";
        configuration_file << "ingress_saturation_drop_threshold: 0.80\n";
        configuration_file << "flow_control_resume_threshold: 0.70\n";
        configuration_file << "dropped_message_cache_size: 10000\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const remote_node_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};
    NodeIdentifier const disallowed_node_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};

    auto *mock_websocket_instance_source = reinterpret_cast<struct lws *>(0x9801);
    auto *mock_websocket_instance_remote = reinterpret_cast<struct lws *>(0x9802);
    auto *mock_websocket_instance_disallowed = reinterpret_cast<struct lws *>(0x9803);

    PeerSession *source_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_source, "127.0.0.1:21098", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_remote_identifier(source_node_identifier);
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_is_local_shared_memory(true);

    PeerSession *remote_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_remote, "127.0.0.1:21099", true);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_remote_identifier(remote_node_identifier);
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_is_local_shared_memory(false);

    PeerLimit disallowed_peer_limit;
    disallowed_peer_limit.passing = SubjectFilter({}, {"shm/relayed_topic"});
    PeerSession *disallowed_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_disallowed, "127.0.0.1:21100", true, disallowed_peer_limit);
    ASSERT_TRUE((disallowed_peer_session != nullptr));
    disallowed_peer_session->set_remote_identifier(disallowed_node_identifier);
    disallowed_peer_session->set_handshake_completed(true);
    disallowed_peer_session->set_is_local_shared_memory(false);

    // Create shared memory segment for the source node
    SharedMemoryManager source_shared_memory_manager(source_node_identifier, (64ULL * 1024ULL * 1024ULL));
    ASSERT_TRUE(source_shared_memory_manager.is_valid());

    std::vector<uint8_t> const payload_data = {10, 20, 30, 40, 50, 60, 70, 80};
    std::vector<NodeIdentifier> const target_peers = {hub_manager.node_identifier_bytes()};
    uint64_t const sequence_number = 42;

    auto const optional_offset = source_shared_memory_manager.write_payload(source_node_identifier, sequence_number, payload_data.data(), payload_data.size(), target_peers);
    ASSERT_TRUE(optional_offset.has_value());

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(sequence_number);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("shm/relayed_topic");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_shared_memory_offset(optional_offset.value());
    data_frame->set_shared_memory_length(payload_data.size());

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    bool const frame_processed = hub_manager.process_incoming_frame(mock_websocket_instance_source, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size);
    EXPECT_TRUE(frame_processed);

    // Verify local delivery on hub node
    auto delivered_message = hub_manager.pop_message();
    ASSERT_TRUE(delivered_message.has_value());
    EXPECT_EQ(delivered_message->subject, "shm/relayed_topic");
    EXPECT_EQ(delivered_message->source_node_identifier, source_node_identifier);
    EXPECT_EQ(delivered_message->payload_size, payload_data.size());
    EXPECT_EQ(std::memcmp(delivered_message->data(), payload_data.data(), payload_data.size()), 0);

    // Verify source peer received only the acknowledgment frame and not a relay of its own data frame
    EXPECT_EQ(source_peer_session->pending_count(), 1u);
    auto const acknowledgment_chunk = source_peer_session->peek_next_chunk();
    ASSERT_TRUE((acknowledgment_chunk != nullptr));
    EXPECT_EQ(acknowledgment_chunk->sequence_number(), 0u);
    EXPECT_EQ(acknowledgment_chunk->subject(), "");
    EXPECT_EQ(acknowledgment_chunk->source_node_identifier(), hub_manager.node_identifier_bytes());

    // Verify subject filtering: disallowed peer must not receive the relay chunk
    EXPECT_EQ(disallowed_peer_session->pending_count(), 0u);

    // Verify remote peer receives the sliced relay chunk
    EXPECT_EQ(remote_peer_session->pending_count(), 1u);
    auto const relayed_chunk = remote_peer_session->peek_next_chunk();
    ASSERT_TRUE((relayed_chunk != nullptr));
    EXPECT_EQ(relayed_chunk->sequence_number(), sequence_number);
    EXPECT_EQ(relayed_chunk->reliability_mode(), ReliabilityMode::RELIABLE);
    EXPECT_EQ(relayed_chunk->subject(), "shm/relayed_topic");
    EXPECT_EQ(relayed_chunk->source_node_identifier(), source_node_identifier);
}

TEST(MeshRoutingSuite, SharedMemoryIngressReliableDownstreamSaturationDefersAckAndRelaysOnDrain)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test99.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21199\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "unreliable_reassembly_timeout_milliseconds: 50\n";
        configuration_file << "reliable_reassembly_timeout_milliseconds: 30000\n";
        configuration_file << "unreliable_stagnation_timeout_milliseconds: 100\n";
        configuration_file << "drop_stagnant_unreliable_on_peer_backpressure: true\n";
        configuration_file << "enable_ingress_saturation_drop: true\n";
        configuration_file << "ingress_saturation_drop_threshold: 0.80\n";
        configuration_file << "flow_control_resume_threshold: 0.70\n";
        configuration_file << "dropped_message_cache_size: 10000\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const remote_node_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};

    auto *mock_websocket_instance_source = reinterpret_cast<struct lws *>(0x9901);
    auto *mock_websocket_instance_remote = reinterpret_cast<struct lws *>(0x9902);

    PeerSession *source_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_source, "127.0.0.1:21201", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_remote_identifier(source_node_identifier);
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_is_local_shared_memory(true);

    PeerSession *remote_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_remote, "127.0.0.1:21202", true);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_remote_identifier(remote_node_identifier);
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_is_local_shared_memory(false);

    // Pre-fill remote peer queue to saturation (maximum_pending_packets_per_peer = 2)
    auto dummy_chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "dummy/topic_one", hub_manager.node_identifier_bytes());
    auto dummy_chunk_two = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 11, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "dummy/topic_two", hub_manager.node_identifier_bytes());

    EXPECT_TRUE(remote_peer_session->enqueue_chunk(dummy_chunk_one, false, 0, hub_manager.now()));
    EXPECT_TRUE(remote_peer_session->enqueue_chunk(dummy_chunk_two, false, 0, hub_manager.now()));
    EXPECT_EQ(remote_peer_session->pending_count(), 2u);

    // Create shared memory segment for the source node
    SharedMemoryManager source_shared_memory_manager(source_node_identifier, (64ULL * 1024ULL * 1024ULL));
    ASSERT_TRUE(source_shared_memory_manager.is_valid());

    std::vector<uint8_t> const payload_data = {10, 20, 30, 40, 50, 60, 70, 80};
    std::vector<NodeIdentifier> const target_peers = {hub_manager.node_identifier_bytes()};
    uint64_t const sequence_number = 50;

    auto const optional_offset = source_shared_memory_manager.write_payload(source_node_identifier, sequence_number, payload_data.data(), payload_data.size(), target_peers);
    ASSERT_TRUE(optional_offset.has_value());

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(sequence_number);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("shm/backpressure_topic");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_shared_memory_offset(optional_offset.value());
    data_frame->set_shared_memory_length(payload_data.size());

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    bool const frame_processed = hub_manager.process_incoming_frame(mock_websocket_instance_source, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size);
    EXPECT_TRUE(frame_processed);

    // Verify local delivery on hub node succeeded
    auto delivered_message = hub_manager.pop_message();
    ASSERT_TRUE(delivered_message.has_value());
    EXPECT_EQ(delivered_message->subject, "shm/backpressure_topic");
    EXPECT_EQ(delivered_message->source_node_identifier, source_node_identifier);
    EXPECT_EQ(delivered_message->payload_size, payload_data.size());

    // Because downstream remote peer was saturated, acknowledgment must NOT have been sent yet
    EXPECT_EQ(source_peer_session->pending_count(), 0u);

    // Hub must be holding 1 pending reliable relay
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Remote peer must NOT have received the chunk while saturated
    EXPECT_EQ(remote_peer_session->pending_count(), 2u);

    // Now simulate remote peer transmitting and draining 1 packet
    auto popped_dummy = remote_peer_session->pop_next_chunk();
    ASSERT_TRUE((popped_dummy != nullptr));
    EXPECT_EQ(remote_peer_session->pending_count(), 1u);

    // Trigger drain of pending reliable relays
    hub_manager.drain_pending_reliable_relays_now();

    // Verification: pending relay admitted to remote peer
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 0u);
    EXPECT_EQ(remote_peer_session->pending_count(), 2u);

    // Verification: acknowledgment frame is now delivered to the source peer
    EXPECT_EQ(source_peer_session->pending_count(), 1u);
    auto const acknowledgment_chunk = source_peer_session->peek_next_chunk();
    ASSERT_TRUE((acknowledgment_chunk != nullptr));
    EXPECT_EQ(acknowledgment_chunk->sequence_number(), 0u);
    EXPECT_EQ(acknowledgment_chunk->source_node_identifier(), hub_manager.node_identifier_bytes());
}

TEST(MeshRoutingSuite, DualDispatchRelayingAcrossHopsViaSharedMemoryAndWire)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test100.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21299\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1024\n";
        configuration_file << "unreliable_reassembly_timeout_milliseconds: 50\n";
        configuration_file << "reliable_reassembly_timeout_milliseconds: 30000\n";
        configuration_file << "unreliable_stagnation_timeout_milliseconds: 100\n";
        configuration_file << "drop_stagnant_unreliable_on_peer_backpressure: true\n";
        configuration_file << "enable_ingress_saturation_drop: true\n";
        configuration_file << "ingress_saturation_drop_threshold: 0.80\n";
        configuration_file << "flow_control_resume_threshold: 0.70\n";
        configuration_file << "dropped_message_cache_size: 10000\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const local_downstream_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};
    NodeIdentifier const remote_downstream_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};

    auto *mock_websocket_instance_source = reinterpret_cast<struct lws *>(0x10001);
    auto *mock_websocket_instance_local = reinterpret_cast<struct lws *>(0x10002);
    auto *mock_websocket_instance_remote = reinterpret_cast<struct lws *>(0x10003);

    PeerSession *source_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_source, "127.0.0.1:21301", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_remote_identifier(source_node_identifier);
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_is_local_shared_memory(true);

    PeerSession *local_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_local, "127.0.0.1:21302", true);
    ASSERT_TRUE((local_peer_session != nullptr));
    local_peer_session->set_remote_identifier(local_downstream_identifier);
    local_peer_session->set_handshake_completed(true);
    local_peer_session->set_is_local_shared_memory(true);

    PeerSession *remote_peer_session = hub_manager.register_mock_peer(mock_websocket_instance_remote, "127.0.0.1:21303", true);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_remote_identifier(remote_downstream_identifier);
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_is_local_shared_memory(false);

    // Create shared memory segment for the source node
    SharedMemoryManager source_shared_memory_manager(source_node_identifier, (64ULL * 1024ULL * 1024ULL));
    ASSERT_TRUE(source_shared_memory_manager.is_valid());

    std::vector<uint8_t> const payload_data = {0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x11, 0x22};
    std::vector<NodeIdentifier> const target_peers = {hub_manager.node_identifier_bytes()};
    uint64_t const source_sequence_number = 77;

    auto const optional_offset = source_shared_memory_manager.write_payload(source_node_identifier, source_sequence_number, payload_data.data(), payload_data.size(), target_peers);
    ASSERT_TRUE(optional_offset.has_value());

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(source_sequence_number);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("shm/dual_relay_topic");
    data_frame->set_timestamp_milliseconds(987654321);
    data_frame->set_shared_memory_offset(optional_offset.value());
    data_frame->set_shared_memory_length(payload_data.size());

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    bool const frame_processed = hub_manager.process_incoming_frame(mock_websocket_instance_source, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size);
    EXPECT_TRUE(frame_processed);

    // 1. Verify local delivery on intermediate hub node
    auto delivered_message = hub_manager.pop_message();
    ASSERT_TRUE(delivered_message.has_value());
    EXPECT_EQ(delivered_message->subject, "shm/dual_relay_topic");
    EXPECT_EQ(delivered_message->source_node_identifier, source_node_identifier);
    EXPECT_EQ(delivered_message->payload_size, payload_data.size());
    EXPECT_EQ(std::memcmp(delivered_message->data(), payload_data.data(), payload_data.size()), 0);

    // 2. Verify source peer received only ACK frame (split-horizon: no echo)
    EXPECT_EQ(source_peer_session->pending_count(), 1u);
    auto const acknowledgment_chunk = source_peer_session->peek_next_chunk();
    ASSERT_TRUE((acknowledgment_chunk != nullptr));
    EXPECT_EQ(acknowledgment_chunk->sequence_number(), 0u);
    EXPECT_EQ(acknowledgment_chunk->source_node_identifier(), hub_manager.node_identifier_bytes());

    // 3. Verify local downstream peer received relay chunk via SHARED MEMORY
    EXPECT_EQ(local_peer_session->pending_count(), 1u);
    auto const relayed_local_chunk = local_peer_session->peek_next_chunk();
    ASSERT_TRUE((relayed_local_chunk != nullptr));
    EXPECT_EQ(relayed_local_chunk->source_node_identifier(), source_node_identifier);
    EXPECT_EQ(relayed_local_chunk->target_filter(), MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);

    // Parse the inner relayed local frame to verify it carries SHM offset
    proto::MeshFrame relayed_local_mesh_frame;
    EXPECT_TRUE(relayed_local_mesh_frame.ParseFromArray(relayed_local_chunk->frame_payload_pointer(), static_cast<int>(relayed_local_chunk->frame_payload_length())));
    EXPECT_TRUE(relayed_local_mesh_frame.has_data());
    EXPECT_TRUE(relayed_local_mesh_frame.data().has_shared_memory_length());
    EXPECT_EQ(relayed_local_mesh_frame.data().shared_memory_length(), payload_data.size());
    EXPECT_EQ(relayed_local_mesh_frame.data().shared_memory_offset(), optional_offset.value());
    EXPECT_EQ(relayed_local_mesh_frame.source_universally_unique_identifier(), std::string(reinterpret_cast<char const *>(source_node_identifier.data()), source_node_identifier.size()));

    // 4. Verify remote downstream peer received relay chunk via WIRE SLICING
    EXPECT_EQ(remote_peer_session->pending_count(), 1u);
    auto const relayed_remote_chunk = remote_peer_session->peek_next_chunk();
    ASSERT_TRUE((relayed_remote_chunk != nullptr));
    EXPECT_EQ(relayed_remote_chunk->sequence_number(), source_sequence_number);
    EXPECT_EQ(relayed_remote_chunk->reliability_mode(), ReliabilityMode::RELIABLE);
    EXPECT_EQ(relayed_remote_chunk->subject(), "shm/dual_relay_topic");
    EXPECT_EQ(relayed_remote_chunk->source_node_identifier(), source_node_identifier);
    EXPECT_EQ(relayed_remote_chunk->target_filter(), MessageDescriptor::TargetFilter::REMOTE_ONLY);
}

/**
 * @brief Verify that shared memory relaying copies the payload into the intermediate node's own buffer
 *        and establishes an independent lease for downstream local peers.
 */
TEST(MeshRoutingSuite, SharedMemoryRelayCopiesIntoOwnSegmentAndMaintainsOwnLeases)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test101.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21310\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1024\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const local_downstream_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};

    auto *source_websocket_instance = reinterpret_cast<struct lws *>(0x2001);
    auto *local_websocket_instance = reinterpret_cast<struct lws *>(0x2002);

    PeerSession *source_peer_session = hub_manager.register_mock_peer(source_websocket_instance, "127.0.0.1:34592", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_is_local_shared_memory(true);
    source_peer_session->set_remote_identifier(source_node_identifier);

    PeerSession *local_peer_session = hub_manager.register_mock_peer(local_websocket_instance, "127.0.0.1:34593", true);
    ASSERT_TRUE((local_peer_session != nullptr));
    local_peer_session->set_handshake_completed(true);
    local_peer_session->set_is_local_shared_memory(true);
    local_peer_session->set_remote_identifier(local_downstream_identifier);

    SharedMemoryManager source_shared_memory_manager(source_node_identifier, (64ULL * 1024ULL * 1024ULL));
    std::vector<uint8_t> const payload_data = {0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x11, 0x22};
    uint64_t const source_sequence_number = 777;
    auto const optional_offset = source_shared_memory_manager.write_payload(source_node_identifier, source_sequence_number, payload_data.data(), payload_data.size(), {hub_manager.node_identifier_bytes()});
    ASSERT_TRUE(optional_offset.has_value());

    proto::MeshFrame mesh_frame;
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());

    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(source_sequence_number);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("shm/relay_buffer_copy_test");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_shared_memory_offset(optional_offset.value());
    data_frame->set_shared_memory_length(payload_data.size());

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    bool const frame_processed = hub_manager.process_incoming_frame(source_websocket_instance, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size);
    EXPECT_TRUE(frame_processed);

    // Verify local downstream peer received the relay frame
    EXPECT_EQ(local_peer_session->pending_count(), 1u);
    auto const relayed_chunk = local_peer_session->peek_next_chunk();
    ASSERT_TRUE((relayed_chunk != nullptr));

    proto::MeshFrame parsed_relay_frame;
    EXPECT_TRUE(parsed_relay_frame.ParseFromArray(relayed_chunk->frame_payload_pointer(), static_cast<int>(relayed_chunk->frame_payload_length())));
    EXPECT_TRUE(parsed_relay_frame.has_data());
    EXPECT_TRUE(parsed_relay_frame.data().has_shared_memory_offset());

    // Originator UUID is preserved
    EXPECT_EQ(parsed_relay_frame.source_universally_unique_identifier(), std::string(reinterpret_cast<char const *>(source_node_identifier.data()), source_node_identifier.size()));

    // Verify payload is readable from hub's own shared memory manager
    ASSERT_TRUE((hub_manager.shared_memory_manager() != nullptr));
    auto const hub_payload_reference = hub_manager.shared_memory_manager()->acquire_payload_reference(hub_manager.node_identifier_bytes(), source_sequence_number, parsed_relay_frame.data().shared_memory_offset(), payload_data.size());
    ASSERT_TRUE((hub_payload_reference != nullptr));
    EXPECT_EQ(std::memcmp(hub_payload_reference.get(), payload_data.data(), payload_data.size()), 0);
}

/**
 * @brief Verify that if reading from a peer's shared memory segment fails (e.g. IPC namespace mismatch),
 *        the peer session falls back to WebTransport.
 */
TEST(MeshRoutingSuite, SharedMemoryFallbackToWebTransportOnSegmentMappingFailure)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test102.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21311\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1024\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const unmapped_source_identifier = {0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C};
    auto *source_websocket_instance = reinterpret_cast<struct lws *>(0x2003);
    PeerSession *source_peer_session = hub_manager.register_mock_peer(source_websocket_instance, "127.0.0.1:34595", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_is_local_shared_memory(true);
    source_peer_session->set_remote_identifier(unmapped_source_identifier);

    // Construct SHM frame referencing a non-existent segment
    proto::MeshFrame mesh_frame;
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame.set_source_universally_unique_identifier(unmapped_source_identifier.data(), unmapped_source_identifier.size());

    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(999);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("shm/unmapped_test");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_shared_memory_offset(0);
    data_frame->set_shared_memory_length(100);

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    EXPECT_TRUE(hub_manager.process_incoming_frame(source_websocket_instance, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size));

    // Peer session must fall back to WebTransport (is_local_shared_memory == false)
    EXPECT_FALSE(source_peer_session->is_local_shared_memory());
}

/**
 * @brief Verify that when downstream peer queues are saturated, reliable wire chunks are
 *        buffered in pending_reliable_relays rather than being dropped.
 */
TEST(MeshRoutingSuite, ReliableWireRelayingBackpressureBufferingUnderPeerSaturation)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test103.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21312\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    auto *source_websocket_instance = reinterpret_cast<struct lws *>(0x2004);
    PeerSession *source_peer_session = hub_manager.register_mock_peer(source_websocket_instance, "127.0.0.1:34597", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_remote_identifier(source_node_identifier);

    NodeIdentifier const remote_downstream_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};
    auto *remote_websocket_instance = reinterpret_cast<struct lws *>(0x2005);
    PeerSession *remote_peer_session = hub_manager.register_mock_peer(remote_websocket_instance, "127.0.0.1:34598", true);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_remote_identifier(remote_downstream_identifier);

    // Fill downstream peer queue to capacity (2 packets)
    SlotDescriptor dummy_slot_one = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_one = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_one), nullptr, 16, 32, 2, 30, 1, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_one, false, 100, hub_manager.now());

    SlotDescriptor dummy_slot_two = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_two = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_two), nullptr, 16, 32, 2, 30, 2, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_two, false, 100, hub_manager.now());

    EXPECT_EQ(remote_peer_session->pending_count(), 2u);

    // Now inject a reliable wire frame from source
    proto::MeshFrame mesh_frame;
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());

    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(555);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("wire/saturation_test");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_payload("buffered_wire_payload");

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    EXPECT_TRUE(hub_manager.process_incoming_frame(source_websocket_instance, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size));

    // Verify it was NOT dropped; it is safely buffered in pending_reliable_relays
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);
}

TEST(MeshRoutingSuite, VarintCodecThirtyTwoBitOverLongOverflowValidation)
{
    // A 5-byte varint with MSB continuation set on all 5 bytes must return OVERFLOW_ERROR
    std::vector<uint8_t> const invalid_overlong_varint = {0xFF, 0xFF, 0xFF, 0xFF, 0x80};
    uint32_t decoded_value = 0;
    std::size_t bytes_consumed = 0;

    EXPECT_EQ(variable_length_integer_codec::decode_uint32(invalid_overlong_varint.data(), invalid_overlong_varint.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);

    // A 6-byte varint decoding to a small value (non-minimal encoding) must return OVERFLOW_ERROR
    std::vector<uint8_t> const non_minimal_six_byte_varint = {0x81, 0x80, 0x80, 0x80, 0x80, 0x00};
    EXPECT_EQ(variable_length_integer_codec::decode_uint32(non_minimal_six_byte_varint.data(), non_minimal_six_byte_varint.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);
}

TEST(MeshRoutingSuite, CentralRegistryEvictUnreferencedSequencesWithActiveLeaseCheck)
{
    CentralRegistry registry(64);
    uint64_t const sequence_number_with_lease = 101;
    uint64_t const sequence_number_without_lease = 102;
    uint64_t const sequence_number_held_by_queue = 103;

    auto chunk_for_leased_sequence = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 100, 0, 100, sequence_number_with_lease, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/topic", NodeIdentifier{});

    auto chunk_for_unleased_sequence = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 100, 0, 100, sequence_number_without_lease, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/topic", NodeIdentifier{});

    auto chunk_for_held_sequence = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 100, 0, 100, sequence_number_held_by_queue, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/topic", NodeIdentifier{});

    // Retain external reference in shared_ptr to simulate an active peer queue hold
    std::shared_ptr<MessageDescriptor> peer_queue_hold = chunk_for_held_sequence;

    registry.register_sequence(sequence_number_with_lease, chunk_for_leased_sequence);
    registry.register_sequence(sequence_number_without_lease, chunk_for_unleased_sequence);
    registry.register_sequence(sequence_number_held_by_queue, chunk_for_held_sequence);

    // Release local creation shared_ptr so only registry holds leased and unleased chunks
    chunk_for_leased_sequence.reset();
    chunk_for_unleased_sequence.reset();
    chunk_for_held_sequence.reset();

    EXPECT_TRUE(registry.is_full_message(sequence_number_with_lease));
    EXPECT_TRUE(registry.is_full_message(sequence_number_without_lease));
    EXPECT_TRUE(registry.is_full_message(sequence_number_held_by_queue));

    // Predicate reports sequence_number_with_lease has an active shared memory lease
    auto lease_checker = [sequence_number_with_lease](uint64_t sequence_number) noexcept -> bool
    {
        return (sequence_number == sequence_number_with_lease);
    };

    registry.evict_unreferenced_sequences(lease_checker);

    // sequence_number_without_lease had no lease and use_count was 1, so it must be evicted
    EXPECT_FALSE(registry.is_full_message(sequence_number_without_lease));

    // sequence_number_with_lease had an active lease, so it must be preserved
    EXPECT_TRUE(registry.is_full_message(sequence_number_with_lease));

    // sequence_number_held_by_queue had an external queue hold (use_count > 1), so it must be preserved
    EXPECT_TRUE(registry.is_full_message(sequence_number_held_by_queue));

    // Release external queue hold and evict again
    peer_queue_hold.reset();
    registry.evict_unreferenced_sequences(lease_checker);

    EXPECT_FALSE(registry.is_full_message(sequence_number_held_by_queue));
    EXPECT_TRUE(registry.is_full_message(sequence_number_with_lease));
}

TEST(MeshRoutingSuite, ZeroLengthWireFrameTerminatesSession)
{
    auto configuration = create_test_configuration("test106.yaml", 21106);
    TestCommunicationManager manager(configuration);

    struct lws *mock_websocket_instance = reinterpret_cast<struct lws *>(0x106000);
    manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21106", false);

    EXPECT_EQ(manager.peer_sessions().size(), 1u);

    // A wire byte of 0x00 decodes as frame length 0, which is an illegal zero-length message frame
    uint8_t zero_length_frame_byte = 0x00;
    manager.handle_incoming_payload(mock_websocket_instance, &zero_length_frame_byte, 1);

    // Session must be terminated and cleanly erased
    EXPECT_EQ(manager.peer_sessions().size(), 0u);
}

TEST(MeshRoutingSuite, RejectDataFrameBeforeHandshakeCleansUpPeerResources)
{
    auto configuration = create_test_configuration("test107.yaml", 21107);
    TestCommunicationManager manager(configuration);

    struct lws *mock_websocket_instance = reinterpret_cast<struct lws *>(0x107000);
    PeerSession *peer_session = manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21107", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(false);

    EXPECT_EQ(manager.peer_sessions().size(), 1u);

    // Send a data frame before handshake has completed
    proto::MeshFrame data_mesh_frame;
    data_mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    std::vector<uint8_t> const source_node_identifier(16, 0x77);
    data_mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());
    auto *data_frame = data_mesh_frame.mutable_data();
    data_frame->set_sequence_number(777);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("unhandshaked/test");
    data_frame->set_payload("test_payload");

    std::string const serialized_frame = data_mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    manager.handle_incoming_payload(mock_websocket_instance, wire_data.data(), total_wire_length);

    // The unhandshaked session must be terminated and cleaned up via handle_destroy
    EXPECT_EQ(manager.peer_sessions().size(), 0u);
}

TEST(MeshRoutingSuite, PeerSessionSequenceZeroNotTrackedInDroppedReliableSequences)
{
    // Capacity of 1
    PeerSession peer_session(nullptr, "127.0.0.1:21108", true, 1);
    auto const current_timestamp = std::chrono::steady_clock::now();

    // Data chunk sequence 50
    auto data_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 50, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/topic", test_node_identifier);

    // Control frame chunk (sequence number 0, RELIABLE)
    auto control_chunk_initial = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 0, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, false, "", test_node_identifier);

    auto control_chunk_subsequent = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 0, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, false, "", test_node_identifier);

    // Enqueue data chunk -> fills the queue (size = 1)
    EXPECT_TRUE(peer_session.enqueue_chunk(data_chunk, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 1u);

    // Enqueue control chunk -> queue is saturated! Control chunk is dropped.
    EXPECT_FALSE(peer_session.enqueue_chunk(control_chunk_initial, false, 100, current_timestamp));

    // Pop the data chunk -> queue is now empty
    auto popped_chunk = peer_session.pop_next_chunk();
    EXPECT_TRUE((popped_chunk != nullptr));
    EXPECT_EQ(peer_session.pending_count(), 0u);

    // Attempt to enqueue another control frame (sequence number 0).
    // Because sequence 0 must NOT be recorded in dropped reliable sequences history,
    // this subsequent control frame must be accepted into the queue!
    EXPECT_TRUE(peer_session.enqueue_chunk(control_chunk_subsequent, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 1u);
}

TEST(MeshRoutingSuite, ReassemblyArenaSaturationMarksSequenceInDropTable)
{
    auto configuration = create_test_configuration("test109.yaml", 21109, 1, 65536, 0); // 0 MB heap fallback
    TestCommunicationManager communication_manager(configuration);

    // Exhaust arena completely
    std::vector<SlotDescriptor> exhaust_slots;
    while (communication_manager.arena().available_slots() > 0)
        exhaust_slots.push_back(communication_manager.arena().acquire_slot(65536));

    auto const node_identifier = test_node_identifier;
    std::vector<uint8_t> const payload_data = {10, 20, 30};

    // Inject chunk of an UNRELIABLE message; assembly fails due to arena exhaustion
    bool const accepted = communication_manager.inject_test_chunk(node_identifier, 8888, 0, 1, payload_data, "saturation/test", ReliabilityMode::UNRELIABLE);

    EXPECT_FALSE(accepted);
    // Drop table must contain sequence 8888 to suppress future chunks
    EXPECT_TRUE(communication_manager.drop_table().contains(node_identifier, 8888));
}

TEST(MeshRoutingSuite, SendAcknowledgmentEnqueuesAckDescriptor)
{
    auto configuration = create_test_configuration("test110.yaml", 21110);
    TestCommunicationManager communication_manager(configuration);

    struct lws *mock_websocket_instance = reinterpret_cast<struct lws *>(0x110000);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21110", true);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    EXPECT_EQ(peer_session->pending_count(), 0u);

    // Invoke send_acknowledgment
    communication_manager.send_acknowledgment(mock_websocket_instance, 4242);

    // Verify ACK descriptor was enqueued to peer session outbound queue
    EXPECT_EQ(peer_session->pending_count(), 1u);
    auto popped_ack = peer_session->pop_next_chunk();
    ASSERT_TRUE((popped_ack != nullptr));
    EXPECT_EQ(popped_ack->reliability_mode(), ReliabilityMode::RELIABLE);
}

TEST(MeshRoutingSuite, SharedMemoryRollbackRestoresWriteOffsetWhenTargetPeersEmpty)
{
    NodeIdentifier const local_node_identifier = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00};
    SharedMemoryManager shared_memory_manager(local_node_identifier, (1024 * 1024));
    ASSERT_TRUE(shared_memory_manager.is_valid());

    std::vector<uint8_t> const test_payload = {1, 2, 3, 4, 5};
    std::vector<NodeIdentifier> const empty_target_peers = {};

    auto const write_offset = shared_memory_manager.write_payload(local_node_identifier, 1234, test_payload.data(), test_payload.size(), empty_target_peers);
    ASSERT_TRUE(write_offset.has_value());
    EXPECT_EQ(write_offset.value(), 0u);

    // Rollback payload
    shared_memory_manager.rollback_payload(local_node_identifier, 1234);

    // Next write must start at offset 0 again because previous write was rolled back
    auto const next_offset = shared_memory_manager.write_payload(local_node_identifier, 1235, test_payload.data(), test_payload.size(), empty_target_peers);
    ASSERT_TRUE(next_offset.has_value());
    EXPECT_EQ(next_offset.value(), 0u);
}

TEST(MeshRoutingSuite, DuplicateSharedMemoryFrameDispatchesAcknowledgment)
{
    auto configuration = create_test_configuration("test112.yaml", 21112);
    TestCommunicationManager communication_manager(configuration);

    struct lws *mock_websocket_instance = reinterpret_cast<struct lws *>(0x112000);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21112", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);
    peer_session->set_is_local_shared_memory(true);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    peer_session->set_remote_identifier(source_node_identifier);

    // Construct a shared memory data frame
    proto::MeshFrame mesh_frame;
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());
    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(5555);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_shared_memory_offset(0);
    data_frame->set_shared_memory_length(64);
    data_frame->set_subject("duplicate/test");

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    // First, insert this sequence into deduplication cache manually to simulate prior arrival via another path
    communication_manager.deduplication_cache().contains_or_insert(source_node_identifier, 5555, 0);

    EXPECT_EQ(peer_session->pending_count(), 0u);

    // Feed the duplicate shared memory frame to handle_incoming_payload
    communication_manager.handle_incoming_payload(mock_websocket_instance, wire_data.data(), total_wire_length);

    // Verify ACK was sent back to releasing peer despite deduplication drop
    EXPECT_EQ(peer_session->pending_count(), 1u);
    auto popped_ack = peer_session->pop_next_chunk();
    ASSERT_TRUE((popped_ack != nullptr));
    EXPECT_EQ(popped_ack->reliability_mode(), ReliabilityMode::RELIABLE);
}

TEST(MeshRoutingSuite, LocalBroadcastReliableBuffersUnderDownstreamPeerSaturation)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test113.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21113\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager communication_manager(configuration_file_path);

    struct lws *mock_websocket_instance = reinterpret_cast<struct lws *>(0x113000);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21113", true);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    std::size_t const maximum_packets = 2;
    auto const current_timestamp = std::chrono::steady_clock::now();
    // Fill peer session to 1 packet out of 2
    SlotDescriptor slot = communication_manager.arena().acquire_slot(64);
    auto descriptor = communication_manager.descriptor_pool()->acquire_descriptor(std::move(slot), nullptr, 16, 32, 2, 30, 9000, 0, 1, ReliabilityMode::UNRELIABLE, current_timestamp, true, "fill/test", test_node_identifier);
    peer_session->enqueue_chunk(descriptor, false, 0, current_timestamp);
    EXPECT_EQ(peer_session->pending_count(), 1u);

    // Broadcast two reliable messages concurrently before poll pass runs
    std::vector<uint8_t> const broadcast_payload = {1, 2, 3, 4};
    EXPECT_TRUE(communication_manager.broadcast("reliable/buffered1", broadcast_payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(communication_manager.broadcast("reliable/buffered2", broadcast_payload, ReliabilityMode::RELIABLE));

    // Execute poll pass: the second reliable message should be moved to pending_reliable_relays rather than dropped!
    communication_manager.process(0);

    // Verify pending_reliable_relays_count is 1
    EXPECT_EQ(communication_manager.pending_reliable_relays_count(), 1u);

    // Now drain peer queue to free space
    while (peer_session->pop_next_chunk() != nullptr)
    {
    }
    EXPECT_EQ(peer_session->pending_count(), 0u);

    // Execute poll pass again: pending relay should drain into peer queue!
    communication_manager.process(0);

    EXPECT_EQ(communication_manager.pending_reliable_relays_count(), 0u);
    EXPECT_GT(peer_session->pending_count(), 0u);
}

TEST(MeshRoutingSuite, CalculateTotalChunksParityWithSlice)
{
    MemoryArena arena((64ULL * 1024ULL * 1024ULL), 65536, (128ULL * 1024ULL * 1024ULL));
    NodeIdentifier const test_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    auto const timestamp = std::chrono::steady_clock::now();

    std::vector<std::string> const test_subjects = {"short", "medium/topic/name", "a_very_long_topic_name_that_consumes_many_metadata_bytes_in_frame_zero_of_unreliable_datagrams"};

    std::vector<std::size_t> const payload_sizes = {10, 500, 1000, 1100, 1200, 2500, 5000};

    for (std::string const &subject : test_subjects)
    {
        for (std::size_t const payload_size : payload_sizes)
        {
            std::vector<uint8_t> const payload(payload_size, 0xAB);

            // Test UNRELIABLE mode
            uint32_t const expected_unreliable_chunks = message_slicer::calculate_total_chunks(arena, subject, payload_size, ReliabilityMode::UNRELIABLE);

            auto const unreliable_descriptors = message_slicer::slice(arena, test_node_identifier, subject, payload.data(), payload.size(), ReliabilityMode::UNRELIABLE, 1001, timestamp);

            EXPECT_EQ(expected_unreliable_chunks, static_cast<uint32_t>(unreliable_descriptors.size()));

            // Test RELIABLE mode
            uint32_t const expected_reliable_chunks = message_slicer::calculate_total_chunks(arena, subject, payload_size, ReliabilityMode::RELIABLE);

            auto const reliable_descriptors = message_slicer::slice(arena, test_node_identifier, subject, payload.data(), payload.size(), ReliabilityMode::RELIABLE, 1002, timestamp);

            EXPECT_EQ(expected_reliable_chunks, static_cast<uint32_t>(reliable_descriptors.size()));
        }
    }
}

TEST(MeshRoutingSuite, BroadcastRollbackClearsSequenceSubjectRing)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test115.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21115\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 1\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1024\n";
        configuration_file << "unreliable_reassembly_timeout_milliseconds: 50\n";
        configuration_file << "reliable_reassembly_timeout_milliseconds: 30000\n";
        configuration_file << "unreliable_stagnation_timeout_milliseconds: 100\n";
        configuration_file << "drop_stagnant_unreliable_on_peer_backpressure: true\n";
        configuration_file << "enable_ingress_saturation_drop: true\n";
        configuration_file << "ingress_saturation_drop_threshold: 0.80\n";
        configuration_file << "flow_control_resume_threshold: 0.70\n";
        configuration_file << "dropped_message_cache_size: 10000\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager communication_manager(configuration_file_path);

    struct lws *mock_websocket_instance = reinterpret_cast<struct lws *>(0x115000);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21115", true);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    // Pre-fill outbound queue to capacity 1
    SlotDescriptor slot = communication_manager.arena().acquire_slot(64);
    auto dummy_descriptor = communication_manager.descriptor_pool()->acquire_descriptor(std::move(slot), nullptr, 16, 32, 2, 30, 9999, 0, 1, ReliabilityMode::UNRELIABLE, std::chrono::steady_clock::now(), true, "fill", test_node_identifier);
    EXPECT_TRUE(communication_manager.outbound_queue().push(dummy_descriptor));

    // Broadcast must fail due to queue capacity exhaustion
    std::vector<uint8_t> const payload = {1, 2, 3};
    bool const broadcast_result = communication_manager.broadcast("test/topic", payload, ReliabilityMode::UNRELIABLE);
    EXPECT_FALSE(broadcast_result);

    // Sequence ring must NOT retain the aborted sequence number
    auto const sequence_subject = communication_manager.lookup_sequence_subject(1);
    EXPECT_FALSE(sequence_subject.has_value());
}

TEST(MeshRoutingSuite, IngressSaturationDropDoesNotDropReliableModeFrames)
{
    auto configuration = create_test_configuration("test116.yaml", 21116, 1, 65536, 0);
    TestCommunicationManager communication_manager(configuration);

    // Exhaust arena slots to force saturation
    std::vector<SlotDescriptor> exhaust_slots;
    while (communication_manager.arena().available_slots() > 0)
        exhaust_slots.push_back(communication_manager.arena().acquire_slot(65536));

    NodeIdentifier const node_identifier = test_node_identifier;
    std::vector<uint8_t> const payload_data = {10, 20, 30};

    // Inject chunk of a RELIABLE message while arena is exhausted
    bool const accepted = communication_manager.inject_test_chunk(node_identifier, 7777, 0, 1, payload_data, "reliable/saturation", ReliabilityMode::RELIABLE);

    EXPECT_TRUE(accepted);
    // Reliable sequence MUST NOT be inserted into drop table, and its assembly is deferred until arena capacity recovers!
    EXPECT_FALSE(communication_manager.drop_table().contains(node_identifier, 7777));
    EXPECT_TRUE(communication_manager.reassembly_manager().has_pending_assemblies());

    exhaust_slots.clear();
    auto const assembled_message = communication_manager.pop_message();
    ASSERT_TRUE(assembled_message.has_value());
    EXPECT_EQ(assembled_message->subject, "reliable/saturation");
}

TEST(MeshRoutingSuite, SharedMemoryAddPeerLeaseAndPostHandshakeSync)
{
    NodeIdentifier const local_node_identifier = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99};
    NodeIdentifier const peer_one_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const peer_two_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};
    NodeIdentifier const peer_three_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};

    SharedMemoryManager shared_memory_manager(local_node_identifier, (1024 * 1024));
    ASSERT_TRUE(shared_memory_manager.is_valid());

    uint64_t const sequence_number = 12345;
    std::vector<uint8_t> const payload_data = {1, 2, 3, 4, 5};
    std::vector<NodeIdentifier> const target_peers = {peer_one_identifier};

    auto const write_result = shared_memory_manager.write_payload(local_node_identifier, sequence_number, payload_data.data(), payload_data.size(), target_peers);
    ASSERT_TRUE(write_result.has_value());
    EXPECT_TRUE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Dynamic join: add peer_two to active lease
    EXPECT_TRUE(shared_memory_manager.add_peer_lease(local_node_identifier, sequence_number, peer_two_identifier));

    // Acknowledge peer_one; lease must remain active for peer_two!
    shared_memory_manager.acknowledge_payload(local_node_identifier, sequence_number, peer_one_identifier);
    EXPECT_TRUE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Acknowledge peer_two; lease is now fully acknowledged and reclaimed
    shared_memory_manager.acknowledge_payload(local_node_identifier, sequence_number, peer_two_identifier);
    EXPECT_FALSE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Attempting to add peer_three to reclaimed lease must fail
    EXPECT_FALSE(shared_memory_manager.add_peer_lease(local_node_identifier, sequence_number, peer_three_identifier));
}

TEST(MeshRoutingSuite, SharedMemoryAddPeerLeaseDynamicJoinOnEmptyInitialTargetPeers)
{
    NodeIdentifier const local_node_identifier = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99};
    NodeIdentifier const peer_one_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const peer_two_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};

    SharedMemoryManager shared_memory_manager(local_node_identifier, (1024 * 1024));
    ASSERT_TRUE(shared_memory_manager.is_valid());

    uint64_t const sequence_number = 99887;
    std::vector<uint8_t> const payload_data = {10, 20, 30, 40, 50};
    std::vector<NodeIdentifier> const empty_target_peers{};

    auto const write_result = shared_memory_manager.write_payload(local_node_identifier, sequence_number, payload_data.data(), payload_data.size(), empty_target_peers);
    ASSERT_TRUE(write_result.has_value());
    EXPECT_FALSE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Dynamic join: registering peer_one creates the lease for the last written sequence
    EXPECT_TRUE(shared_memory_manager.add_peer_lease(local_node_identifier, sequence_number, peer_one_identifier));
    EXPECT_TRUE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Registering peer_two adds another consumer to the active lease
    EXPECT_TRUE(shared_memory_manager.add_peer_lease(local_node_identifier, sequence_number, peer_two_identifier));
    EXPECT_TRUE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Acknowledge peer_one; lease must stay active for peer_two
    shared_memory_manager.acknowledge_payload(local_node_identifier, sequence_number, peer_one_identifier);
    EXPECT_TRUE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Acknowledge peer_two; lease is now fully acknowledged and reclaimed
    shared_memory_manager.acknowledge_payload(local_node_identifier, sequence_number, peer_two_identifier);
    EXPECT_FALSE(shared_memory_manager.has_active_lease(local_node_identifier, sequence_number));

    // Subsequent add_peer_lease must fail after reclamation
    EXPECT_FALSE(shared_memory_manager.add_peer_lease(local_node_identifier, sequence_number, peer_one_identifier));
}

TEST(MeshRoutingSuite, PopMessagePreservesStreamsWithActiveDownstreamRelaysInPausedList)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test118.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21118\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    auto *source_websocket_instance = reinterpret_cast<struct lws *>(0x118001);
    PeerSession *source_peer_session = hub_manager.register_mock_peer(source_websocket_instance, "127.0.0.1:34591", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_remote_identifier(source_node_identifier);

    NodeIdentifier const remote_downstream_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};
    auto *remote_websocket_instance = reinterpret_cast<struct lws *>(0x118002);
    PeerSession *remote_peer_session = hub_manager.register_mock_peer(remote_websocket_instance, "127.0.0.1:34592", true);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_remote_identifier(remote_downstream_identifier);

    // Saturate downstream peer queue to 2 packets
    SlotDescriptor dummy_slot_one = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_one = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_one), nullptr, 16, 32, 2, 30, 1, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_one, false, 100, hub_manager.now());

    SlotDescriptor dummy_slot_two = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_two = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_two), nullptr, 16, 32, 2, 30, 2, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_two, false, 100, hub_manager.now());
    EXPECT_EQ(remote_peer_session->pending_count(), 2u);

    // Inject reliable wire frame from source_websocket_instance; buffers into pending relays because downstream is saturated
    proto::MeshFrame mesh_frame;
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());

    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(777);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("relay/saturation_test");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_payload("buffered_payload");

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    EXPECT_TRUE(hub_manager.process_incoming_frame(source_websocket_instance, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size));

    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Register both source_websocket_instance (blocked by downstream relay) and an unblocked stream in arena paused list
    auto *unblocked_stream = reinterpret_cast<struct lws *>(0x118003);
    PeerSession *unblocked_peer_session = hub_manager.register_mock_peer(unblocked_stream, "127.0.0.1:34593", true);
    ASSERT_TRUE((unblocked_peer_session != nullptr));
    unblocked_peer_session->set_handshake_completed(true);

    hub_manager.add_stream_arena_paused(source_websocket_instance);
    hub_manager.add_stream_arena_paused(unblocked_stream);

    EXPECT_TRUE(hub_manager.is_stream_arena_paused(source_websocket_instance));
    EXPECT_TRUE(hub_manager.is_stream_arena_paused(unblocked_stream));

    // Call pop_message(); unblocked stream must be resumed, but source_websocket_instance must be preserved!
    auto message = hub_manager.pop_message();
    EXPECT_TRUE(message.has_value());

    EXPECT_TRUE(hub_manager.is_stream_arena_paused(source_websocket_instance));
    EXPECT_FALSE(hub_manager.is_stream_arena_paused(unblocked_stream));
}

TEST(MeshRoutingSuite, CentralRegistryCollisionResistanceAcrossCapacityCycles)
{
    std::size_t constexpr initial_capacity = 8;
    CentralRegistry registry(initial_capacity);

    // Register sequence 2 and sequence 10 (which have identical modulo 8)
    uint64_t constexpr sequence_number_alpha = 2;
    uint64_t constexpr sequence_number_beta = 10;

    auto chunk_alpha = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, sequence_number_alpha, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/alpha", test_node_identifier);

    auto chunk_beta = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, sequence_number_beta, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/beta", test_node_identifier);

    registry.register_sequence(sequence_number_alpha, chunk_alpha);
    registry.register_sequence(sequence_number_beta, chunk_beta);

    // Both sequences must be active and distinct
    EXPECT_TRUE(registry.is_full_message(sequence_number_alpha));
    EXPECT_TRUE(registry.is_full_message(sequence_number_beta));

    auto const chunks_alpha = registry.get_sequence_chunks(sequence_number_alpha);
    ASSERT_EQ(chunks_alpha.size(), 1u);
    EXPECT_EQ(chunks_alpha[0]->sequence_number(), sequence_number_alpha);

    auto const chunks_beta = registry.get_sequence_chunks(sequence_number_beta);
    ASSERT_EQ(chunks_beta.size(), 1u);
    EXPECT_EQ(chunks_beta[0]->sequence_number(), sequence_number_beta);

    auto const active_sequences = registry.active_sequence_numbers();
    EXPECT_EQ(active_sequences.size(), 2u);

    // Evicting sequence alpha should leave sequence beta intact
    registry.evict_sequence(sequence_number_alpha);
    EXPECT_FALSE(registry.is_full_message(sequence_number_alpha));
    EXPECT_TRUE(registry.is_full_message(sequence_number_beta));
}

TEST(MeshRoutingSuite, DrainPendingReliableRelaysGuardsDestroyedPeerSession)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test120.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21120\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    auto *source_websocket_instance = reinterpret_cast<struct lws *>(0x120001);
    PeerSession *source_peer_session = hub_manager.register_mock_peer(source_websocket_instance, "127.0.0.1:34595", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_remote_identifier(source_node_identifier);

    NodeIdentifier const remote_downstream_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};
    auto *remote_websocket_instance = reinterpret_cast<struct lws *>(0x120002);
    PeerSession *remote_peer_session = hub_manager.register_mock_peer(remote_websocket_instance, "127.0.0.1:34596", true);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_remote_identifier(remote_downstream_identifier);

    // Saturate downstream peer queue to 2 packets
    SlotDescriptor dummy_slot_one = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_one = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_one), nullptr, 16, 32, 2, 30, 1, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_one, false, 100, hub_manager.now());

    SlotDescriptor dummy_slot_two = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_two = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_two), nullptr, 16, 32, 2, 30, 2, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_two, false, 100, hub_manager.now());
    EXPECT_EQ(remote_peer_session->pending_count(), 2u);

    // Inject reliable frame from source_websocket_instance; buffers into pending relays because downstream is saturated
    proto::MeshFrame mesh_frame;
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());

    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(999);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("relay/dangling_guard_test");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_payload("buffered_payload");

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    EXPECT_TRUE(hub_manager.process_incoming_frame(source_websocket_instance, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size));

    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Disconnect the source peer session before draining
    hub_manager.disconnect_peer(source_websocket_instance);

    // Pop packet on downstream peer and drain relays; must safely handle destroyed source session without crashing
    remote_peer_session->pop_next_chunk();
    hub_manager.drain_pending_reliable_relays_now();

    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 0u);
}

TEST(MeshRoutingSuite, HandleDestroyCleansPendingRelayTargetPeers)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test121.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21121\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    auto *source_websocket_instance = reinterpret_cast<struct lws *>(0x121001);
    PeerSession *source_peer_session = hub_manager.register_mock_peer(source_websocket_instance, "127.0.0.1:34597", false);
    ASSERT_TRUE((source_peer_session != nullptr));
    source_peer_session->set_handshake_completed(true);
    source_peer_session->set_remote_identifier(source_node_identifier);

    NodeIdentifier const remote_downstream_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};
    auto *remote_websocket_instance = reinterpret_cast<struct lws *>(0x121002);
    PeerSession *remote_peer_session = hub_manager.register_mock_peer(remote_websocket_instance, "127.0.0.1:34598", true);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_remote_identifier(remote_downstream_identifier);

    // Saturate downstream peer queue to 2 packets
    SlotDescriptor dummy_slot_one = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_one = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_one), nullptr, 16, 32, 2, 30, 1, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_one, false, 100, hub_manager.now());

    SlotDescriptor dummy_slot_two = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_two = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_two), nullptr, 16, 32, 2, 30, 2, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", source_node_identifier);
    remote_peer_session->enqueue_chunk(dummy_descriptor_two, false, 100, hub_manager.now());
    EXPECT_EQ(remote_peer_session->pending_count(), 2u);

    // Inject reliable frame from source_websocket_instance; buffers into pending relays because downstream is saturated
    proto::MeshFrame mesh_frame;
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());

    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(1001);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("relay/target_disconnect_test");
    data_frame->set_timestamp_milliseconds(123456789);
    data_frame->set_payload("buffered_payload");

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    EXPECT_TRUE(hub_manager.process_incoming_frame(source_websocket_instance, source_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size));

    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Disconnect downstream peer; handle_destroy must purge the peer from pending relays and drain immediately
    hub_manager.disconnect_peer(remote_websocket_instance);

    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 0u);
}

TEST(MeshRoutingSuite, PeerSessionPartialTransmissionPreservesMessageDescriptorImmutability)
{
    auto *mock_websocket_instance = reinterpret_cast<struct lws *>(0x122001);
    PeerSession peer_session(mock_websocket_instance, "127.0.0.1:34599", true, 64);

    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), 0u);

    MemoryArena arena((64ULL * 1024ULL * 1024ULL), 65536, (128ULL * 1024ULL * 1024ULL), (32ULL * 1024ULL * 1024ULL));
    SlotDescriptor test_slot = arena.acquire_slot(128);
    NodeIdentifier const source_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    auto test_descriptor = std::make_shared<MessageDescriptor>(std::move(test_slot), nullptr, 16, 64, 2, 60, 1, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/immutable", source_node_identifier);

    uint8_t const *original_wire_pointer = test_descriptor->wire_pointer();
    std::size_t const original_wire_length = test_descriptor->wire_length();

    // Simulate partial write of 25 bytes
    peer_session.advance_active_chunk_bytes_sent(25);
    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), 25u);

    // Verify MessageDescriptor was not mutated
    EXPECT_EQ(test_descriptor->wire_pointer(), original_wire_pointer);
    EXPECT_EQ(test_descriptor->wire_length(), original_wire_length);

    // Advance by another 15 bytes
    peer_session.advance_active_chunk_bytes_sent(15);
    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), 40u);
    EXPECT_EQ(test_descriptor->wire_pointer(), original_wire_pointer);
    EXPECT_EQ(test_descriptor->wire_length(), original_wire_length);

    // Enqueue chunk and pop to verify automatic reset of active_chunk_bytes_sent
    peer_session.enqueue_chunk(test_descriptor, false, 100);
    EXPECT_EQ(peer_session.pending_count(), 1u);

    auto popped_chunk = peer_session.pop_next_chunk();
    ASSERT_TRUE((popped_chunk != nullptr));
    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), 0u);
}

TEST(MeshRoutingSuite, PendingReliableRelayDifferentiatesSequenceNumbersAcrossNodes)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test123.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21123\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    // Register downstream remote peer with saturation limit 2
    NodeIdentifier const downstream_node_identifier = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00};
    auto *downstream_websocket_instance = reinterpret_cast<struct lws *>(0x123001);
    PeerSession *downstream_peer_session = hub_manager.register_mock_peer(downstream_websocket_instance, "127.0.0.1:34601", true);
    ASSERT_TRUE((downstream_peer_session != nullptr));
    downstream_peer_session->set_handshake_completed(true);
    downstream_peer_session->set_remote_identifier(downstream_node_identifier);

    // Partially fill downstream peer queue with 1 packet
    SlotDescriptor dummy_slot_one = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_one = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_one), nullptr, 16, 32, 2, 30, 999, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", downstream_node_identifier);
    downstream_peer_session->enqueue_chunk(dummy_descriptor_one, false, 100, hub_manager.now());
    EXPECT_EQ(downstream_peer_session->pending_count(), 1u);

    // Local node broadcasts sequence number 1 into outbound queue (succeeds because 1 + 1 <= 2)
    std::vector<uint8_t> const local_payload = {0xde, 0xad, 0xbe, 0xef};
    EXPECT_TRUE(hub_manager.broadcast("subject/local", local_payload.data(), local_payload.size(), ReliabilityMode::RELIABLE));

    // Now saturate downstream peer queue to 2 packets so subsequent deliveries cannot be enqueued
    SlotDescriptor dummy_slot_two = hub_manager.arena().acquire_slot(64);
    auto dummy_descriptor_two = hub_manager.descriptor_pool()->acquire_descriptor(std::move(dummy_slot_two), nullptr, 16, 32, 2, 30, 998, 0, 1, ReliabilityMode::RELIABLE, hub_manager.now(), true, "test", downstream_node_identifier);
    downstream_peer_session->enqueue_chunk(dummy_descriptor_two, false, 100, hub_manager.now());
    EXPECT_EQ(downstream_peer_session->pending_count(), 2u);

    // Peer A sends an incoming frame with sequence number 1; buffers into pending relays because downstream is saturated
    NodeIdentifier const peer_a_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    auto *peer_a_websocket_instance = reinterpret_cast<struct lws *>(0x123002);
    PeerSession *peer_a_session = hub_manager.register_mock_peer(peer_a_websocket_instance, "127.0.0.1:34602", false);
    ASSERT_TRUE((peer_a_session != nullptr));
    peer_a_session->set_handshake_completed(true);
    peer_a_session->set_remote_identifier(peer_a_identifier);

    proto::MeshFrame mesh_frame_a;
    mesh_frame_a.set_mode(proto::ReliabilityMode::RELIABLE);
    mesh_frame_a.set_source_universally_unique_identifier(peer_a_identifier.data(), peer_a_identifier.size());
    auto *data_frame_a = mesh_frame_a.mutable_data();
    data_frame_a->set_sequence_number(1);
    data_frame_a->set_chunk_index(0);
    data_frame_a->set_total_chunks(1);
    data_frame_a->set_subject("subject/a");
    data_frame_a->set_payload("payload_from_peer_a");

    std::string const serialized_a = mesh_frame_a.SerializeAsString();
    std::vector<uint8_t> wire_data_a((10 + serialized_a.size()));
    std::size_t const varint_size_a = variable_length_integer_codec::encode_uint32(wire_data_a.data(), static_cast<uint32_t>(serialized_a.size()));
    std::memcpy((wire_data_a.data() + varint_size_a), serialized_a.data(), serialized_a.size());
    std::size_t const total_wire_length_a = (varint_size_a + serialized_a.size());

    EXPECT_TRUE(hub_manager.process_incoming_frame(peer_a_websocket_instance, peer_a_session, reinterpret_cast<uint8_t const *>(serialized_a.data()), serialized_a.size(), wire_data_a.data(), total_wire_length_a, varint_size_a));

    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Execute reactor pass to route from local outbound queue to downstream peer
    hub_manager.process(0);

    // Crucial check: because peer A and local node have different source UUIDs, their sequence number 1
    // MUST NOT collide into the same relay. There must now be 2 separate pending relays!
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 2u);
}

TEST(MeshRoutingSuite, IncomingAckDrainsPendingReliableRelays)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test124.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21124\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const local_shm_peer_identifier = {0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f};
    auto *shm_websocket_instance = reinterpret_cast<struct lws *>(0x124001);
    PeerSession *shm_peer_session = hub_manager.register_mock_peer(shm_websocket_instance, "127.0.0.1:34603", false);
    ASSERT_TRUE((shm_peer_session != nullptr));
    shm_peer_session->set_handshake_completed(true);
    shm_peer_session->set_is_local_shared_memory(true);
    shm_peer_session->set_remote_identifier(local_shm_peer_identifier);

    // Write a payload directly to shared memory manager to create an active lease
    std::vector<uint8_t> const test_payload = {10, 20, 30, 40, 50};
    std::vector<NodeIdentifier> const target_peers = {local_shm_peer_identifier};
    auto write_offset = hub_manager.shared_memory_manager()->write_payload(hub_manager.node_identifier_bytes(), 7777, test_payload.data(), test_payload.size(), target_peers);
    ASSERT_TRUE(write_offset.has_value());
    EXPECT_TRUE(hub_manager.shared_memory_manager()->has_active_lease(hub_manager.node_identifier_bytes(), 7777));

    // Construct an AcknowledgmentFrame acknowledging sequence 7777 from local_shm_peer
    proto::MeshFrame ack_mesh_frame;
    ack_mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    ack_mesh_frame.set_source_universally_unique_identifier(local_shm_peer_identifier.data(), local_shm_peer_identifier.size());
    auto *ack_frame = ack_mesh_frame.mutable_acknowledgment();
    ack_frame->set_sequence_number(7777);

    std::string const serialized_ack = ack_mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data_ack((10 + serialized_ack.size()));
    std::size_t const varint_size_ack = variable_length_integer_codec::encode_uint32(wire_data_ack.data(), static_cast<uint32_t>(serialized_ack.size()));
    std::memcpy((wire_data_ack.data() + varint_size_ack), serialized_ack.data(), serialized_ack.size());
    std::size_t const total_wire_length_ack = (varint_size_ack + serialized_ack.size());

    // Process incoming ACK frame
    EXPECT_TRUE(hub_manager.process_incoming_frame(shm_websocket_instance, shm_peer_session, reinterpret_cast<uint8_t const *>(serialized_ack.data()), serialized_ack.size(), wire_data_ack.data(), total_wire_length_ack, varint_size_ack));

    // Verify lease was acknowledged and reclaimed
    EXPECT_FALSE(hub_manager.shared_memory_manager()->has_active_lease(hub_manager.node_identifier_bytes(), 7777));
}

TEST(MeshRoutingSuite, PeerSessionDroppedReliableSequencesDifferentiatesSourceNodes)
{
    PeerSession peer_session(nullptr, "127.0.0.1:9125", true, 2);
    auto const current_timestamp = std::chrono::steady_clock::now();

    NodeIdentifier const source_node_alpha = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const source_node_beta = {0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa, 0xab, 0xac, 0xad, 0xae, 0xaf, 0xb0};

    // Construct chunk 0 and chunk 1 for sequence 10 originating from Node Alpha
    auto chunk_alpha_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 0, 2, ReliabilityMode::RELIABLE, current_timestamp, false, "test/alpha", source_node_alpha);

    auto chunk_alpha_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 1, 2, ReliabilityMode::RELIABLE, current_timestamp, true, "test/alpha", source_node_alpha);

    // Enqueue chunk 0 and chunk 1 to fill the queue to capacity (maximum_pending_frames = 2)
    EXPECT_TRUE(peer_session.enqueue_chunk(chunk_alpha_zero, false, 100, current_timestamp));
    EXPECT_TRUE(peer_session.enqueue_chunk(chunk_alpha_one, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 2u);

    // Enqueueing another chunk for sequence 10 from Node Alpha triggers queue saturation drop
    auto chunk_alpha_overflow = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 2, 3, ReliabilityMode::RELIABLE, current_timestamp, true, "test/alpha", source_node_alpha);

    EXPECT_FALSE(peer_session.enqueue_chunk(chunk_alpha_overflow, false, 100, current_timestamp));

    // Sequence 10 from Node Alpha was dropped, purging its chunks from the queue
    EXPECT_EQ(peer_session.pending_count(), 0u);

    // Attempting to enqueue any chunk for sequence 10 from Node Alpha must now be rejected
    EXPECT_FALSE(peer_session.enqueue_chunk(chunk_alpha_zero, false, 100, current_timestamp));

    // Construct chunk 0 for sequence 10 originating from Node Beta (same sequence number, different node)
    auto chunk_beta_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/beta", source_node_beta);

    // Crucial check: sequence 10 from Node Beta MUST NOT be dropped due to Node Alpha's dropped sequence
    EXPECT_TRUE(peer_session.enqueue_chunk(chunk_beta_zero, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 1u);
    EXPECT_EQ(peer_session.peek_next_chunk()->source_node_identifier(), source_node_beta);
    EXPECT_EQ(peer_session.peek_next_chunk()->sequence_number(), 10u);
}

TEST(MeshRoutingSuite, DrainPendingReliableRelaysRollsBackSharedMemoryOnDescriptorFailure)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test126.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21126\n";
        configuration_file << "arena_size_bytes: 65536\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: 0\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 2\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const local_shared_memory_peer_identifier = {0x60, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f};
    auto *shared_memory_websocket_instance = reinterpret_cast<struct lws *>(0x126001);
    PeerSession *shared_memory_peer_session = hub_manager.register_mock_peer(shared_memory_websocket_instance, "127.0.0.1:34604", false);
    ASSERT_TRUE((shared_memory_peer_session != nullptr));
    shared_memory_peer_session->set_handshake_completed(true);
    shared_memory_peer_session->set_is_local_shared_memory(true);
    shared_memory_peer_session->set_remote_identifier(local_shared_memory_peer_identifier);

    // Exhaust the arena completely so acquire_slot will fail during create_shared_memory_descriptor
    auto exhausted_slot = hub_manager.arena().acquire_slot(100);
    ASSERT_TRUE(exhausted_slot.is_valid());

    // Add a pending reliable relay with deferred shared memory write
    std::vector<uint8_t> const test_payload = {1, 2, 3, 4, 5, 6, 7, 8};
    uint64_t const test_sequence_number = 8888;
    hub_manager.add_test_pending_reliable_relay_deferred_shared_memory(test_sequence_number, test_payload, local_shared_memory_peer_identifier);

    // Trigger drain pass
    hub_manager.drain_pending_reliable_relays_now();

    // Verify lease was rolled back because descriptor allocation failed
    EXPECT_FALSE(hub_manager.shared_memory_manager()->has_active_lease(hub_manager.node_identifier_bytes(), test_sequence_number));
}

TEST(MeshRoutingSuite, HandleDestroyCleansStreamAndPurgesContinuationChunks)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test127.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21127\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x127001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34605", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x127002);
    peer_session->attach_active_stream(dummy_stream_pointer, 99u, test_node_identifier);

    auto const current_timestamp = std::chrono::steady_clock::now();

    // Enqueue continuation chunk 1 for sequence 99, and chunk 0 for unrelated sequence 100
    auto sequence_ninety_nine_chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 99, 1, 2, ReliabilityMode::RELIABLE, current_timestamp, true, "test/ninety_nine", test_node_identifier);

    auto sequence_one_hundred_chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 100, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/one_hundred", test_node_identifier);

    EXPECT_TRUE(peer_session->enqueue_chunk(sequence_ninety_nine_chunk_one, false, 100, current_timestamp));
    EXPECT_TRUE(peer_session->enqueue_chunk(sequence_one_hundred_chunk_zero, false, 100, current_timestamp));
    EXPECT_EQ(peer_session->pending_count(), 2u);

    // Call handle_destroy on the child stream
    hub_manager.handle_destroy(dummy_stream_pointer);

    // Active stream must be nullified
    EXPECT_EQ(peer_session->active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(peer_session->active_stream_sequence_number(), 0u);

    // Remaining continuation chunk for sequence 99 must be purged, while sequence 100 remains
    EXPECT_EQ(peer_session->pending_count(), 1u);
    EXPECT_EQ(peer_session->peek_next_chunk()->sequence_number(), 100u);

    // Late chunk for sequence 99 must be rejected
    EXPECT_FALSE(peer_session->enqueue_chunk(sequence_ninety_nine_chunk_one, false, 100, current_timestamp));
}

TEST(MeshRoutingSuite, IncomingSharedMemoryFrameDefersRelayWhenArenaCannotSliceForRemotePeers)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test128.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21128\n";
        configuration_file << "arena_size_bytes: 65536\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: 0\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const local_shared_memory_peer_identifier = {0x70, 0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f};
    auto *shared_memory_websocket_instance = reinterpret_cast<struct lws *>(0x128001);
    PeerSession *shared_memory_peer_session = hub_manager.register_mock_peer(shared_memory_websocket_instance, "127.0.0.1:34606", false);
    ASSERT_TRUE((shared_memory_peer_session != nullptr));
    shared_memory_peer_session->set_handshake_completed(true);
    shared_memory_peer_session->set_is_local_shared_memory(true);
    shared_memory_peer_session->set_remote_identifier(local_shared_memory_peer_identifier);

    NodeIdentifier const remote_peer_identifier = {0x80, 0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89, 0x8a, 0x8b, 0x8c, 0x8d, 0x8e, 0x8f};
    auto *remote_websocket_instance = reinterpret_cast<struct lws *>(0x128002);
    PeerSession *remote_peer_session = hub_manager.register_mock_peer(remote_websocket_instance, "127.0.0.1:34607", false);
    ASSERT_TRUE((remote_peer_session != nullptr));
    remote_peer_session->set_handshake_completed(true);
    remote_peer_session->set_is_local_shared_memory(false);
    remote_peer_session->set_remote_identifier(remote_peer_identifier);

    // Write a test payload to shared memory manager on behalf of local_shared_memory_peer
    SharedMemoryManager peer_shared_memory_manager(local_shared_memory_peer_identifier, 65536);
    ASSERT_TRUE(peer_shared_memory_manager.is_valid());

    std::vector<uint8_t> const test_payload = {0xaa, 0xbb, 0xcc, 0xdd};
    uint64_t const test_sequence_number = 5555;
    std::vector<NodeIdentifier> const target_peers = {hub_manager.node_identifier_bytes()};
    auto const write_offset = peer_shared_memory_manager.write_payload(local_shared_memory_peer_identifier, test_sequence_number, test_payload.data(), test_payload.size(), target_peers);
    ASSERT_TRUE(write_offset.has_value());

    // Exhaust arena slots completely so message_slicer::slice cannot allocate chunks
    auto exhausted_slot = hub_manager.arena().acquire_slot(100);
    ASSERT_TRUE(exhausted_slot.is_valid());

    // Construct incoming shared memory data frame
    proto::MeshFrame incoming_mesh_frame;
    incoming_mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    incoming_mesh_frame.set_source_universally_unique_identifier(local_shared_memory_peer_identifier.data(), local_shared_memory_peer_identifier.size());
    auto *data_frame = incoming_mesh_frame.mutable_data();
    data_frame->set_sequence_number(test_sequence_number);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("test/deferred_slice");
    data_frame->set_timestamp_milliseconds(1000);
    data_frame->set_shared_memory_offset(write_offset.value());
    data_frame->set_shared_memory_length(test_payload.size());

    std::string const serialized_frame = incoming_mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    // Process incoming shared memory frame while arena is exhausted
    EXPECT_TRUE(hub_manager.process_incoming_frame(shared_memory_websocket_instance, shared_memory_peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size));

    // Relay must be deferred rather than prematurely dropped
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);
    EXPECT_EQ(remote_peer_session->pending_count(), 0u);

    // Free the exhausted slot so arena has space for slicing
    exhausted_slot.reset();

    // Trigger drain pass
    hub_manager.drain_pending_reliable_relays_now();

    // Verify remote peer now received the sliced wire chunk and relay completed
    EXPECT_EQ(remote_peer_session->pending_count(), 1u);
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 0u);
}

TEST(MeshRoutingSuite, ExecutePollPassResumesArenaPausedStreamsWhenSaturationRecovers)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test129.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21129\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "flow_control_resume_threshold: 0.5\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x129001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34608", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x129002);
    peer_session->attach_active_stream(dummy_stream_pointer, 1u, NodeIdentifier{});
    hub_manager.add_stream_arena_paused(dummy_stream_pointer);
    EXPECT_TRUE(hub_manager.is_stream_arena_paused(dummy_stream_pointer));

    // Execute poll pass without calling pop_message
    hub_manager.process(0);

    // Stream must be resumed and erased from paused list
    EXPECT_FALSE(hub_manager.is_stream_arena_paused(dummy_stream_pointer));
}

TEST(MeshRoutingSuite, ExecutePollPassPendingReliableRelayPreservesChunkSourceUuid)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test130.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21130\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x130001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34609", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto const current_timestamp = std::chrono::steady_clock::now();

    // Scribe dummy chunk to peer so its queue reaches maximum capacity (1)
    auto dummy_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 111, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/dummy", test_node_identifier);
    EXPECT_TRUE(peer_session->enqueue_chunk(dummy_chunk, false, 100, current_timestamp));
    EXPECT_EQ(peer_session->pending_count(), 1u);

    // Create an outbound reliable chunk originating from a distinct remote node identifier
    NodeIdentifier const external_origin_identifier = {0x91, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9e, 0x9f, 0xa0};
    uint64_t const external_sequence_number = 777;

    auto external_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, external_sequence_number, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/external", external_origin_identifier);

    // Push external chunk to outbound queue
    EXPECT_TRUE(hub_manager.push_outbound_chunk_for_testing(external_chunk));

    // Execute poll pass: peer queue is saturated, so chunk routes to m_pending_reliable_relays
    hub_manager.process(0);

    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Look up relay source identifier and verify it matches the chunk's originating node
    auto const recorded_source_identifier = hub_manager.lookup_pending_reliable_relay_source_identifier(external_sequence_number);
    ASSERT_TRUE(recorded_source_identifier.has_value());
    EXPECT_EQ(recorded_source_identifier.value(), external_origin_identifier);
    EXPECT_NE(recorded_source_identifier.value(), hub_manager.node_identifier_bytes());
}

TEST(MeshRoutingSuite, ExecutePollPassMultiChunkAsymmetricPeerBackpressureAvoidsDuplication)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test131.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21131\n";
        configuration_file << "arena_size_bytes: " << (64ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (128ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    auto *peer_a_websocket_instance = reinterpret_cast<struct lws *>(0x131001);
    PeerSession *peer_a_session = hub_manager.register_mock_peer(peer_a_websocket_instance, "127.0.0.1:34611", false);
    ASSERT_TRUE((peer_a_session != nullptr));
    peer_a_session->set_handshake_completed(true);

    auto *peer_b_websocket_instance = reinterpret_cast<struct lws *>(0x131002);
    PeerSession *peer_b_session = hub_manager.register_mock_peer(peer_b_websocket_instance, "127.0.0.1:34612", false);
    ASSERT_TRUE((peer_b_session != nullptr));
    peer_b_session->set_handshake_completed(true);

    auto const current_timestamp = std::chrono::steady_clock::now();

    // Scribe dummy chunk to peer B so peer B's queue starts fully saturated (1/1)
    auto dummy_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 111, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/dummy", test_node_identifier);
    EXPECT_TRUE(peer_b_session->enqueue_chunk(dummy_chunk, false, 100, current_timestamp));
    EXPECT_EQ(peer_b_session->pending_count(), 1u);
    EXPECT_EQ(peer_a_session->pending_count(), 0u);

    // Sequence 999: create Chunk 0 and Chunk 1
    uint64_t const test_sequence_number = 999;
    NodeIdentifier const test_origin_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};

    auto chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, test_sequence_number, 0, 2, ReliabilityMode::RELIABLE, current_timestamp, false, "test/sequence999", test_origin_identifier);

    auto chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, test_sequence_number, 1, 2, ReliabilityMode::RELIABLE, current_timestamp, true, "test/sequence999", test_origin_identifier);

    // Push Chunk 0 to outbound queue and execute poll pass
    EXPECT_TRUE(hub_manager.push_outbound_chunk_for_testing(chunk_zero));
    hub_manager.process(0);

    // Peer A had space, so it received Chunk 0 (queue now 1/1)
    // Peer B was full (1/1), so Chunk 0 went to pending relays for Peer B
    EXPECT_EQ(peer_a_session->pending_count(), 1u);
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Now Peer B finishes sending dummy chunk (queue becomes 0/1)
    peer_b_session->pop_next_chunk();
    EXPECT_EQ(peer_b_session->pending_count(), 0u);

    // Push Chunk 1 to outbound queue and execute poll pass:
    // 1. drain_pending_reliable_relays() runs first, delivering deferred Chunk 0 to Peer B (now 1/1 with Chunk 0)
    // 2. Both Peer A (1/1 with Chunk 0) and Peer B (1/1 with Chunk 0) are full when Chunk 1 drains, so Chunk 1 is deferred in a single relay for both peers
    EXPECT_TRUE(hub_manager.push_outbound_chunk_for_testing(chunk_one));
    hub_manager.process(0);

    EXPECT_EQ(peer_b_session->pending_count(), 1u);
    EXPECT_EQ(peer_b_session->peek_next_chunk()->chunk_index(), 0u);
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 1u);

    // Drain Chunk 0 from both Peer A and Peer B, then drain pending relays
    peer_a_session->pop_next_chunk();
    EXPECT_EQ(peer_a_session->pending_count(), 0u);

    peer_b_session->pop_next_chunk();
    EXPECT_EQ(peer_b_session->pending_count(), 0u);

    hub_manager.drain_pending_reliable_relays_now();

    // Verify pending relay resolved
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 0u);

    // Both Peer A and Peer B should now have received Chunk 1 in strict FIFO order without duplication
    EXPECT_EQ(peer_a_session->pending_count(), 1u);
    EXPECT_EQ(peer_a_session->peek_next_chunk()->chunk_index(), 1u);

    EXPECT_EQ(peer_b_session->pending_count(), 1u);
    EXPECT_EQ(peer_b_session->peek_next_chunk()->chunk_index(), 1u);
}

TEST(MeshRoutingSuite, DrainPendingReliableRelaysResumesChildStreamIngress)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test132.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21132\n";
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

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x132001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34613", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x132002);
    peer_session->attach_active_stream(dummy_stream_pointer, 1u, NodeIdentifier{});

    // Add a pending relay sourced from child stream dummy_stream_pointer with 0 pending peers
    std::vector<uint8_t> const test_payload = {0x01, 0x02, 0x03};
    hub_manager.add_test_pending_reliable_relay_deferred_shared_memory(132, test_payload, hub_manager.node_identifier_bytes(), dummy_stream_pointer, false);

    // Draining the relay must look up the child stream to its parent session without crash
    hub_manager.drain_pending_reliable_relays_now();
    EXPECT_EQ(hub_manager.pending_reliable_relays_count(), 0u);
}

TEST(MeshRoutingSuite, HandleDestroyPurgesChildStreamReferencesFromPausedAndPendingLists)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test133.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21133\n";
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

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x133001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34614", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x133002);
    peer_session->attach_active_stream(dummy_stream_pointer, 1u, NodeIdentifier{});

    // Mark stream as arena paused
    hub_manager.add_stream_arena_paused(dummy_stream_pointer);
    EXPECT_TRUE(hub_manager.is_stream_arena_paused(dummy_stream_pointer));

    // Destroy the parent peer session: child stream must be recognized and purged
    hub_manager.handle_destroy(peer_websocket_instance);
    EXPECT_FALSE(hub_manager.is_stream_arena_paused(dummy_stream_pointer));
}

TEST(MeshRoutingSuite, SendAcknowledgmentOnStreamWebSocketInstanceDoesNotSegfault)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test134.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21134\n";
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

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x134001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34615", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x134002);
    peer_session->attach_active_stream(dummy_stream_pointer, 1u, NodeIdentifier{});

    // Send acknowledgment passing the child stream pointer
    EXPECT_NO_THROW(hub_manager.send_acknowledgment(dummy_stream_pointer, 8888));

    // Parent session must receive the queued acknowledgment descriptor
    EXPECT_EQ(peer_session->pending_count(), 1u);
}

TEST(MeshRoutingSuite, HandleWritableAndIncomingPayloadOnStreamWebSocketInstanceDoesNotSegfault)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test135.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21135\n";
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

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x135001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34616", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x135002);
    peer_session->attach_active_stream(dummy_stream_pointer, 1u, NodeIdentifier{});

    // Calling handle_writable with synthetic stream pointer must safely resolve to parent session without crashing
    EXPECT_NO_THROW(hub_manager.handle_writable(dummy_stream_pointer));

    // Calling handle_incoming_payload with synthetic stream pointer must not crash
    uint8_t dummy_payload[4] = {0x00, 0x00, 0x00, 0x00};
    EXPECT_NO_THROW(hub_manager.handle_incoming_payload(dummy_stream_pointer, dummy_payload, sizeof(dummy_payload)));
}

TEST(MeshRoutingSuite, HandleDestroyWithSyntheticStreamsInStreamInboundBuffersDoesNotSegfault)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test136.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21136\n";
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

    auto *peer_websocket_instance = reinterpret_cast<struct lws *>(0x136001);
    PeerSession *peer_session = hub_manager.register_mock_peer(peer_websocket_instance, "127.0.0.1:34617", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    auto *child_stream_pointer = reinterpret_cast<struct lws *>(0x136002);
    peer_session->attach_active_stream(child_stream_pointer, 1u, NodeIdentifier{});

    // Inject partial data to establish an entry in stream inbound buffers
    uint8_t const partial_data[2] = {0x08, 0x01};
    hub_manager.handle_incoming_payload(child_stream_pointer, partial_data, sizeof(partial_data));

    // Destroy session must safely clear inbound buffers without segfaulting on synthetic stream pointer
    EXPECT_NO_THROW(hub_manager.handle_destroy(peer_websocket_instance));
}

/**
 * @brief Verify that SharedMemoryManager::cleanup_orphaned_segments executes safely without throwing.
 */
TEST(SharedMemoryManagerSuite, CleanupOrphanedSegmentsNoexceptSafety)
{
    EXPECT_NO_THROW(SharedMemoryManager::cleanup_orphaned_segments());
}

/**
 * @brief Verify that SharedMemoryManager rejects empty node identifiers.
 */
TEST(SharedMemoryManagerSuite, RejectsEmptyNodeIdentifier)
{
    NodeIdentifier const empty_identifier{};
    SharedMemoryManager const empty_manager(empty_identifier, 4096, 5000);
    EXPECT_FALSE(empty_manager.is_valid());
    EXPECT_TRUE(empty_manager.shared_memory_name().empty());
    EXPECT_EQ(empty_manager.capacity(), 4096U);
}

/**
 * @brief Verify that SharedMemoryManager acquire_payload_reference rejects empty source identifiers.
 */
TEST(SharedMemoryManagerSuite, AcquirePayloadReferenceRejectsEmptySourceIdentifier)
{
    NodeIdentifier const valid_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};
    SharedMemoryManager valid_manager(valid_identifier, 4096, 5000);
    EXPECT_TRUE(valid_manager.is_valid());

    NodeIdentifier const empty_identifier{};
    EXPECT_EQ(valid_manager.acquire_payload_reference(empty_identifier, 1, 0, 32), nullptr);
}

/**
 * @brief Verify that SharedMemoryManager destructor cleanly unlinks its POSIX segment.
 */
TEST(SharedMemoryManagerSuite, DestructorUnlinksSegmentCleanly)
{
    NodeIdentifier const unique_identifier = {0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A};
    std::string segment_filesystem_path;
    {
        SharedMemoryManager local_manager(unique_identifier, 4096, 5000);
        EXPECT_TRUE(local_manager.is_valid());
        segment_filesystem_path = ("/dev/shm" + local_manager.shared_memory_name());
        std::error_code error_code;
        EXPECT_TRUE(std::filesystem::exists(segment_filesystem_path, error_code));
    }

    std::error_code error_code;
    EXPECT_FALSE(std::filesystem::exists(segment_filesystem_path, error_code));
}

/**
 * @brief Verify that cleanup_orphaned_segments ignores invalid non-matching file names.
 */
TEST(SharedMemoryManagerSuite, CleanupOrphanedSegmentsIgnoresNonMatchingNames)
{
    std::filesystem::path const invalid_segment_path = "/dev/shm/sss_invalid_too_short.shm";
    std::ofstream output_file(invalid_segment_path);
    if (output_file.is_open())
    {
        output_file << "test";
        output_file.close();

        SharedMemoryManager::cleanup_orphaned_segments();

        std::error_code error_code;
        EXPECT_TRUE(std::filesystem::exists(invalid_segment_path, error_code));
        std::filesystem::remove(invalid_segment_path, error_code);
    }
}

/**
 * @brief Verify that SharedMemoryManager rejects capacity less than the block header size.
 */
TEST(SharedMemoryManagerSuite, RejectsCapacityLessThanBlockHeaderSize)
{
    NodeIdentifier const local_node_identifier = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99};

    // Capacity 32 is strictly less than sizeof(SharedMemoryBlockHeader) (64 bytes)
    SharedMemoryManager undersized_manager(local_node_identifier, 32, 5000);
    EXPECT_FALSE(undersized_manager.is_valid());

    std::vector<uint8_t> const test_payload = {1, 2, 3};
    auto const write_result = undersized_manager.write_payload(local_node_identifier, 1, test_payload.data(), test_payload.size(), {});
    EXPECT_FALSE(write_result.has_value());
}

/**
 * @brief Verify that SharedMemoryManager rejects empty peer identifiers in lease management.
 */
TEST(SharedMemoryManagerSuite, RejectsEmptyPeerIdentifierInLeaseOperations)
{
    NodeIdentifier const local_node_identifier = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99};
    NodeIdentifier const empty_peer_identifier{};
    NodeIdentifier const valid_peer_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};

    SharedMemoryManager manager(local_node_identifier, 65536, 5000);
    ASSERT_TRUE(manager.is_valid());

    uint64_t const sequence_number = 12345;
    std::vector<uint8_t> const test_payload = {1, 2, 3, 4, 5};

    // Writing payload with duplicate and empty peers must sanitize target peers properly
    std::vector<NodeIdentifier> const target_peers = {empty_peer_identifier, valid_peer_identifier, valid_peer_identifier};
    auto const write_result = manager.write_payload(local_node_identifier, sequence_number, test_payload.data(), test_payload.size(), target_peers);
    ASSERT_TRUE(write_result.has_value());
    EXPECT_TRUE(manager.has_active_lease(local_node_identifier, sequence_number));

    // add_peer_lease with empty identifier must be rejected
    EXPECT_FALSE(manager.add_peer_lease(local_node_identifier, sequence_number, empty_peer_identifier));

    // acknowledge_payload with empty identifier must be a no-op and not reclaim the lease
    manager.acknowledge_payload(local_node_identifier, sequence_number, empty_peer_identifier);
    EXPECT_TRUE(manager.has_active_lease(local_node_identifier, sequence_number));

    // release_peer_leases with empty identifier must be a no-op
    manager.release_peer_leases(empty_peer_identifier);
    EXPECT_TRUE(manager.has_active_lease(local_node_identifier, sequence_number));

    // Acknowledging the valid peer must reclaim the lease
    manager.acknowledge_payload(local_node_identifier, sequence_number, valid_peer_identifier);
    EXPECT_FALSE(manager.has_active_lease(local_node_identifier, sequence_number));
}

/**
 * @brief Verify that SharedMemoryManager rollback_payload zeroes out the header magic signature in shared memory.
 */
TEST(SharedMemoryManagerSuite, RollbackPayloadInvalidatesBlockHeaderMagicSignature)
{
    NodeIdentifier const local_node_identifier = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00};
    SharedMemoryManager manager(local_node_identifier, 65536, 5000);
    ASSERT_TRUE(manager.is_valid());

    uint64_t const sequence_number = 42;
    std::vector<uint8_t> const test_payload = {'t', 'e', 's', 't'};

    auto const write_offset = manager.write_payload(local_node_identifier, sequence_number, test_payload.data(), test_payload.size(), {});
    ASSERT_TRUE(write_offset.has_value());
    EXPECT_EQ(write_offset.value(), 0U);

    // Roll back the payload
    manager.rollback_payload(local_node_identifier, sequence_number);

    // acquire_payload_reference for this rolled-back sequence must now fail (return nullptr)
    auto const acquired_payload = manager.acquire_payload_reference(local_node_identifier, sequence_number, write_offset.value(), test_payload.size());
    EXPECT_EQ(acquired_payload, nullptr);
}
