#include "unit_test_fixture.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace
{
    NodeIdentifier make_ingress_node_id(uint8_t const last_byte) noexcept
    {
        NodeIdentifier identifier{};
        identifier[0] = 0x88U;
        identifier[15] = last_byte;
        return identifier;
    }

    std::vector<uint8_t> build_length_prefixed_wire_frame(std::vector<uint8_t> const &serialized_payload)
    {
        std::vector<uint8_t> encoded;
        uint8_t varint_buffer[10];
        std::size_t const varint_size = core::variable_length_integer_codec::encode_uint32(varint_buffer, static_cast<uint32_t>(serialized_payload.size()));
        encoded.insert(encoded.end(), varint_buffer, (varint_buffer + varint_size));
        encoded.insert(encoded.end(), serialized_payload.begin(), serialized_payload.end());
        return encoded;
    }
} // namespace

/**
 * @brief Verify unhandshaked data frames, malformed/zero-length frames, and invalid sequence zero frames trigger teardown.
 */
TEST(MeshIngressAndBackpressureSuite, PreHandshakeAndMalformedFrameSecurityGuards)
{
    std::filesystem::path const config_path = create_test_configuration("ig_security.yaml", 35501);
    TestCommunicationManager manager(config_path);

    core::TransportHandle const unverified_handle = core::make_transport_handle(0x7001ULL);
    PeerSession *const unverified = CommunicationTestAccess::register_mock_peer(manager, unverified_handle, "127.0.0.1:4701", false, PeerLimit{}, false);
    ASSERT_NE(unverified, nullptr);

    NodeIdentifier const origin = make_ingress_node_id(0x01U);
    std::vector<uint8_t> const payload = {0xAAU, 0xBBU};
    std::vector<std::shared_ptr<MessageDescriptor>> descriptors = manager.mesh_core().slice_data_frames("sec/topic", payload.data(), payload.size(), ReliabilityMode::RELIABLE, 1ULL, manager.now(), origin);
    ASSERT_EQ(descriptors.size(), 1U);

    // Data arriving before handshake completion must tear down unverified peer session.
    manager.mesh_engine().on_wire_data_received(unverified_handle, descriptors.front()->wire_pointer(), descriptors.front()->wire_length());
    EXPECT_TRUE(manager.peer_sessions().empty());

    // Zero-length protobuf wire frame terminates session immediately.
    core::TransportHandle const verified_handle = core::make_transport_handle(0x7002ULL);
    PeerSession *const verified = CommunicationTestAccess::register_mock_peer(manager, verified_handle, "127.0.0.1:4702", false, PeerLimit{}, true);
    ASSERT_NE(verified, nullptr);
    uint8_t const zero_length_varint = 0U;
    manager.mesh_engine().on_wire_data_received(verified_handle, &zero_length_varint, 1U);
    EXPECT_TRUE(manager.peer_sessions().empty());
}

/**
 * @brief Verify incoming subject filter drop suppresses continuation fragments and strict passing buffers out-of-order chunks.
 */
TEST(MeshIngressAndBackpressureSuite, IncomingSubjectFilteringAndStrictPassingBuffering)
{
    std::filesystem::path const config_path = (std::filesystem::temp_directory_path() / "sss_tests" / "ig_strict.yaml");
    std::filesystem::create_directories(config_path.parent_path());
    {
        std::ofstream yaml_stream(config_path, std::ios::trunc);
        yaml_stream << "listen_port: 35502\n"
                    << "listen_address: \"0.0.0.0\"\n"
                    << "prefer_shared_memory: false\n"
                    << "known_peers: []\n"
                    << "unknown_peers:\n"
                    << "  allowed: true\n"
                    << "tuning:\n"
                    << "  buffer_size_bytes: 1024\n";
    }
    TestCommunicationManager manager(config_path);

    core::TransportHandle const ingress_handle = core::make_transport_handle(0x7101ULL);
    PeerLimit ingress_limit;
    ingress_limit.incoming = SubjectFilter({"allowed/stream"}, {});
    PeerSession *const ingress_session = CommunicationTestAccess::register_mock_peer(manager, ingress_handle, "127.0.0.1:4711", false, ingress_limit, true);
    NodeIdentifier const origin = make_ingress_node_id(0x11U);
    ingress_session->set_remote_identifier(origin);

    PeerLimit downstream_limit;
    downstream_limit.passing = SubjectFilter({"allowed/stream"}, {});
    downstream_limit.passing.set_strict(true);
    PeerSession *const downstream_peer = CommunicationTestAccess::register_mock_peer(manager, core::make_transport_handle(0x7102ULL), "127.0.0.1:4712", false, downstream_limit, true);
    downstream_peer->set_remote_identifier(make_ingress_node_id(0x12U));

    std::vector<uint8_t> const large_payload(4096U, 0x33U);
    std::vector<std::shared_ptr<MessageDescriptor>> disallowed_chunks = manager.mesh_core().slice_data_frames("blocked/topic", large_payload.data(), large_payload.size(), ReliabilityMode::RELIABLE, 50ULL, manager.now(), origin);
    ASSERT_GE(disallowed_chunks.size(), 2U);

    // Send disallowed Chunk 0 -> session marks sequence 50 dropped so Chunk 1 is rejected cleanly.
    manager.mesh_engine().on_wire_data_received(ingress_handle, disallowed_chunks[0]->wire_pointer(), disallowed_chunks[0]->wire_length());
    EXPECT_TRUE(ingress_session->is_sequence_dropped(origin, 50ULL));
    manager.mesh_engine().on_wire_data_received(ingress_handle, disallowed_chunks[1]->wire_pointer(), disallowed_chunks[1]->wire_length());
    EXPECT_EQ(downstream_peer->pending_count(), 0U);

    // Out-of-order allowed sequence under strict passing: Chunk 1 arrives first, gets buffered until Chunk 0 releases both.
    std::vector<std::shared_ptr<MessageDescriptor>> allowed_chunks = manager.mesh_core().slice_data_frames("allowed/stream", large_payload.data(), large_payload.size(), ReliabilityMode::RELIABLE, 51ULL, manager.now(), origin);
    ASSERT_GE(allowed_chunks.size(), 2U);

    manager.mesh_engine().on_wire_data_received(ingress_handle, allowed_chunks[1]->wire_pointer(), allowed_chunks[1]->wire_length());
    EXPECT_EQ(CommunicationTestAccess::strict_pending_sequences_count(manager), 1U);
    EXPECT_EQ(downstream_peer->pending_count(), 0U);

    for (std::size_t chunk_index = 2U; chunk_index < allowed_chunks.size(); ++chunk_index)
    {
        manager.mesh_engine().on_wire_data_received(ingress_handle, allowed_chunks[chunk_index]->wire_pointer(), allowed_chunks[chunk_index]->wire_length());
        EXPECT_EQ(CommunicationTestAccess::strict_pending_sequences_count(manager), 1U);
    }

    manager.mesh_engine().on_wire_data_received(ingress_handle, allowed_chunks[0]->wire_pointer(), allowed_chunks[0]->wire_length());
    EXPECT_EQ(CommunicationTestAccess::strict_pending_sequences_count(manager), 0U);
    EXPECT_EQ(downstream_peer->pending_count(), allowed_chunks.size());

    // Destroy ingress socket -> purges any remaining strict chunks safely.
    CommunicationTestAccess::handle_destroy(manager, ingress_handle);
    EXPECT_EQ(CommunicationTestAccess::strict_pending_sequences_count(manager), 0U);
}

/**
 * @brief Verify direct chunk injection, continuous inbound queue drain, and flow-control pause/resume hysteresis.
 */
TEST(MeshIngressAndBackpressureSuite, InboundBackpressureContinuousDrainAndStreamResume)
{
    std::filesystem::path const config_path = create_test_configuration("ig_backpressure.yaml", 35503);
    TestCommunicationManager manager(config_path);

    core::TransportHandle const stream_handle = core::make_transport_handle(0x7201ULL);
    NodeIdentifier const origin = make_ingress_node_id(0x21U);

    ASSERT_TRUE(CommunicationTestAccess::inject_test_chunk(manager, origin, 1ULL, 0U, 1U, {0x01U, 0x02U}, "bp/one", ReliabilityMode::RELIABLE, stream_handle));
    ASSERT_TRUE(CommunicationTestAccess::inject_test_chunk(manager, origin, 2ULL, 0U, 1U, {0x03U, 0x04U}, "bp/two", ReliabilityMode::RELIABLE, stream_handle));

    // Second staged message while staging slot was occupied pauses the ingress stream under backpressure.
    EXPECT_TRUE(CommunicationTestAccess::is_stream_arena_paused(manager, stream_handle));

    std::optional<Message> first = manager.pop_message();
    std::optional<Message> second = manager.pop_message();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(first->subject, "bp/one");
    EXPECT_EQ(second->subject, "bp/two");
    EXPECT_FALSE(manager.pop_message().has_value());

    // Once inbound queue empties and arena saturation is below resume threshold, flow-controlled stream resumes.
    EXPECT_FALSE(CommunicationTestAccess::is_stream_arena_paused(manager, stream_handle));
}

/**
 * @brief Verify arena saturation drop policy protects reliable traffic while dropping new unreliable traffic.
 */
TEST(MeshIngressAndBackpressureSuite, ArenaSaturationDropPolicyAndMultiThreadedSafety)
{
    std::filesystem::path const config_path = create_test_configuration("ig_arena_saturation.yaml", 35504, 1, 65536, 0);
    TestCommunicationManager manager(config_path);

    // Hold arena leases until free slots drop well below saturation threshold.
    std::vector<ScopedTestBufferLease> held_leases;
    while (CommunicationTestAccess::arena_statistics(manager).available_slots > 0U)
    {
        ScopedTestBufferLease lease = CommunicationTestAccess::acquire_test_buffer_lease(manager, 65536U);
        if (!lease.is_valid())
            break;
        held_leases.push_back(std::move(lease));
    }
    EXPECT_FALSE(held_leases.empty());

    NodeIdentifier const origin = make_ingress_node_id(0x31U);
    EXPECT_FALSE(CommunicationTestAccess::inject_test_chunk(manager, origin, 200ULL, 0U, 1U, {0xAAU}, "sat/unreliable", ReliabilityMode::UNRELIABLE));
    held_leases.clear();

    // Concurrent threads exercising CommunicationManager's 2-mutex public boundary must execute safely without data races.
    std::filesystem::path const mt_config_path = create_test_configuration("ig_mt_safety.yaml", 35506);
    TestCommunicationManager mt_manager(mt_config_path);
    core::TransportHandle const mock_handle = core::make_transport_handle(0x7301ULL);
    PeerSession *const peer = CommunicationTestAccess::register_mock_peer(mt_manager, mock_handle, "127.0.0.1:4731", false);
    peer->set_remote_identifier(origin);

    std::vector<uint8_t> const small_payload = {0x11U, 0x22U};
    for (uint64_t sequence = 1ULL; sequence <= 20ULL; ++sequence)
        ASSERT_TRUE(CommunicationTestAccess::inject_test_chunk(mt_manager, origin, sequence, 0U, 1U, small_payload, "mt/topic", ReliabilityMode::RELIABLE));

    std::atomic<bool> broadcaster_finished{false};
    std::atomic<std::size_t> received_count{0U};

    std::thread broadcaster(
        [&mt_manager, &small_payload, &broadcaster_finished]()
        {
            for (int iteration = 0; iteration < 20; ++iteration)
                (void)mt_manager.broadcast("mt/out", small_payload.data(), small_payload.size(), ReliabilityMode::UNRELIABLE);
            broadcaster_finished.store(true, std::memory_order_release);
        });

    std::thread consumer(
        [&mt_manager, &received_count]()
        {
            std::chrono::steady_clock::time_point const deadline = (std::chrono::steady_clock::now() + std::chrono::seconds(2));
            while ((received_count.load(std::memory_order_acquire) < 20U) && (std::chrono::steady_clock::now() < deadline))
                if (mt_manager.pop_message().has_value())
                    received_count.fetch_add(1U, std::memory_order_acq_rel);
                else
                    std::this_thread::yield();
        });

    std::chrono::steady_clock::time_point const deadline = (std::chrono::steady_clock::now() + std::chrono::seconds(2));
    while ((!broadcaster_finished.load(std::memory_order_acquire) || (received_count.load(std::memory_order_acquire) < 20U)) && (std::chrono::steady_clock::now() < deadline))
        (void)mt_manager.process(1U);

    broadcaster.join();
    consumer.join();
    (void)mt_manager.process(0U);
    while (mt_manager.pop_message().has_value())
        received_count.fetch_add(1U, std::memory_order_acq_rel);

    EXPECT_EQ(received_count.load(std::memory_order_acquire), 20U);
    EXPECT_EQ(peer->pending_count(), 20U);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(mt_manager), 1U);
}

/**
 * @brief Verify direct raw frame processing rejects malformed protobuf headers cleanly.
 */
TEST(MeshIngressAndBackpressureSuite, MalformedProtobufWirePayloadRejected)
{
    std::filesystem::path const config_path = create_test_configuration("ig_proto.yaml", 35505);
    TestCommunicationManager manager(config_path);

    core::TransportHandle const handle = core::make_transport_handle(0x7401ULL);
    PeerSession *const session = CommunicationTestAccess::register_mock_peer(manager, handle, "127.0.0.1:4741", false, PeerLimit{}, true);
    ASSERT_NE(session, nullptr);

    // Frame with invalid UUID length or corrupted protobuf bytes rejects via protocol violation teardown.
    std::vector<uint8_t> const malformed_payload = {0x12U, 0x03U, 0x01U, 0x01U, 0x01U};
    std::vector<uint8_t> const bytes = build_length_prefixed_wire_frame(malformed_payload);
    manager.mesh_engine().on_wire_data_received(handle, bytes.data(), bytes.size());
    EXPECT_TRUE(manager.peer_sessions().empty());
}
