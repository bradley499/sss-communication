#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace
{
    NodeIdentifier make_routing_node_id(uint8_t const last_byte) noexcept
    {
        NodeIdentifier identifier{};
        identifier[0] = 0x55U;
        identifier[15] = last_byte;
        return identifier;
    }
} // namespace

/**
 * @brief Verify direct per-peer broadcast validation, no-peers guard, pre-flight saturation, and sequence wraparound.
 */
TEST(MeshRoutingAndRelaySuite, BroadcastValidationPreFlightCapacityAndSequenceWraparound)
{
    std::filesystem::path const config_path = create_test_configuration("rt_broadcast.yaml", 35201, 4, 4096, 8, 64);
    TestCommunicationManager manager(config_path);

    std::vector<uint8_t> const payload = {0x01U, 0x02U, 0x03U, 0x04U};
    // Rejects invalid subjects and null payload with positive size.
    EXPECT_FALSE(manager.broadcast("", payload, ReliabilityMode::RELIABLE));
    EXPECT_FALSE(manager.broadcast(std::string((MAXIMUM_SUBJECT_LENGTH + 1U), 'a'), payload, ReliabilityMode::RELIABLE));
    EXPECT_FALSE(manager.broadcast("topic/valid", static_cast<uint8_t const *>(nullptr), 8U, ReliabilityMode::RELIABLE));
    // Rejects cleanly when zero connected peers exist.
    EXPECT_FALSE(manager.broadcast("topic/valid", payload, ReliabilityMode::RELIABLE));

    core::TransportHandle const peer_handle = core::make_transport_handle(0x5001ULL);
    PeerSession *const peer = CommunicationTestAccess::register_mock_peer(manager, peer_handle, "127.0.0.1:4501", false, PeerLimit{}, true, 2U);
    ASSERT_NE(peer, nullptr);
    peer->set_remote_identifier(make_routing_node_id(0x02U));

    // Sequence number wraparound skips zero cleanly and shares reference-counted descriptors directly in peer queue.
    CommunicationTestAccess::set_next_sequence_number(manager, std::numeric_limits<uint64_t>::max());
    EXPECT_TRUE(manager.broadcast("topic/wrap1", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(manager.broadcast("topic/wrap2", payload, ReliabilityMode::RELIABLE));
    EXPECT_EQ(peer->pending_count(), 2U);
    ASSERT_NE(peer->peek_next_chunk(), nullptr);
    EXPECT_EQ(peer->peek_next_chunk()->sequence_number(), std::numeric_limits<uint64_t>::max());

    // Pre-flight rejects before slicing/allocating sequence when peer queue is saturated.
    EXPECT_FALSE(manager.broadcast("topic/wrap3", payload, ReliabilityMode::RELIABLE));
    EXPECT_EQ(peer->pending_count(), 2U);
}

/**
 * @brief Verify split-horizon, passing filters, child stream ingress resolution, and local SHM vs remote segregation.
 */
TEST(MeshRoutingAndRelaySuite, SplitHorizonPassingFilterEvaluationAndChildStreamResolution)
{
    std::filesystem::path const config_path = (std::filesystem::temp_directory_path() / "sss_tests" / "rt_split.yaml");
    std::filesystem::create_directories(config_path.parent_path());
    {
        std::ofstream yaml_stream(config_path, std::ios::trunc);
        yaml_stream << "listen_port: 35202\n"
                    << "listen_address: \"0.0.0.0\"\n"
                    << "prefer_shared_memory: true\n"
                    << "known_peers: []\n"
                    << "unknown_peers:\n"
                    << "  allowed: true\n";
    }
    TestCommunicationManager manager(config_path);

    core::TransportHandle const ingress_handle = core::make_transport_handle(0x5101ULL);
    core::TransportHandle const ingress_child_stream = core::make_transport_handle(0x5109ULL);
    core::TransportHandle const remote_allowed_handle = core::make_transport_handle(0x5102ULL);
    core::TransportHandle const remote_disallowed_handle = core::make_transport_handle(0x5103ULL);
    core::TransportHandle const shm_handle = core::make_transport_handle(0x5104ULL);

    PeerSession *const ingress_peer = CommunicationTestAccess::register_mock_peer(manager, ingress_handle, "127.0.0.1:4511", false);
    ingress_peer->set_remote_identifier(make_routing_node_id(0x11U));
    ingress_peer->attach_lane_stream(0U, ingress_child_stream);

    PeerLimit remote_allowed_limit;
    remote_allowed_limit.passing = SubjectFilter({"allowed/telemetry"}, {});
    PeerSession *const remote_allowed = CommunicationTestAccess::register_mock_peer(manager, remote_allowed_handle, "192.168.1.10:4512", false, remote_allowed_limit);
    remote_allowed->set_remote_identifier(make_routing_node_id(0x12U));

    PeerLimit remote_disallowed_limit;
    remote_disallowed_limit.passing = SubjectFilter({}, {"allowed/telemetry"});
    PeerSession *const remote_disallowed = CommunicationTestAccess::register_mock_peer(manager, remote_disallowed_handle, "192.168.1.11:4513", false, remote_disallowed_limit);
    remote_disallowed->set_remote_identifier(make_routing_node_id(0x13U));

    PeerSession *const shm_peer = CommunicationTestAccess::register_mock_peer(manager, shm_handle, "127.0.0.1:4514", false);
    shm_peer->set_remote_identifier(make_routing_node_id(0x14U));
    shm_peer->set_is_local_shared_memory(true);

    // Resolving via child stream handle must exclude parent ingress endpoint under split horizon.
    MeshRoutingDecision const &decision = manager.mesh_router().evaluate_relay_targets(ingress_child_stream, make_routing_node_id(0x11U), 42ULL, "allowed/telemetry");
    EXPECT_TRUE(decision.has_remote_peers);
    ASSERT_EQ(decision.target_remote_endpoints.size(), 1U);
    EXPECT_EQ(decision.target_remote_endpoints.front(), remote_allowed->endpoint_identifier());
    EXPECT_TRUE(decision.has_local_shared_memory_peers);
    ASSERT_EQ(decision.target_shared_memory_peers.size(), 1U);
    EXPECT_EQ(decision.target_shared_memory_peers.front(), make_routing_node_id(0x14U));
}

/**
 * @brief Verify deferred reliable relay tracking, atomic retry, deferred acknowledgment dispatch, and stream resume.
 */
TEST(MeshRoutingAndRelaySuite, PendingReliableRelayDeferralDrainAndStaleEviction)
{
    std::filesystem::path const config_path = create_test_configuration("rt_defer.yaml", 35203);
    TestCommunicationManager manager(config_path);

    core::TransportHandle const source_stream = core::make_transport_handle(0x5201ULL);
    core::TransportHandle const target_peer_handle = core::make_transport_handle(0x5202ULL);
    PeerSession *const source_peer = CommunicationTestAccess::register_mock_peer(manager, source_stream, "127.0.0.1:4521", false);
    source_peer->set_remote_identifier(make_routing_node_id(0x21U));
    source_peer->set_ingress_paused(true);

    PeerSession *const target_peer = CommunicationTestAccess::register_mock_peer(manager, target_peer_handle, "127.0.0.1:4522", false, PeerLimit{}, true, 2U);
    target_peer->set_remote_identifier(make_routing_node_id(0x22U));

    std::vector<uint8_t> const fill_payload = {0x01U};
    std::vector<std::shared_ptr<MessageDescriptor>> filler_chunks = manager.mesh_core().slice_data_frames("filler/topic", fill_payload.data(), fill_payload.size(), ReliabilityMode::RELIABLE, 1ULL, manager.now());
    ASSERT_EQ(filler_chunks.size(), 1U);
    ASSERT_TRUE(target_peer->enqueue_chunk(filler_chunks.front(), false, 0U, manager.now()));
    ASSERT_TRUE(target_peer->enqueue_chunk(filler_chunks.front(), false, 0U, manager.now()));

    std::vector<std::shared_ptr<MessageDescriptor>> relay_chunks = manager.mesh_core().slice_data_frames("relay/topic", fill_payload.data(), fill_payload.size(), ReliabilityMode::RELIABLE, 2ULL, manager.now(), source_peer->remote_identifier());
    ASSERT_EQ(relay_chunks.size(), 1U);

    MeshPendingReliableRelay relay;
    relay.source_websocket_instance = source_stream;
    relay.source_identifier = source_peer->remote_identifier();
    relay.sequence_number = 2ULL;
    relay.subject = "relay/topic";
    relay.chunk_descriptors = relay_chunks;
    relay.pending_peers = {target_peer_handle};
    relay.creation_time = manager.now();
    relay.deferred_acknowledgment_peer = source_stream;
    manager.mesh_router().add_pending_relay(relay);

    // Target peer saturated: drain keeps relay queued and source stream paused.
    manager.mesh_router().drain_pending_reliable_relays();
    EXPECT_EQ(manager.mesh_router().pending_reliable_relays().size(), 1U);
    EXPECT_TRUE(CommunicationTestAccess::is_stream_arena_paused(manager, source_stream));

    // Free target peer queue: drain delivers relay, queues ACK, clears relay, and resumes stream.
    (void)target_peer->pop_next_chunk();
    manager.mesh_router().drain_pending_reliable_relays();
    EXPECT_TRUE(manager.mesh_router().pending_reliable_relays().empty());
    EXPECT_EQ(target_peer->pending_count(), 2U);
    EXPECT_FALSE(CommunicationTestAccess::is_stream_arena_paused(manager, source_stream));
    EXPECT_FALSE(manager.peer_transmitter().pending_acknowledgments().empty());

    // Verify stale eviction clears expired relays and resumes paused source streams.
    CommunicationTestAccess::add_stream_arena_paused(manager, source_stream);
    CommunicationTestAccess::add_test_pending_reliable_relay_deferred_shared_memory(manager, 3ULL, {0x09U}, make_routing_node_id(0x99U), source_stream, false);
    manager.mesh_router().evict_stale_relays((manager.now() + std::chrono::milliseconds(60000)));
    EXPECT_TRUE(manager.mesh_router().pending_reliable_relays().empty());
    EXPECT_FALSE(CommunicationTestAccess::is_stream_arena_paused(manager, source_stream));
}

/**
 * @brief Verify incoming shared memory frame handling, self-loop ack, missing segment fallback, and dual relay.
 */
TEST(MeshRoutingAndRelaySuite, SharedMemoryFrameIngressFallbackAndRelaying)
{
    std::filesystem::path const config_path = create_test_configuration("rt_shm_ingress.yaml", 35204);
    TestCommunicationManager manager(config_path);

    core::TransportHandle const shm_sender_handle = core::make_transport_handle(0x5301ULL);
    core::TransportHandle const remote_handle = core::make_transport_handle(0x5302ULL);
    PeerSession *const shm_sender = CommunicationTestAccess::register_mock_peer(manager, shm_sender_handle, "127.0.0.1:4531", false);
    NodeIdentifier const sender_id = make_routing_node_id(0x31U);
    shm_sender->set_remote_identifier(sender_id);
    shm_sender->set_is_local_shared_memory(true);

    PeerSession *const remote_peer = CommunicationTestAccess::register_mock_peer(manager, remote_handle, "192.168.1.20:4532", false);
    remote_peer->set_remote_identifier(make_routing_node_id(0x32U));

    // Empty-payload shared memory notification delivers locally, relays remotely, and queues ACK.
    SharedMemoryNotification empty_notification;
    empty_notification.sender_node_identifier = sender_id;
    empty_notification.source_identifier = sender_id;
    empty_notification.reliability_mode = ReliabilityMode::RELIABLE;
    empty_notification.sequence_number = 10ULL;
    empty_notification.shared_memory_offset = 0ULL;
    empty_notification.shared_memory_length = 0ULL;
    empty_notification.subject = "shm/empty";

    MeshRoutingDecision const &decision = manager.mesh_router().evaluate_relay_targets(shm_sender_handle, sender_id, 10ULL, "shm/empty");
    EXPECT_TRUE(manager.mesh_router().handle_shared_memory_frame(shm_sender_handle, shm_sender, empty_notification, shm_sender_handle, decision));
    EXPECT_EQ(manager.mesh_router().total_shared_memory_messages_received(), 1U);
    EXPECT_EQ(remote_peer->pending_count(), 1U);

    // Empty-subject SHM notification is rejected unconditionally even without incoming filters, while ACKing sender.
    manager.peer_transmitter().pending_acknowledgments().clear();
    SharedMemoryNotification empty_subject_notification = empty_notification;
    empty_subject_notification.sequence_number = 12ULL;
    empty_subject_notification.subject.clear();
    manager.mesh_engine().handle_shared_memory_notification(empty_subject_notification);
    EXPECT_EQ(manager.mesh_router().total_shared_memory_messages_received(), 1U);
    EXPECT_EQ(remote_peer->pending_count(), 1U);
    ASSERT_EQ(manager.peer_transmitter().pending_acknowledgments().size(), 1U);
    EXPECT_EQ(manager.peer_transmitter().pending_acknowledgments().front().sequence_number, 12ULL);

    // Non-empty frame referencing missing/invalid SHM offset downgrades peer off SHM and still acks.
    SharedMemoryNotification missing_notification = empty_notification;
    missing_notification.sequence_number = 11ULL;
    missing_notification.shared_memory_length = 128ULL;
    missing_notification.shared_memory_offset = 4096ULL;
    EXPECT_TRUE(manager.mesh_router().handle_shared_memory_frame(shm_sender_handle, shm_sender, missing_notification, shm_sender_handle, decision));
    EXPECT_FALSE(shm_sender->is_local_shared_memory());
    EXPECT_FALSE(manager.peer_transmitter().pending_acknowledgments().empty());
}

/**
 * @brief Verify active replay cache registration, completeness check, capacity cap, and unreferenced eviction.
 */
TEST(MeshRoutingAndRelaySuite, ActiveSequenceCacheRegistrationCompletenessAndEviction)
{
    std::filesystem::path const config_path = create_test_configuration("rt_cache.yaml", 35205);
    TestCommunicationManager manager(config_path);

    std::vector<uint8_t> const payload(50U, 0x7EU);
    std::vector<std::shared_ptr<MessageDescriptor>> two_chunks;
    std::chrono::steady_clock::time_point const now_time = manager.now();
    two_chunks.push_back(make_test_descriptor(32U, 1U, 31U, 500ULL, 0U, 2U, ReliabilityMode::RELIABLE, now_time, false, "cache/full", test_node_identifier));
    two_chunks.push_back(make_test_descriptor(32U, 1U, 31U, 500ULL, 1U, 2U, ReliabilityMode::RELIABLE, now_time, true, "", test_node_identifier));

    // Only chunk 0 registered -> incomplete.
    manager.active_sequences().register_sequence(500ULL, {two_chunks.front()});
    EXPECT_FALSE(manager.active_sequences().is_complete(500ULL));

    // Both chunks registered -> complete.
    manager.active_sequences().register_sequence(500ULL, two_chunks);
    EXPECT_TRUE(manager.active_sequences().is_complete(500ULL));
    EXPECT_EQ(manager.active_sequences().snapshot().size(), 1U);

    // External shared_ptr keeps sequence alive; releasing external reference lets eviction remove it.
    manager.active_sequences().evict_unreferenced();
    EXPECT_EQ(manager.active_sequences().snapshot().size(), 1U);
    two_chunks.clear();
    manager.active_sequences().evict_unreferenced();
    EXPECT_TRUE(manager.active_sequences().snapshot().empty());
}
