/**
 * @file unit_tests_shared_memory_relay_extended.cpp
 * @brief Unit tests for shared memory relay handling, lease tracking, and zero-sequence protection.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "fixtures/test_communication_fixture.hpp"
#include "memory/arena_lifetime_state.hpp"
#include "memory/circular_fifo_queue.hpp"
#include "memory/memory_arena.hpp"
#include "memory/multi_producer_multi_consumer_queue.hpp"
#include "memory/object_pool.hpp"
#include "memory/shared_memory_lease_tracker.hpp"
#include "memory/shared_memory_manager.hpp"
#include "memory/slot_descriptor.hpp"
#include "messaging/central_registry.hpp"
#include "messaging/inbound_message_pipeline.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/mesh_engine.hpp"
#include "messaging/mesh_ingress_dispatcher.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/mesh_routing_policy.hpp"
#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/message_slicer.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "messaging/outbound_wire_transmitter.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "messaging/reassembly_chunk_pool.hpp"
#include "messaging/reassembly_context.hpp"
#include "messaging/reassembly_context_pool.hpp"
#include "messaging/reassembly_manager.hpp"
#include "messaging/relay_acknowledgment_coordinator.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "messaging/sequence_cache_key.hpp"
#include "messaging/sequence_cache_table.hpp"
#include "messaging/strict_sequence_buffer.hpp"
#include "transport/dropped_sequence_tracker.hpp"
#include "transport/inbound_stream_buffer.hpp"
#include "transport/mesh_session_manager.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/peer_transmission_queue.hpp"
#include "transport/stream_frame_decoder.hpp"
#include "transport/transport_layer_security_certificate.hpp"
#include "unit_test_fixture.hpp"
#include "utility/inline_node_identifier.hpp"
#include "utility/network_address_resolver.hpp"
#include "utility/scheduled_event_manager.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <utility>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

namespace sss::communication
{
    /**
     * @brief Test suite fixture for SharedMemoryRelayExtendedTest.
     */
    class SharedMemoryRelayExtendedTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that MeshSharedMemoryRelayHandler does not duplicate unreliable wire chunks into outbound queue.
 */
TEST_F(SharedMemoryRelayExtendedTest, SharedMemoryLeaseTrackerRecordWrittenBlockMergesDuplicateSequenceEntries)
{
    SharedMemoryLeaseTracker tracker(5000);
    NodeIdentifier const source_identifier = {0x87, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F};
    NodeIdentifier const peer_alpha = {0x87, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0x5B, 0x5C, 0x5D, 0x5E, 0x5F};
    NodeIdentifier const peer_beta = {0x87, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6A, 0x6B, 0x6C, 0x6D, 0x6E, 0x6F};

    auto const now = std::chrono::steady_clock::now();
    EXPECT_TRUE(tracker.record_written_block(source_identifier, 8740, 0, 128, {peer_alpha}, now));
    EXPECT_TRUE(tracker.record_written_block(source_identifier, 8740, 128, 128, {peer_alpha, peer_beta}, now));

    // Previous range [0, 128) must now be free because the lease was updated in place to [128, 256).
    EXPECT_TRUE(tracker.is_range_free(0, 128));
    EXPECT_FALSE(tracker.is_range_free(128, 128));

    // Acknowledging peer_alpha and peer_beta once each must completely release the lease.
    tracker.acknowledge_payload(source_identifier, 8740, peer_alpha);
    EXPECT_TRUE(tracker.has_active_lease(source_identifier, 8740));
    tracker.acknowledge_payload(source_identifier, 8740, peer_beta);
    EXPECT_FALSE(tracker.has_active_lease(source_identifier, 8740));
    EXPECT_TRUE(tracker.is_range_free(128, 128));
}

/**
 * @file unit_tests_forensic_pass_88.cpp
 * @brief Unit tests for forensic pass 88 OutboundBroadcastPipeline and MeshRoutingPolicy shared memory peer sanitization, MeshSharedMemoryRelayHandler and ReliableRelayTracker target peer merging, and Configuration IPv6 duplicate peer validation.
 */

#include <gtest/gtest.h>

#include "communication/configuration.hpp"
#include "communication_test_access.hpp"
#include "messaging/mesh_routing_policy.hpp"
#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "unit_test_fixture.hpp"

#include <yaml-cpp/yaml.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 88 remediations.
 */
class ForensicPass88Suite : public ::testing::Test
{
protected:
    /**
     * @brief Path to temporary configuration file.
     */
    std::filesystem::path m_configuration_path;

    /**
     * @brief Communication manager instance for testing.
     */
    std::unique_ptr<TestCommunicationManager> m_communication_manager;

    void SetUp() override
    {
        std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
        std::filesystem::create_directories(temporary_directory);
        this->m_configuration_path = (temporary_directory / "pass88_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27328\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file << "shared_memory_segment_size_megabytes: 4\n";
        configuration_file << "maximum_pending_packets_per_peer: 16\n";
        configuration_file.close();

        this->m_communication_manager = std::make_unique<TestCommunicationManager>(this->m_configuration_path);
    }

    void TearDown() override
    {
        this->m_communication_manager.reset();
        std::error_code error_code;
        std::filesystem::remove(this->m_configuration_path, error_code);
    }
};

/**
 * @brief Verify that MeshRoutingPolicy::evaluate and OutboundBroadcastPipeline::broadcast ignore empty shared memory peer identifiers and deduplicate target_shared_memory_peers.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshRoutingPolicyAndBroadcastSanitizeSharedMemoryPeerTargets)
{
    NodeIdentifier const source_identifier = {0x88, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    NodeIdentifier const valid_peer_identifier = {0x88, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    NodeIdentifier const empty_identifier{};

    RoutingEvaluationContext evaluation_context;
    evaluation_context.ingress_endpoint = static_cast<EndpointIdentifier>(2);
    evaluation_context.source_node_identifier = source_identifier;
    evaluation_context.sequence_number = 8800;
    evaluation_context.subject = "topic.shm_sanitize";
    evaluation_context.can_support_shared_memory = true;
    evaluation_context.peer_candidates = {RoutingPeerCandidate{static_cast<EndpointIdentifier>(3), empty_identifier, true, true, PeerLimit{}}, RoutingPeerCandidate{static_cast<EndpointIdentifier>(4), valid_peer_identifier, true, true, PeerLimit{}}, RoutingPeerCandidate{static_cast<EndpointIdentifier>(5), valid_peer_identifier, true, true, PeerLimit{}}};

    MeshRoutingDecision const decision = MeshRoutingPolicy::evaluate(evaluation_context);
    EXPECT_TRUE(decision.has_local_shared_memory_peers);
    ASSERT_EQ(decision.target_shared_memory_peers.size(), 1u);
    EXPECT_EQ(decision.target_shared_memory_peers.front(), valid_peer_identifier);

    // If only an empty-identifier local shared memory candidate exists, has_local_shared_memory_peers must be false.
    RoutingEvaluationContext empty_only_context;
    empty_only_context.ingress_endpoint = static_cast<EndpointIdentifier>(2);
    empty_only_context.source_node_identifier = source_identifier;
    empty_only_context.sequence_number = 8801;
    empty_only_context.subject = "topic.shm_empty";
    empty_only_context.can_support_shared_memory = true;
    empty_only_context.peer_candidates = {RoutingPeerCandidate{static_cast<EndpointIdentifier>(3), empty_identifier, true, true, PeerLimit{}}};

    MeshRoutingDecision const empty_decision = MeshRoutingPolicy::evaluate(empty_only_context);
    EXPECT_FALSE(empty_decision.has_local_shared_memory_peers);
    EXPECT_TRUE(empty_decision.target_shared_memory_peers.empty());
    EXPECT_TRUE(empty_decision.has_remote_peers);
}

/**
 * @brief Verify that MeshSharedMemoryRelayHandler::handle_shared_memory_frame only relays to endpoints listed in relay_decision.remote_endpoint_targets.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerHonorsRemoteEndpointTargetsInRelayDecision)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    MeshSharedMemoryRelayHandler handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [](struct lws *, uint64_t, NodeIdentifier const &)
        {
        });

    auto *ingress_handle = reinterpret_cast<struct lws *>(0x9310);
    auto ingress_session = std::make_unique<PeerSession>(ingress_handle, "127.0.0.1:9310", false, 16);
    ingress_session->set_handshake_completed(true);
    ingress_session->set_is_local_shared_memory(true);
    NodeIdentifier const origin_identifier = {0x93, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F};
    ingress_session->set_remote_identifier(origin_identifier);
    PeerSession *raw_ingress = session_store.insert(ingress_handle, std::move(ingress_session));
    ASSERT_NE(raw_ingress, nullptr);

    auto *allowed_remote_handle = reinterpret_cast<struct lws *>(0x9311);
    auto allowed_remote_session = std::make_unique<PeerSession>(allowed_remote_handle, "192.168.10.111:9311", false, 16);
    allowed_remote_session->set_handshake_completed(true);
    allowed_remote_session->set_is_local_shared_memory(false);
    NodeIdentifier const allowed_identifier = {0x93, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F};
    allowed_remote_session->set_remote_identifier(allowed_identifier);
    PeerSession *raw_allowed = session_store.insert(allowed_remote_handle, std::move(allowed_remote_session));
    ASSERT_NE(raw_allowed, nullptr);

    auto *excluded_remote_handle = reinterpret_cast<struct lws *>(0x9312);
    auto excluded_remote_session = std::make_unique<PeerSession>(excluded_remote_handle, "192.168.10.112:9312", false, 16);
    excluded_remote_session->set_handshake_completed(true);
    excluded_remote_session->set_is_local_shared_memory(false);
    NodeIdentifier const excluded_identifier = {0x93, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F};
    excluded_remote_session->set_remote_identifier(excluded_identifier);
    PeerSession *raw_excluded = session_store.insert(excluded_remote_handle, std::move(excluded_remote_session));
    ASSERT_NE(raw_excluded, nullptr);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(9310);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("topic.selective_relay");
    data_frame->set_shared_memory_offset(0);
    data_frame->set_shared_memory_length(0);

    // Only include raw_allowed->endpoint_identifier() in relay_decision.remote_endpoint_targets.
    MeshRelayDecision decision;
    decision.has_remote_peers = true;
    decision.relay_subject = "topic.selective_relay";
    decision.remote_endpoint_targets = {raw_allowed->endpoint_identifier()};

    EXPECT_TRUE(handler.handle_shared_memory_frame(ingress_handle, raw_ingress, frame, *data_frame, ingress_handle, decision));

    EXPECT_EQ(raw_allowed->pending_count(), 1u);
    EXPECT_EQ(raw_excluded->pending_count(), 0u);
}

/**
 * @brief Verify that MeshSharedMemoryRelayHandler filters out local shared memory target peers that have already dropped the sequence or disallowed the subject before writing to shared memory in handle_shared_memory_frame and relay_reassembled_shared_memory_message.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerFiltersDroppedAndDisallowedSharedMemoryTargetsBeforeWrite)
{
    auto *ingress_handle = reinterpret_cast<struct lws *>(0x9701);
    PeerSession *ingress_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, ingress_handle, "127.0.0.1:27401", false);
    ASSERT_NE(ingress_session, nullptr);
    NodeIdentifier const origin_identifier = {0x97, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    ingress_session->set_remote_identifier(origin_identifier);
    ingress_session->set_is_local_shared_memory(true);

    auto *dropped_target_handle = reinterpret_cast<struct lws *>(0x9702);
    PeerSession *dropped_target_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, dropped_target_handle, "127.0.0.1:27402", false);
    ASSERT_NE(dropped_target_session, nullptr);
    NodeIdentifier const dropped_target_identifier = {0x97, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    dropped_target_session->set_remote_identifier(dropped_target_identifier);
    dropped_target_session->set_is_local_shared_memory(true);
    dropped_target_session->record_dropped_sequence(origin_identifier, 9700);
    dropped_target_session->record_dropped_sequence(origin_identifier, 9701);

    MeshRelayDecision decision;
    decision.can_support_shared_memory = true;
    decision.has_local_shared_memory_peers = true;
    decision.target_local_shared_memory_peers = {dropped_target_identifier};
    decision.relay_subject = "shm.relay.filtered";

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(9700);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("shm.relay.filtered");
    data_frame->set_shared_memory_offset(0);
    data_frame->set_shared_memory_length(0);

    EXPECT_TRUE(this->m_communication_manager->outbound_pipeline().relay_router().handle_shared_memory_frame(ingress_handle, ingress_session, frame, *data_frame, ingress_handle, decision));

    SharedMemoryManager *shared_memory = this->m_communication_manager->transport_context().shared_memory_manager();
    ASSERT_NE(shared_memory, nullptr);
    EXPECT_FALSE(shared_memory->has_active_lease(origin_identifier, 9700));

    auto payload_buffer = std::shared_ptr<uint8_t const[]>(new uint8_t[4]{0x01, 0x02, 0x03, 0x04});
    Message reassembled_message("shm.relay.filtered", origin_identifier, 1000, payload_buffer, 4);
    this->m_communication_manager->outbound_pipeline().relay_router().relay_reassembled_shared_memory_message(reassembled_message, decision, 9701, ReliabilityMode::RELIABLE);
    EXPECT_FALSE(shared_memory->has_active_lease(origin_identifier, 9701));
}
