/**
 * @file unit_tests_outbound_and_wire.cpp
 * @brief Unit tests for outbound broadcast pipeline routing and outbound wire transmitters.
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
     * @brief Test suite fixture for OutboundAndWireTest.
     */
    class OutboundAndWireTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that OutboundBroadcastPipeline rejects sequence zero lookups and rollbacks.
 */
TEST_F(OutboundAndWireTest, OutboundBroadcastPipelineSequenceZeroProtection)
{
    OutboundBroadcastPipeline &outbound_pipeline = this->m_communication_manager->outbound_pipeline();

    EXPECT_FALSE(outbound_pipeline.lookup_sequence_subject(0).has_value());

    outbound_pipeline.rollback_broadcast_sequence(0, false);
    EXPECT_FALSE(outbound_pipeline.lookup_sequence_subject(0).has_value());
}

/**
 * @brief Verify that OutboundWireTransmitter pump_peer_transmission safely handles null websocket instance.
 */
TEST_F(OutboundAndWireTest, OutboundWireTransmitterNullInstanceProtection)
{
    PeerSessionStore store;
    NetworkReactor reactor;
    OutboundWireTransmitter transmitter(reactor, store);

    transmitter.pump_peer_transmission(nullptr);
}

/**
 * @brief Verify that OutboundWireTransmitter safely pops and skips chunks with exhausted sent offsets.
 */
TEST_F(OutboundAndWireTest, OutboundWireTransmitterExhaustedOffsetProtection)
{
    NetworkReactor reactor;
    PeerSessionStore session_store;
    OutboundWireTransmitter transmitter(reactor, session_store, nullptr);

    // Mock handle using a dummy non-null pointer address
    auto *dummy_handle = reinterpret_cast<struct lws *>(0x1000);
    auto peer_session = std::make_unique<PeerSession>(dummy_handle, "127.0.0.1:45000", false, 64, PeerLimit());
    PeerSession *raw_session = session_store.insert(dummy_handle, std::move(peer_session));
    ASSERT_NE(raw_session, nullptr);

    auto descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 9, 1, 0, 1, ReliabilityMode::UNRELIABLE, std::chrono::steady_clock::now(), true, "test/exhausted", NodeIdentifier{1, 2, 3});

    EXPECT_TRUE(raw_session->enqueue_chunk(descriptor, false, 0, std::chrono::steady_clock::now()));
    EXPECT_EQ(raw_session->pending_count(), 1u);

    // Simulate an offset already meeting or exceeding the wire length
    raw_session->advance_active_chunk_bytes_sent(64);

    // Pump transmission: should detect exhausted offset, pop it, and not crash or underflow
    transmitter.pump_peer_transmission(dummy_handle);
    EXPECT_EQ(raw_session->pending_count(), 0u);
}

/**
 * @brief Verify that OutboundBroadcastPipeline lookup_sequence_subject returns nullopt safely.
 */
TEST_F(OutboundAndWireTest, OutboundBroadcastPipelineLookupSequenceSubjectSafe)
{
    auto &broadcast_pipeline = this->m_communication_manager->mesh_engine().outbound_pipeline();

    auto const zero_lookup = broadcast_pipeline.lookup_sequence_subject(0);
    EXPECT_FALSE(zero_lookup.has_value());

    auto const nonexistent_lookup = broadcast_pipeline.lookup_sequence_subject(999999);
    EXPECT_FALSE(nonexistent_lookup.has_value());
}

/**
 * @file unit_tests_forensic_pass_83.cpp
 * @brief Unit tests for forensic pass 83 PeerRoutingSnapshot effective queue capacity in broadcast, MeshRelayRouter dropped sequence filtering, and ReliableRelayTracker null handle guards.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 83 remediations.
 */
class ForensicPass83Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass83_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27323\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file << "shared_memory_segment_size_megabytes: 4\n";
        configuration_file << "maximum_pending_packets_per_peer: 32\n";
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
 * @brief Verify that PeerRoutingSnapshot records maximum_pending_frames and OutboundBroadcastPipeline::broadcast respects the effective minimum capacity when a peer session's internal queue is full.
 */
TEST_F(OutboundAndWireTest, OutboundBroadcastPipelineRespectsEffectiveSessionCapacityInRoutingSnapshot)
{
    PeerSessionStore &session_store = this->m_communication_manager->peer_session_manager().session_store();

    auto *remote_handle = reinterpret_cast<struct lws *>(0x8301);
    auto remote_session = std::make_unique<PeerSession>(remote_handle, "192.168.1.203:8301", false, 16);
    remote_session->set_handshake_completed(true);
    remote_session->set_is_local_shared_memory(false);

    NodeIdentifier const remote_identifier = {0x83, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    remote_session->set_remote_identifier(remote_identifier);

    // Fill the peer session's 16-slot CircularFifoQueue completely (while configured maximum_pending_packets_per_peer is 32).
    for (uint64_t index = 1; index <= 16; ++index)
    {
        auto filler_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, index, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.filler", remote_identifier);
        ASSERT_TRUE(remote_session->enqueue_chunk(filler_chunk, false, 0, std::chrono::steady_clock::now()));
    }

    PeerSession *raw_session = session_store.insert(remote_handle, std::move(remote_session));
    ASSERT_NE(raw_session, nullptr);
    EXPECT_EQ(raw_session->pending_count(), 16u);
    EXPECT_EQ(raw_session->maximum_pending_frames(), 16u);

    auto const snapshot = session_store.routing_snapshot();
    ASSERT_NE(snapshot, nullptr);
    ASSERT_EQ(snapshot->connected_peers.size(), 1u);
    EXPECT_EQ(snapshot->connected_peers.front().maximum_pending_frames, 16u);

    // Because pending_count (16) == effective_maximum (min(16, 32) = 16), broadcast() must reject immediately with backpressure.
    std::vector<uint8_t> const payload = {0xAA, 0xBB, 0xCC};
    EXPECT_FALSE(this->m_communication_manager->broadcast("topic.backpressure", payload, ReliabilityMode::RELIABLE));
}

/**
 * @brief Verify that OutboundBroadcastPipeline::service_outbound_queue releases the shared memory lease when a local shared memory peer has already dropped the sequence.
 */
TEST_F(OutboundAndWireTest, OutboundBroadcastPipelineReleasesSharedMemoryLeaseForDroppedLocalPeer)
{
    auto *shm_peer_handle = reinterpret_cast<struct lws *>(0x8901);
    PeerSession *shm_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, shm_peer_handle, "127.0.0.1:27391", false);
    ASSERT_NE(shm_session, nullptr);
    shm_session->set_is_local_shared_memory(true);
    NodeIdentifier const shm_peer_identifier = {0x89, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    shm_session->set_remote_identifier(shm_peer_identifier);

    NodeIdentifier const local_identifier = this->m_communication_manager->transport_context().node_identifier_bytes();
    auto *shared_memory_manager = this->m_communication_manager->shared_memory_manager();
    ASSERT_NE(shared_memory_manager, nullptr);

    std::vector<uint8_t> const payload(64, 0x5A);
    auto const optional_offset = shared_memory_manager->write_payload(local_identifier, 8900, payload.data(), payload.size(), {shm_peer_identifier}, this->m_communication_manager->now());
    ASSERT_TRUE(optional_offset.has_value());
    ASSERT_TRUE(shared_memory_manager->has_active_lease(local_identifier, 8900));

    // Mark sequence 8900 as dropped on the local shared memory peer before service_outbound_queue() runs.
    shm_session->record_dropped_sequence(local_identifier, 8900);

    auto shm_descriptor = this->m_communication_manager->outbound_pipeline().create_shared_memory_descriptor(8900, optional_offset.value(), payload.size(), "topic.dropped_shm", 1000, local_identifier, ReliabilityMode::RELIABLE, MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);
    ASSERT_NE(shm_descriptor, nullptr);

    ASSERT_TRUE(this->m_communication_manager->outbound_queue().push(std::move(shm_descriptor)));
    this->m_communication_manager->outbound_pipeline().service_outbound_queue();

    EXPECT_FALSE(shared_memory_manager->has_active_lease(local_identifier, 8900));
    EXPECT_EQ(shm_session->pending_count(), 0u);
}

/**
 * @file unit_tests_forensic_pass_90.cpp
 * @brief Unit tests for forensic pass 90 OutboundBroadcastPipeline filtered local shared memory peer lease release, NetworkReactor TLS credential size validation, and CommunicationManager broadcast subject pre-validation.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "unit_test_fixture.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 90 remediations.
 */
class ForensicPass90Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass90_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27330\n";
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
 * @brief Verify that OutboundBroadcastPipeline::service_outbound_queue releases the shared memory lease when a local shared memory peer's subject filter disallows the message.
 */
TEST_F(OutboundAndWireTest, OutboundBroadcastPipelineReleasesSharedMemoryLeaseWhenLocalPeerFilterDisallowsSubject)
{
    auto *shm_peer_handle = reinterpret_cast<struct lws *>(0x9001);
    PeerLimit disallow_limit;
    disallow_limit.outgoing = SubjectFilter({}, {"topic.disallowed_shm"});
    PeerSession *shm_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, shm_peer_handle, "127.0.0.1:27392", false, disallow_limit);
    ASSERT_NE(shm_session, nullptr);
    shm_session->set_is_local_shared_memory(true);
    NodeIdentifier const shm_peer_identifier = {0x90, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    shm_session->set_remote_identifier(shm_peer_identifier);

    NodeIdentifier const local_identifier = this->m_communication_manager->transport_context().node_identifier_bytes();
    auto *shared_memory_manager = this->m_communication_manager->shared_memory_manager();
    ASSERT_NE(shared_memory_manager, nullptr);

    std::vector<uint8_t> const payload(64, 0x6B);
    auto const optional_offset = shared_memory_manager->write_payload(local_identifier, 9000, payload.data(), payload.size(), {shm_peer_identifier}, this->m_communication_manager->now());
    ASSERT_TRUE(optional_offset.has_value());
    ASSERT_TRUE(shared_memory_manager->has_active_lease(local_identifier, 9000));

    auto shm_descriptor = this->m_communication_manager->outbound_pipeline().create_shared_memory_descriptor(9000, optional_offset.value(), payload.size(), "topic.disallowed_shm", 1000, local_identifier, ReliabilityMode::RELIABLE, MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);
    ASSERT_NE(shm_descriptor, nullptr);

    ASSERT_TRUE(this->m_communication_manager->outbound_queue().push(std::move(shm_descriptor)));
    this->m_communication_manager->outbound_pipeline().service_outbound_queue();

    EXPECT_FALSE(shared_memory_manager->has_active_lease(local_identifier, 9000));
    EXPECT_EQ(shm_session->pending_count(), 0u);
}

/**
 * @brief Verify that OutboundBroadcastPipeline::service_outbound_queue does not release a local shared memory peer's lease when processing a REMOTE_ONLY chunk of a dropped sequence.
 */
TEST_F(OutboundAndWireTest, OutboundBroadcastPipelineDoesNotReleaseSharedMemoryLeaseOnRemoteOnlyChunk)
{
    auto *shm_peer_handle = reinterpret_cast<struct lws *>(0x9110);
    PeerSession *shm_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, shm_peer_handle, "127.0.0.1:27394", false);
    ASSERT_NE(shm_session, nullptr);
    shm_session->set_is_local_shared_memory(true);
    NodeIdentifier const shm_peer_identifier = {0x91, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    shm_session->set_remote_identifier(shm_peer_identifier);

    NodeIdentifier const local_identifier = this->m_communication_manager->transport_context().node_identifier_bytes();
    auto *shared_memory_manager = this->m_communication_manager->shared_memory_manager();
    ASSERT_NE(shared_memory_manager, nullptr);

    std::vector<uint8_t> const payload(64, 0x7C);
    auto const optional_offset = shared_memory_manager->write_payload(local_identifier, 9100, payload.data(), payload.size(), {shm_peer_identifier}, this->m_communication_manager->now());
    ASSERT_TRUE(optional_offset.has_value());
    ASSERT_TRUE(shared_memory_manager->has_active_lease(local_identifier, 9100));

    // Create a REMOTE_ONLY wire chunk for sequence 9100 (e.g., after the shared memory chunk was already enqueued).
    auto remote_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 9100, 0, 1, ReliabilityMode::RELIABLE, this->m_communication_manager->now(), true, "topic.remote_only", local_identifier);
    remote_chunk->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);

    ASSERT_TRUE(this->m_communication_manager->outbound_queue().push(std::move(remote_chunk)));
    this->m_communication_manager->outbound_pipeline().service_outbound_queue();

    // Lease must still be active for shm_peer_identifier because only a REMOTE_ONLY chunk was processed.
    EXPECT_TRUE(shared_memory_manager->has_active_lease(local_identifier, 9100));
}
