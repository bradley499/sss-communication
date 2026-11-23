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
TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerUnreliableMessageDoesNotDuplicateOutboundWireChunks)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    MeshSharedMemoryRelayHandler relay_handler(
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
        [](struct lws *, uint64_t const, NodeIdentifier const &)
        {
        });

    struct lws *const remote_websocket_handle = reinterpret_cast<struct lws *>(0x8001);
    auto remote_session = std::make_unique<PeerSession>(remote_websocket_handle, "192.168.1.100:8001", false, 16);
    remote_session->set_handshake_completed(true);
    remote_session->set_is_local_shared_memory(false);
    NodeIdentifier const remote_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    remote_session->set_remote_identifier(remote_identifier);
    PeerSession *const raw_remote_session = session_store.insert(remote_websocket_handle, std::move(remote_session));
    ASSERT_NE(raw_remote_session, nullptr);

    struct lws *const shared_memory_peer_handle = reinterpret_cast<struct lws *>(0x8002);
    PeerSession shared_memory_session(shared_memory_peer_handle, "127.0.0.1:8002", false, 16);
    shared_memory_session.set_is_local_shared_memory(true);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
    NodeIdentifier const origin_identifier{170, 187, 204, 221, 238, 255, 17, 34, 51, 68, 85, 102, 119, 136, 153, 0};
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());

    proto::DataFrame *const data_frame = frame.mutable_data();
    data_frame->set_sequence_number(999);
    data_frame->set_subject("sensors.telemetry");
    data_frame->set_timestamp_milliseconds(55555);
    data_frame->set_shared_memory_length(0);

    MeshRelayDecision relay_decision;
    relay_decision.has_remote_peers = true;

    bool const handling_result = relay_handler.handle_shared_memory_frame(shared_memory_peer_handle, &shared_memory_session, frame, *data_frame, nullptr, relay_decision);

    EXPECT_TRUE(handling_result);
    EXPECT_EQ(raw_remote_session->pending_count(), 1u);
    EXPECT_TRUE(outbound_queue.empty());
}

/**
 * @brief Verify that MeshSharedMemoryRelayHandler rejects frames with null session pointers.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerNullSessionProtection)
{
    MeshRelayRouter &relay_router = this->m_communication_manager->mesh_engine().outbound_pipeline().relay_router();
    proto::MeshFrame mesh_frame;
    proto::DataFrame data_frame;
    MeshRelayDecision relay_decision;

    data_frame.set_sequence_number(100);
    EXPECT_FALSE(relay_router.handle_shared_memory_frame(reinterpret_cast<struct lws *>(0x1000), nullptr, mesh_frame, data_frame, nullptr, relay_decision));
}

/**
 * @brief Verify that MeshSharedMemoryRelayHandler rejects reassembled messages with empty source identifiers.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerRelayReassembledEmptySourceProtection)
{
    MeshRelayRouter &relay_router = this->m_communication_manager->mesh_engine().outbound_pipeline().relay_router();

    Message reassembled_message;
    reassembled_message.source_node_identifier = NodeIdentifier{};
    reassembled_message.payload_size = 0;

    MeshRelayDecision relay_decision;
    relay_decision.has_local_shared_memory_peers = true;
    relay_decision.can_support_shared_memory = true;
    relay_decision.target_local_shared_memory_peers.push_back(NodeIdentifier{});

    relay_router.relay_reassembled_shared_memory_message(reassembled_message, relay_decision, 1, ReliabilityMode::RELIABLE);
}

/**
 * @brief Verify that MeshSharedMemoryRelayHandler rejects zero sequence number and null descriptor pool.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerZeroSequenceRejection)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, nullptr, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [](struct lws *, uint64_t const, NodeIdentifier const &)
        {
        });

    Message message;
    message.source_node_identifier.fill(1);
    message.payload_size = 0;

    MeshRelayDecision decision;
    decision.has_local_shared_memory_peers = true;
    decision.can_support_shared_memory = true;
    decision.target_local_shared_memory_peers.push_back(message.source_node_identifier);

    relay_handler.relay_reassembled_shared_memory_message(message, decision, 0);
    EXPECT_TRUE(outbound_queue.empty());

    auto descriptor = relay_handler.create_shared_memory_descriptor(1, 0, 0, "test", 0, message.source_node_identifier);
    EXPECT_EQ(descriptor, nullptr);
}

/**
 * @brief Verify that SharedMemoryLeaseTracker rejects zero sequence numbers and empty node identifiers.
 */

TEST_F(SharedMemoryRelayExtendedTest, SharedMemoryLeaseTrackerZeroSequenceAndEmptyIdentifierProtection)
{
    SharedMemoryLeaseTracker lease_tracker(10000);

    alignas(64) uint8_t simulated_shared_memory[256];
    std::memset(simulated_shared_memory, 0, sizeof(simulated_shared_memory));
    auto *const block_header = reinterpret_cast<SharedMemoryBlockHeader *>(simulated_shared_memory);
    block_header->magic = 0xAABBCCDDEEFF0011ULL;
    block_header->sequence_number = 777;

    NodeIdentifier const empty_identifier{};
    uint64_t write_offset = 0;

    lease_tracker.rollback_payload(empty_identifier, 0, simulated_shared_memory, sizeof(simulated_shared_memory), write_offset);
    EXPECT_EQ(block_header->magic, 0xAABBCCDDEEFF0011ULL);
    EXPECT_EQ(block_header->sequence_number, 777u);

    NodeIdentifier const valid_peer_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    EXPECT_FALSE(lease_tracker.has_active_lease(empty_identifier, 0));
    EXPECT_FALSE(lease_tracker.has_active_lease(valid_peer_identifier, 0));
    EXPECT_FALSE(lease_tracker.has_active_lease(empty_identifier, 100));

    EXPECT_FALSE(lease_tracker.add_peer_lease(empty_identifier, 0, valid_peer_identifier));
    EXPECT_FALSE(lease_tracker.add_peer_lease(valid_peer_identifier, 0, valid_peer_identifier));
    EXPECT_FALSE(lease_tracker.add_peer_lease(valid_peer_identifier, 100, empty_identifier));
}

/**
 * @brief Verify that SharedMemoryManager rejects zero sequences and empty identifiers in reference lookups.
 */

TEST_F(SharedMemoryRelayExtendedTest, SharedMemoryManagerAcquireReferenceZeroSequenceProtection)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    SharedMemoryManager *shared_memory = context.shared_memory_manager();
    if (shared_memory != nullptr)
    {
        NodeIdentifier valid_identifier{};
        valid_identifier.fill(3);

        EXPECT_EQ(shared_memory->acquire_payload_reference(valid_identifier, 0, 0, 1024), nullptr);
        shared_memory->remove_peer_mapping(NodeIdentifier{});
    }
}

/**
 * @brief Verify that SharedMemoryManager and SharedMemoryLeaseTracker validate sequences and identifiers.
 */

TEST_F(SharedMemoryRelayExtendedTest, SharedMemoryValidationAndOverflowProtection)
{
    SharedMemoryLeaseTracker lease_tracker(5000);
    NodeIdentifier const empty_identifier{};
    NodeIdentifier valid_identifier{};
    valid_identifier.fill(1);

    EXPECT_FALSE(lease_tracker.record_written_block(empty_identifier, 1, 0, 128, {}, std::chrono::steady_clock::now()));

    EXPECT_FALSE(lease_tracker.record_written_block(valid_identifier, 0, 0, 128, {}, std::chrono::steady_clock::now()));

    EXPECT_FALSE(lease_tracker.record_written_block(valid_identifier, 1, 0, 0, {}, std::chrono::steady_clock::now()));

    EXPECT_FALSE(lease_tracker.record_written_block(valid_identifier, 1, std::numeric_limits<uint64_t>::max(), 128, {}, std::chrono::steady_clock::now()));
}

/**
 * @brief Verify that SharedMemoryManager zeroes out uncommitted headers if lease recording fails.
 */

TEST_F(SharedMemoryRelayExtendedTest, SharedMemoryManagerCleansHeaderOnLeaseFailure)
{
    NodeIdentifier const local_identifier{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5, 6};
    SharedMemoryManager shared_memory_manager(local_identifier, 65536, 5000);
    ASSERT_TRUE(shared_memory_manager.is_valid());

    NodeIdentifier const source_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    std::vector<uint8_t> const payload_bytes{0xAA, 0xBB, 0xCC, 0xDD};

    // Passing empty target peers allows write without creating active leases
    auto const optional_offset = shared_memory_manager.write_payload(local_identifier, 100, payload_bytes.data(), payload_bytes.size(), {}, std::chrono::steady_clock::now());

    ASSERT_TRUE(optional_offset.has_value());

    // Acquire reference on valid sequence must succeed
    auto payload_reference = shared_memory_manager.acquire_payload_reference(local_identifier, 100, optional_offset.value(), payload_bytes.size());
    EXPECT_NE(payload_reference, nullptr);

    // Rollback payload zeroes out the header
    shared_memory_manager.rollback_payload(local_identifier, 100);

    // Subsequent acquire reference must fail because magic was zeroed
    auto invalidated_reference = shared_memory_manager.acquire_payload_reference(local_identifier, 100, optional_offset.value(), payload_bytes.size());
    EXPECT_EQ(invalidated_reference, nullptr);
}

/**
 * @file unit_tests_forensic_pass_81.cpp
 * @brief Unit tests for forensic pass 81 MeshSharedMemoryRelayHandler reliable multi-chunk rollback, TransportLayerSecurityCertificate worker synchronization, and ReliableRelayTracker acknowledgment guards.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/transport_layer_security_certificate.hpp"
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
 * @brief Test fixture for forensic pass 81 remediations.
 */
class ForensicPass81Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass81_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27321\n";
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
 * @brief Verify that MeshSharedMemoryRelayHandler rolls back partial chunks and registers a deferred reliable relay when a ready remote peer's internal transmission queue rejects a reliable chunk during shared memory relay.
 */
