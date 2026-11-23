/**
 * @file unit_tests_transmission_queue.cpp
 * @brief Unit tests for peer transmission queue ordering, search, and move safety.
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
     * @brief Test suite fixture for TransmissionQueueTest.
     */
    class TransmissionQueueTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that PeerTransmissionQueue purge_aborted_sequence safely ignores empty node identifiers.
 */
TEST_F(TransmissionQueueTest, PeerTransmissionQueuePurgeAbortedSequenceEmptyIdentifierGuard)
{
    PeerTransmissionQueue transmission_queue(16);
    NodeIdentifier const empty_identifier{};

    transmission_queue.purge_aborted_sequence(empty_identifier, 0);
    transmission_queue.purge_aborted_sequence(empty_identifier, 42);
    EXPECT_TRUE(transmission_queue.empty());
    EXPECT_EQ(transmission_queue.pending_count(), 0u);
}

/**
 * @file unit_tests_forensic_pass_70.cpp
 * @brief Unit tests for forensic pass 70 edge case remediations.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "memory/shared_memory_lease_tracker.hpp"
#include "memory/shared_memory_manager.hpp"
#include "messaging/outbound_wire_transmitter.hpp"
#include "messaging/reassembly_manager.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_transmission_queue.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 70 edge case remediations.
 */
class ForensicPass70Suite : public ::testing::Test
{
protected:
    std::filesystem::path m_configuration_path;
    std::unique_ptr<TestCommunicationManager> m_communication_manager;

    void SetUp() override
    {
        this->m_configuration_path = create_test_configuration("pass70_test.yaml", 27303);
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
 * @brief Verify that PeerTransmissionQueue returns nullptr early for sequence 0 or empty identifiers.
 */
TEST_F(TransmissionQueueTest, PeerTransmissionQueueSequenceSearchEarlyReturnOnZeroSequenceOrEmptyIdentifier)
{
    PeerTransmissionQueue transmission_queue(64);
    NodeIdentifier empty_identifier{};
    NodeIdentifier valid_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

    // Zero sequence with valid identifier must return nullptr
    EXPECT_EQ(transmission_queue.peek_chunk_for_sequence(0, valid_identifier), nullptr);
    EXPECT_EQ(transmission_queue.pop_chunk_for_sequence(0, valid_identifier), nullptr);

    // Non-zero sequence with empty identifier must return nullptr
    EXPECT_EQ(transmission_queue.peek_chunk_for_sequence(42, empty_identifier), nullptr);
    EXPECT_EQ(transmission_queue.pop_chunk_for_sequence(42, empty_identifier), nullptr);

    // Zero sequence with empty identifier must return nullptr
    EXPECT_EQ(transmission_queue.peek_chunk_for_sequence(0, empty_identifier), nullptr);
    EXPECT_EQ(transmission_queue.pop_chunk_for_sequence(0, empty_identifier), nullptr);
}

/**
 * @file unit_tests_forensic_pass_74.cpp
 * @brief Unit tests for forensic pass 74 edge case remediations.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_transmission_queue.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

/**
 * @brief Test fixture for forensic pass 74 edge case remediations.
 */
class ForensicPass74Suite : public ::testing::Test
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
        this->m_configuration_path = create_test_configuration("pass74_test.yaml", 27307);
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
 * @brief Verify that PeerTransmissionQueue move constructor initializes non-null pending_count on moved-from queue.
 */
TEST_F(TransmissionQueueTest, PeerTransmissionQueueMoveConstructorPreservesPendingCountInvariant)
{
    PeerTransmissionQueue source_queue(64);
    EXPECT_NE(source_queue.pending_count_tracker(), nullptr);
    EXPECT_EQ(source_queue.pending_count(), 0);

    PeerTransmissionQueue moved_queue(std::move(source_queue));

    EXPECT_NE(moved_queue.pending_count_tracker(), nullptr);
    EXPECT_EQ(moved_queue.maximum_pending_frames(), 64);

    EXPECT_NE(source_queue.pending_count_tracker(), nullptr);
    EXPECT_EQ(source_queue.pending_count(), 0);
    EXPECT_EQ(source_queue.maximum_pending_frames(), 0);
}

/**
 * @brief Verify that PeerTransmissionQueue move assignment initializes non-null pending_count on moved-from queue.
 */
TEST_F(TransmissionQueueTest, PeerTransmissionQueueMoveAssignmentPreservesPendingCountInvariant)
{
    PeerTransmissionQueue source_queue(128);
    PeerTransmissionQueue target_queue(32);

    target_queue = std::move(source_queue);

    EXPECT_NE(target_queue.pending_count_tracker(), nullptr);
    EXPECT_EQ(target_queue.maximum_pending_frames(), 128);

    EXPECT_NE(source_queue.pending_count_tracker(), nullptr);
    EXPECT_EQ(source_queue.pending_count(), 0);
    EXPECT_EQ(source_queue.maximum_pending_frames(), 0);
}

/**
 * @file unit_tests_forensic_pass_77.cpp
 * @brief Unit tests for forensic pass 77 transmission state and session notification remediations.
 */

#include <gtest/gtest.h>

#include "messaging/message_descriptor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/peer_transmission_queue.hpp"

#include <chrono>
#include <memory>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 77 remediations.
 */
class ForensicPass77Suite : public ::testing::Test
{
};

/**
 * @brief Verify that PeerTransmissionQueue::reset_active_chunk_bytes_sent clears both bytes sent and active chunk pointer.
 */
TEST_F(TransmissionQueueTest, PeerTransmissionQueueResetActiveChunkBytesSentClearsPointerAndOffset)
{
    PeerTransmissionQueue queue(16);
    NodeIdentifier const source_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};

    auto descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 100, 0, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "topic.test", source_identifier);

    queue.bind_active_chunk(descriptor.get());
    queue.advance_active_chunk_bytes_sent(32);

    EXPECT_EQ(queue.active_chunk_pointer(), descriptor.get());
    EXPECT_EQ(queue.active_chunk_bytes_sent(), 32u);

    queue.reset_active_chunk_bytes_sent();

    EXPECT_EQ(queue.active_chunk_pointer(), nullptr);
    EXPECT_EQ(queue.active_chunk_bytes_sent(), 0u);
}

/**
 * @file unit_tests_forensic_pass_80.cpp
 * @brief Unit tests for forensic pass 80 PeerTransmissionQueue move semantics, PeerSessionStore callback detachment, and MeshIngressDispatcher shared memory acknowledgment remediations.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/message_descriptor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/peer_transmission_queue.hpp"
#include "unit_test_fixture.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

/**
 * @brief Test fixture for forensic pass 80 remediations.
 */
class ForensicPass80Suite : public ::testing::Test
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
        this->m_configuration_path = create_test_configuration("pass80_test.yaml", 27311);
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
 * @brief Verify that PeerTransmissionQueue move assignment zeroes out the displaced pending_count tracker so external routing snapshots do not retain a stale non-zero count.
 */
TEST_F(TransmissionQueueTest, PeerTransmissionQueueMoveAssignmentZeroesDisplacedPendingCountTracker)
{
    PeerTransmissionQueue source_queue(16);
    PeerTransmissionQueue destination_queue(16);

    NodeIdentifier const source_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};

    auto first_descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 201, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.destination", source_identifier);

    auto second_descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 202, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.source", source_identifier);

    ASSERT_TRUE(destination_queue.enqueue_chunk(first_descriptor, false, 0, std::chrono::steady_clock::now(), nullptr, nullptr, nullptr));
    ASSERT_TRUE(source_queue.enqueue_chunk(second_descriptor, false, 0, std::chrono::steady_clock::now(), nullptr, nullptr, nullptr));

    // Capture a shared_ptr reference to destination_queue's pending_count_tracker before move assignment
    std::shared_ptr<std::atomic<uint32_t>> const external_snapshot_tracker = destination_queue.pending_count_tracker();
    ASSERT_NE(external_snapshot_tracker, nullptr);
    EXPECT_EQ(external_snapshot_tracker->load(std::memory_order_acquire), 1u);

    // Move assign source_queue into destination_queue
    destination_queue = std::move(source_queue);

    // Displaced tracker held by external snapshot must be reset to 0
    EXPECT_EQ(external_snapshot_tracker->load(std::memory_order_acquire), 0u);
    EXPECT_EQ(destination_queue.pending_count(), 1u);
    EXPECT_TRUE(source_queue.empty());
    EXPECT_EQ(source_queue.pending_count(), 0u);
}
