#include <gtest/gtest.h>

#include "transport/peer_transmission_queue.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test suite validating the PeerTransmissionQueue component.
 */
class PeerTransmissionQueueSuite : public ::testing::Test
{
protected:
    /**
     * @brief Helper to generate test descriptors.
     * @param sequence_number Logical message sequence number.
     * @param chunk_index Zero-based chunk index.
     * @param total_chunks Total chunk count.
     * @param reliability_mode Reliability transport mode.
     * @param creation_time Monotonic timestamp.
     * @param source_identifier Originating node identifier.
     * @returns Shared pointer to constructed message descriptor.
     */
    static std::shared_ptr<MessageDescriptor> create_test_descriptor(uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE, std::chrono::steady_clock::time_point const creation_time = std::chrono::steady_clock::now(), NodeIdentifier const &source_identifier = test_node_identifier)
    {
        return std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 9, sequence_number, chunk_index, total_chunks, reliability_mode, creation_time, ((chunk_index + 1) == total_chunks), "test/topic", source_identifier);
    }
};

/**
 * @brief Verify default construction state, capacities, and writable flags.
 */
TEST_F(PeerTransmissionQueueSuite, DefaultConstructionInitialState)
{
    std::size_t const maximum_frames = 16;
    PeerTransmissionQueue transmission_queue(maximum_frames);

    EXPECT_TRUE(transmission_queue.empty());
    EXPECT_EQ(transmission_queue.pending_count(), 0u);
    EXPECT_EQ(transmission_queue.maximum_pending_frames(), maximum_frames);
    EXPECT_EQ(transmission_queue.active_chunk_pointer(), nullptr);
    EXPECT_EQ(transmission_queue.active_chunk_bytes_sent(), 0u);
    ASSERT_NE(transmission_queue.pending_count_tracker(), nullptr);
    EXPECT_EQ(transmission_queue.pending_count_tracker()->load(), 0u);
}

/**
 * @brief Verify FIFO ordering of enqueued chunks and pop operations.
 */
TEST_F(PeerTransmissionQueueSuite, EnqueueAndPopFifoOrdering)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const current_time = std::chrono::steady_clock::now();

    auto first_descriptor = create_test_descriptor(100, 0, 1, ReliabilityMode::RELIABLE, current_time);
    auto second_descriptor = create_test_descriptor(101, 0, 1, ReliabilityMode::RELIABLE, current_time);
    auto third_descriptor = create_test_descriptor(102, 0, 1, ReliabilityMode::RELIABLE, current_time);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    EXPECT_TRUE(transmission_queue.enqueue_chunk(first_descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback));
    EXPECT_TRUE(transmission_queue.enqueue_chunk(second_descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback));
    EXPECT_TRUE(transmission_queue.enqueue_chunk(third_descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback));

    EXPECT_EQ(transmission_queue.pending_count(), 3u);
    EXPECT_EQ(transmission_queue.pending_count_tracker()->load(), 3u);
    EXPECT_FALSE(transmission_queue.empty());
    EXPECT_TRUE(transmission_queue.contains_chunk(second_descriptor));

    auto peeked_descriptor = transmission_queue.peek_next_chunk();
    ASSERT_NE(peeked_descriptor, nullptr);
    EXPECT_EQ(peeked_descriptor->sequence_number(), 100u);

    auto popped_first = transmission_queue.pop_next_chunk();
    ASSERT_NE(popped_first, nullptr);
    EXPECT_EQ(popped_first->sequence_number(), 100u);
    EXPECT_EQ(transmission_queue.pending_count(), 2u);

    auto popped_second = transmission_queue.pop_next_chunk();
    ASSERT_NE(popped_second, nullptr);
    EXPECT_EQ(popped_second->sequence_number(), 101u);

    auto popped_third = transmission_queue.pop_next_chunk();
    ASSERT_NE(popped_third, nullptr);
    EXPECT_EQ(popped_third->sequence_number(), 102u);

    EXPECT_TRUE(transmission_queue.empty());
    EXPECT_EQ(transmission_queue.pop_next_chunk(), nullptr);
    EXPECT_EQ(transmission_queue.peek_next_chunk(), nullptr);
}

/**
 * @brief Verify sequence-specific peek and pop functionality.
 */
TEST_F(PeerTransmissionQueueSuite, SequenceSpecificPeekAndPop)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const current_time = std::chrono::steady_clock::now();

    NodeIdentifier const node_alpha = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier const node_beta = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};

    auto alpha_chunk = create_test_descriptor(50, 0, 1, ReliabilityMode::RELIABLE, current_time, node_alpha);
    auto beta_chunk = create_test_descriptor(75, 0, 1, ReliabilityMode::RELIABLE, current_time, node_beta);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    transmission_queue.enqueue_chunk(alpha_chunk, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.enqueue_chunk(beta_chunk, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);

    EXPECT_EQ(transmission_queue.peek_chunk_for_sequence(999, node_alpha), nullptr);
    EXPECT_EQ(transmission_queue.peek_chunk_for_sequence(75, node_alpha), nullptr);

    auto peeked_beta = transmission_queue.peek_chunk_for_sequence(75, node_beta);
    ASSERT_NE(peeked_beta, nullptr);
    EXPECT_EQ(peeked_beta->sequence_number(), 75u);

    auto popped_beta = transmission_queue.pop_chunk_for_sequence(75, node_beta);
    ASSERT_NE(popped_beta, nullptr);
    EXPECT_EQ(popped_beta->sequence_number(), 75u);

    EXPECT_EQ(transmission_queue.pending_count(), 1u);
    EXPECT_EQ(transmission_queue.peek_chunk_for_sequence(75, node_beta), nullptr);

    auto remaining_alpha = transmission_queue.pop_next_chunk();
    ASSERT_NE(remaining_alpha, nullptr);
    EXPECT_EQ(remaining_alpha->sequence_number(), 50u);
}

/**
 * @brief Verify that already-dropped sequences are rejected on enqueue.
 */
TEST_F(PeerTransmissionQueueSuite, RejectsAlreadyDroppedSequence)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const current_time = std::chrono::steady_clock::now();
    auto descriptor = create_test_descriptor(42, 0, 1, ReliabilityMode::RELIABLE, current_time);

    bool drop_callback_invoked = false;
    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const sequence_number)
    {
        return (sequence_number == 42);
    };
    auto const on_dropped_callback = [&](NodeIdentifier const &, uint64_t const)
    {
        drop_callback_invoked = true;
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    bool const enqueued = transmission_queue.enqueue_chunk(descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);

    EXPECT_FALSE(enqueued);
    EXPECT_FALSE(drop_callback_invoked);
    EXPECT_TRUE(transmission_queue.empty());
}

/**
 * @brief Verify queue saturation rejection and notification callbacks.
 */
TEST_F(PeerTransmissionQueueSuite, CapacitySaturationRejection)
{
    std::size_t const maximum_frames = 2;
    PeerTransmissionQueue transmission_queue(maximum_frames);
    auto const current_time = std::chrono::steady_clock::now();

    auto first_descriptor = create_test_descriptor(1, 0, 1, ReliabilityMode::UNRELIABLE, current_time);
    auto second_descriptor = create_test_descriptor(2, 0, 1, ReliabilityMode::UNRELIABLE, current_time);
    auto saturating_descriptor = create_test_descriptor(3, 0, 1, ReliabilityMode::UNRELIABLE, current_time);

    uint64_t dropped_sequence = 0;
    uint64_t aborted_sequence = 0;

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [&](NodeIdentifier const &, uint64_t const sequence_number)
    {
        dropped_sequence = sequence_number;
    };
    auto const on_abort_callback = [&](uint64_t const sequence_number, NodeIdentifier const &)
    {
        aborted_sequence = sequence_number;
    };

    EXPECT_TRUE(transmission_queue.enqueue_chunk(first_descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback));
    EXPECT_TRUE(transmission_queue.enqueue_chunk(second_descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback));

    EXPECT_FALSE(transmission_queue.enqueue_chunk(saturating_descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback));

    EXPECT_EQ(dropped_sequence, 3u);
    EXPECT_EQ(aborted_sequence, 3u);
    EXPECT_EQ(transmission_queue.pending_count(), 2u);
}

/**
 * @brief Verify stagnant unreliable chunk eviction based on timestamp threshold.
 */
TEST_F(PeerTransmissionQueueSuite, StagnantUnreliableChunkEviction)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const start_time = std::chrono::steady_clock::now();

    auto old_unreliable = create_test_descriptor(10, 0, 1, ReliabilityMode::UNRELIABLE, start_time);
    auto old_reliable = create_test_descriptor(20, 0, 1, ReliabilityMode::RELIABLE, start_time);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    transmission_queue.enqueue_chunk(old_unreliable, false, 0, start_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.enqueue_chunk(old_reliable, false, 0, start_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);

    EXPECT_EQ(transmission_queue.pending_count(), 2u);

    std::vector<uint64_t> dropped_sequences;
    auto const collect_dropped = [&](NodeIdentifier const &, uint64_t const sequence_number)
    {
        dropped_sequences.push_back(sequence_number);
    };

    auto const evaluation_time = (start_time + std::chrono::milliseconds(200));
    transmission_queue.evict_stagnant_unreliable_chunks(100, evaluation_time, collect_dropped);

    ASSERT_EQ(dropped_sequences.size(), 1u);
    EXPECT_EQ(dropped_sequences.front(), 10u);
    EXPECT_EQ(transmission_queue.pending_count(), 1u);

    auto remaining_chunk = transmission_queue.pop_next_chunk();
    ASSERT_NE(remaining_chunk, nullptr);
    EXPECT_EQ(remaining_chunk->sequence_number(), 20u);
}

/**
 * @brief Verify active chunk pointer and byte offset saturation arithmetic.
 */
TEST_F(PeerTransmissionQueueSuite, ActiveChunkProgressAndOffsetSaturation)
{
    PeerTransmissionQueue transmission_queue(8);
    auto descriptor = create_test_descriptor(77, 0, 1);

    transmission_queue.bind_active_chunk(descriptor.get());
    EXPECT_EQ(transmission_queue.active_chunk_pointer(), descriptor.get());
    EXPECT_EQ(transmission_queue.active_chunk_bytes_sent(), 0u);

    transmission_queue.advance_active_chunk_bytes_sent(50);
    EXPECT_EQ(transmission_queue.active_chunk_bytes_sent(), 50u);

    transmission_queue.advance_active_chunk_bytes_sent(30);
    EXPECT_EQ(transmission_queue.active_chunk_bytes_sent(), 80u);

    transmission_queue.advance_active_chunk_bytes_sent(std::numeric_limits<std::size_t>::max());
    EXPECT_EQ(transmission_queue.active_chunk_bytes_sent(), std::numeric_limits<std::size_t>::max());

    transmission_queue.reset_active_chunk_bytes_sent();
    EXPECT_EQ(transmission_queue.active_chunk_bytes_sent(), 0u);
}

/**
 * @brief Verify purge_aborted_sequence removes matching chunks and resets active pointer.
 */
TEST_F(PeerTransmissionQueueSuite, PurgeAbortedSequence)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const current_time = std::chrono::steady_clock::now();

    NodeIdentifier const target_source = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00};
    NodeIdentifier const other_source = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};

    auto target_chunk_zero = create_test_descriptor(55, 0, 2, ReliabilityMode::RELIABLE, current_time, target_source);
    auto target_chunk_one = create_test_descriptor(55, 1, 2, ReliabilityMode::RELIABLE, current_time, target_source);
    auto other_chunk = create_test_descriptor(88, 0, 1, ReliabilityMode::RELIABLE, current_time, other_source);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    transmission_queue.enqueue_chunk(target_chunk_zero, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.enqueue_chunk(target_chunk_one, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.enqueue_chunk(other_chunk, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);

    transmission_queue.bind_active_chunk(target_chunk_zero.get());
    transmission_queue.advance_active_chunk_bytes_sent(20);

    transmission_queue.purge_aborted_sequence(target_source, 55);

    EXPECT_EQ(transmission_queue.pending_count(), 1u);
    EXPECT_EQ(transmission_queue.active_chunk_pointer(), nullptr);
    EXPECT_EQ(transmission_queue.active_chunk_bytes_sent(), 0u);

    auto remaining_chunk = transmission_queue.pop_next_chunk();
    ASSERT_NE(remaining_chunk, nullptr);
    EXPECT_EQ(remaining_chunk->sequence_number(), 88u);
}

/**
 * @brief Verify remove_if predicate purging and atomic counter synchronization.
 */
TEST_F(PeerTransmissionQueueSuite, RemoveIfPredicateAndSync)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const current_time = std::chrono::steady_clock::now();

    auto chunk_one = create_test_descriptor(1, 0, 1, ReliabilityMode::RELIABLE, current_time);
    auto chunk_two = create_test_descriptor(2, 0, 1, ReliabilityMode::RELIABLE, current_time);
    auto chunk_three = create_test_descriptor(3, 0, 1, ReliabilityMode::RELIABLE, current_time);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    transmission_queue.enqueue_chunk(chunk_one, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.enqueue_chunk(chunk_two, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.enqueue_chunk(chunk_three, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);

    std::size_t const removed_count = transmission_queue.remove_if(
        [](std::shared_ptr<MessageDescriptor> const &item)
        {
            return ((item->sequence_number() % 2) == 1);
        });

    EXPECT_EQ(removed_count, 2u);
    EXPECT_EQ(transmission_queue.pending_count(), 1u);
    EXPECT_EQ(transmission_queue.pending_count_tracker()->load(), 1u);

    auto remaining_chunk = transmission_queue.pop_next_chunk();
    ASSERT_NE(remaining_chunk, nullptr);
    EXPECT_EQ(remaining_chunk->sequence_number(), 2u);
}

/**
 * @brief Verify move construction and move assignment semantics.
 */
TEST_F(PeerTransmissionQueueSuite, MoveSemanticsTransferOwnership)
{
    PeerTransmissionQueue source_queue(8);
    auto const current_time = std::chrono::steady_clock::now();
    auto descriptor = create_test_descriptor(999, 0, 1, ReliabilityMode::RELIABLE, current_time);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    source_queue.enqueue_chunk(descriptor, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);

    PeerTransmissionQueue moved_constructed_queue(std::move(source_queue));
    EXPECT_EQ(moved_constructed_queue.pending_count(), 1u);
    EXPECT_TRUE(source_queue.empty());

    PeerTransmissionQueue assigned_queue(4);
    assigned_queue = std::move(moved_constructed_queue);
    EXPECT_EQ(assigned_queue.pending_count(), 1u);
    EXPECT_TRUE(moved_constructed_queue.empty());

    auto popped_chunk = assigned_queue.pop_next_chunk();
    ASSERT_NE(popped_chunk, nullptr);
    EXPECT_EQ(popped_chunk->sequence_number(), 999u);
}

/**
 * @brief Verify multi-chunk stagnant sequence evicts all chunks but deduplicates drop callbacks.
 */
TEST_F(PeerTransmissionQueueSuite, StagnantMultiChunkEvictionDeduplicatesDropNotifications)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const start_time = std::chrono::steady_clock::now();

    auto chunk_zero = create_test_descriptor(500, 0, 2, ReliabilityMode::UNRELIABLE, start_time);
    auto chunk_one = create_test_descriptor(500, 1, 2, ReliabilityMode::UNRELIABLE, start_time);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    transmission_queue.enqueue_chunk(chunk_zero, false, 0, start_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.enqueue_chunk(chunk_one, false, 0, start_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);

    EXPECT_EQ(transmission_queue.pending_count(), 2u);

    std::size_t drop_notification_count = 0;
    auto const counting_drop_callback = [&](NodeIdentifier const &, uint64_t const)
    {
        ++drop_notification_count;
    };

    auto const later_time = (start_time + std::chrono::milliseconds(200));
    transmission_queue.evict_stagnant_unreliable_chunks(100, later_time, counting_drop_callback);

    // Both chunks evicted from queue
    EXPECT_TRUE(transmission_queue.empty());
    // Drop callback invoked only ONCE for the sequence, not twice
    EXPECT_EQ(drop_notification_count, 1u);
}

/**
 * @brief Verify purge_aborted_sequence with sequence 0 is a no-op to protect control chunks.
 */
TEST_F(PeerTransmissionQueueSuite, PurgeAbortedSequenceZeroIgnored)
{
    PeerTransmissionQueue transmission_queue(8);
    auto const current_time = std::chrono::steady_clock::now();
    auto control_chunk = create_test_descriptor(0, 0, 1, ReliabilityMode::RELIABLE, current_time);

    auto const is_dropped_predicate = [](NodeIdentifier const &, uint64_t const)
    {
        return false;
    };
    auto const on_dropped_callback = [](NodeIdentifier const &, uint64_t const)
    {
    };
    auto const on_abort_callback = [](uint64_t const, NodeIdentifier const &)
    {
    };

    transmission_queue.enqueue_chunk(control_chunk, false, 0, current_time, is_dropped_predicate, on_dropped_callback, on_abort_callback);
    transmission_queue.bind_active_chunk(control_chunk.get());

    transmission_queue.purge_aborted_sequence(test_node_identifier, 0);

    // Sequence 0 chunk must remain intact
    EXPECT_EQ(transmission_queue.pending_count(), 1u);
    EXPECT_EQ(transmission_queue.active_chunk_pointer(), control_chunk.get());
}
