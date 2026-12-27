/**
 * @file unit_tests_core_reassembly.cpp
 * @brief Standalone unit tests for sss::communication::core::reassembly components.
 */

#include <gtest/gtest.h>

#include <sss/communication/communication.hpp>

#include "arena/memory_arena.hpp"
#include "arena/object_pool.hpp"
#include "framing/variable_length_integer_codec.hpp"
#include "mesh_core.hpp"
#include "reassembly/inbound_protocol_engine.hpp"
#include "reassembly/reassembly_chunk_pool.hpp"
#include "reassembly/reassembly_context.hpp"
#include "reassembly/reassembly_manager.hpp"
#include "reassembly/sequence_cache_table.hpp"
#include "reassembly/strict_sequence_buffer.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace sss::communication::core
{
    namespace
    {
        /**
         * @brief Deterministic test node identifier used across core reassembly tests.
         */
        constexpr NodeIdentifier CORE_TEST_NODE_IDENTIFIER = {0xf4, 0x7a, 0xc1, 0x0b, 0x58, 0xcc, 0x43, 0x72, 0xa5, 0x67, 0x0e, 0x02, 0xb2, 0xc3, 0xd4, 0x79};
    } // namespace

    /**
     * @brief Verify ObjectPool<ReassemblyContext> acquisition, overflow fallback, and recycling.
     */
    TEST(CoreReassemblySuite, ReassemblyContextPoolAcquisitionAndRecycling)
    {
        constexpr std::size_t test_chunk_buffer_size = 65536;
        constexpr std::size_t initial_pool_capacity = 4;
        constexpr uint32_t inline_threshold = 64;
        constexpr std::size_t expected_three_available = 3;
        constexpr std::size_t expected_one_available = 1;

        MemoryArena test_arena((64 * 1024 * 1024), test_chunk_buffer_size, (128 * 1024 * 1024));
        ReassemblyChunkPool chunk_pool(test_arena, test_chunk_buffer_size);
        ObjectPool<ReassemblyContext> pool(test_arena, initial_pool_capacity);
        EXPECT_EQ(pool.capacity(), initial_pool_capacity);
        EXPECT_EQ(pool.available_count(), initial_pool_capacity);

        auto *context_one = pool.acquire_raw();
        ASSERT_TRUE((context_one != nullptr));
        EXPECT_TRUE(context_one->reset(&chunk_pool, 1, 10, ReliabilityMode::RELIABLE, TransportHandle::INVALID, inline_threshold));
        EXPECT_TRUE(context_one->is_pooled());
        EXPECT_EQ(pool.available_count(), expected_three_available);

        auto *context_two = pool.acquire_raw();
        EXPECT_TRUE(context_two->reset(&chunk_pool, 2, 10, ReliabilityMode::RELIABLE, TransportHandle::INVALID, inline_threshold));
        auto *context_three = pool.acquire_raw();
        EXPECT_TRUE(context_three->reset(&chunk_pool, 3, 10, ReliabilityMode::RELIABLE, TransportHandle::INVALID, inline_threshold));
        auto *context_four = pool.acquire_raw();
        EXPECT_TRUE(context_four->reset(&chunk_pool, 4, 10, ReliabilityMode::RELIABLE, TransportHandle::INVALID, inline_threshold));
        EXPECT_EQ(pool.available_count(), 0u);

        auto *context_five = pool.acquire_raw();
        ASSERT_TRUE((context_five != nullptr));
        EXPECT_TRUE(context_five->reset(&chunk_pool, 5, 10, ReliabilityMode::RELIABLE, TransportHandle::INVALID, inline_threshold));
        EXPECT_FALSE(context_five->is_pooled());
        EXPECT_EQ(pool.available_count(), 0u);

        context_five->release_slots();
        pool.release_raw(context_five);
        EXPECT_EQ(pool.available_count(), 0u);

        context_one->release_slots();
        pool.release_raw(context_one);
        EXPECT_EQ(pool.available_count(), expected_one_available);

        auto *reacquired = pool.acquire_raw();
        EXPECT_TRUE(reacquired->reset(&chunk_pool, 6, 2, ReliabilityMode::UNRELIABLE, TransportHandle::INVALID, inline_threshold));
        EXPECT_EQ(reacquired, context_one);
        EXPECT_TRUE(reacquired->is_pooled());
        EXPECT_EQ(pool.available_count(), 0u);

        reacquired->release_slots();
        pool.release_raw(reacquired);
        context_two->release_slots();
        pool.release_raw(context_two);
        context_three->release_slots();
        pool.release_raw(context_three);
        context_four->release_slots();
        pool.release_raw(context_four);
        EXPECT_EQ(pool.available_count(), initial_pool_capacity);
    }

    /**
     * @brief Verify ReassemblyContext::assemble_into_slot returns false when the arena is saturated.
     */
    TEST(CoreReassemblySuite, ReassemblySlotExhaustionReturnsNullopt)
    {
        MemoryArena constrained_arena(64, 64, 0);
        SlotDescriptor active_slot = constrained_arena.acquire_slot(16);
        EXPECT_TRUE(active_slot.is_valid());

        ReassemblyChunkPool chunk_pool(constrained_arena, 64);
        ReassemblyContext reassembly_context;
        EXPECT_TRUE(reassembly_context.reset(&chunk_pool, 100, 1, ReliabilityMode::RELIABLE, TransportHandle::INVALID, 64));

        std::vector<uint8_t> const chunk_payload = {0x01, 0x02, 0x03, 0x04};
        EXPECT_TRUE(reassembly_context.add_chunk(0, chunk_payload.data(), chunk_payload.size(), "test/topic", 1000));
        EXPECT_TRUE(reassembly_context.is_complete());

        SlotDescriptor output_slot;
        std::size_t assembled_payload_size = 0;
        int64_t assembled_timestamp_milliseconds = 0;
        EXPECT_FALSE(reassembly_context.assemble_into_slot(constrained_arena, output_slot, assembled_payload_size, assembled_timestamp_milliseconds));
    }

    /**
     * @brief Verify ReassemblyContext validates null payloads and preserves subject on duplicate chunk zero.
     */
    TEST(CoreReassemblySuite, ReassemblyContextDuplicateChunkZeroAndNullPayload)
    {
        MemoryArena test_arena((64 * 1024 * 1024), 4096, (128 * 1024 * 1024));
        ReassemblyChunkPool chunk_pool(test_arena, 4096);
        ReassemblyContext reassembly_context(&chunk_pool, 100, 2, ReliabilityMode::RELIABLE, TransportHandle::INVALID, 16);

        EXPECT_FALSE(reassembly_context.add_chunk(0, nullptr, 50, "test/subject", 12345));

        std::vector<uint8_t> valid_payload = {1, 2, 3, 4};
        EXPECT_TRUE(reassembly_context.add_chunk(0, valid_payload.data(), valid_payload.size(), "test/subject", 12345));
        EXPECT_TRUE(reassembly_context.has_chunk_zero());
        EXPECT_EQ(reassembly_context.subject(), "test/subject");

        EXPECT_TRUE(reassembly_context.add_chunk(0, valid_payload.data(), valid_payload.size(), "", 99999));
        EXPECT_EQ(reassembly_context.subject(), "test/subject");

        EXPECT_TRUE(reassembly_context.add_chunk(1, valid_payload.data(), valid_payload.size(), std::nullopt, 12345));
        EXPECT_TRUE(reassembly_context.is_complete());

        ObjectPool<ReassemblyContext> context_pool_source(test_arena, 10);
        EXPECT_EQ(context_pool_source.capacity(), 10u);
        ObjectPool<ReassemblyContext> context_pool_target = std::move(context_pool_source);
        EXPECT_EQ(context_pool_target.capacity(), 10u);
        EXPECT_EQ(context_pool_source.capacity(), 0u);
    }

    /**
     * @brief Verify ReassemblyContext move constructor and move assignment clear inline chunks and subject on moved-from instance.
     */
    TEST(CoreReassemblySuite, ReassemblyContextMoveOperationsClearInlineChunksAndSubjectOnMovedFromInstance)
    {
        MemoryArena arena(65536, 4096, 65536);
        ReassemblyChunkPool chunk_pool(arena, 8192);

        ReassemblyContext source_context(&chunk_pool, 101, 2, ReliabilityMode::RELIABLE, TransportHandle::INVALID, 16, 65536, std::chrono::steady_clock::now());

        std::vector<uint8_t> const payload_zero = {0xAA, 0xBB, 0xCC, 0xDD};
        ASSERT_TRUE(source_context.add_chunk(0, payload_zero.data(), payload_zero.size(), std::optional<std::string_view>("topic.move.test"), 12345));

        ReassemblyContext destination_context(std::move(source_context));
        EXPECT_EQ(source_context.subject(), "");
        EXPECT_FALSE(source_context.has_chunk_zero());
        EXPECT_EQ(source_context.received_chunks_count(), 0u);

        EXPECT_TRUE(source_context.reset(&chunk_pool, 102, 1, ReliabilityMode::RELIABLE, TransportHandle::INVALID, 16, 65536, std::chrono::steady_clock::now()));

        std::vector<uint8_t> const payload_one = {0x11, 0x22, 0x33, 0x44};
        ASSERT_TRUE(destination_context.add_chunk(1, payload_one.data(), payload_one.size(), std::nullopt, 12345));
        ASSERT_TRUE(destination_context.is_complete());

        SlotDescriptor assembled_slot;
        std::size_t assembled_payload_size = 0;
        int64_t assembled_timestamp_milliseconds = 0;
        ASSERT_TRUE(destination_context.assemble_into_slot(arena, assembled_slot, assembled_payload_size, assembled_timestamp_milliseconds));
        EXPECT_EQ(destination_context.subject(), "topic.move.test");
        ASSERT_EQ(assembled_payload_size, 8u);
        ASSERT_TRUE(assembled_slot.is_valid());
        EXPECT_EQ(assembled_slot.buffer_pointer()[0], 0xAA);
        EXPECT_EQ(assembled_slot.buffer_pointer()[3], 0xDD);
        EXPECT_EQ(assembled_slot.buffer_pointer()[4], 0x11);
        EXPECT_EQ(assembled_slot.buffer_pointer()[7], 0x44);
    }

    /**
     * @brief Verify ReassemblyManager backpressure drain preserves assembled messages until accepted.
     */
    TEST(CoreReassemblySuite, ReassemblyManagerDrainBackpressurePreservesMessage)
    {
        MemoryArena memory_arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
        ReassemblyManager reassembly_manager(memory_arena, 64, 50, 30000);

        std::vector<uint8_t> const payload = {10, 20, 30, 40, 50};
        bool accepted = false;

        auto initial_message = reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 1001, 0, 1, payload.data(), payload.size(), "test/backpressure", ReliabilityMode::RELIABLE, 12345, TransportHandle::INVALID, accepted, std::chrono::steady_clock::now(), false);

        EXPECT_TRUE(accepted);
        EXPECT_FALSE(initial_message.has_value());
        EXPECT_TRUE(reassembly_manager.has_pending_assemblies());

        AssembledSlotMessage popped_slot_message;
        uint64_t popped_sequence_number = 0ULL;
        ReliabilityMode popped_reliability_mode = ReliabilityMode::UNRELIABLE;
        TransportHandle popped_stream_handle = TransportHandle{0x9999ULL};
        ASSERT_TRUE(reassembly_manager.pop_completed_slot_message(popped_slot_message, popped_sequence_number, popped_reliability_mode, popped_stream_handle));

        EXPECT_EQ(popped_slot_message.subject_view(), "test/backpressure");
        EXPECT_EQ(popped_slot_message.payload_size, payload.size());
        ASSERT_TRUE(popped_slot_message.payload_slot.is_valid());
        EXPECT_EQ(std::memcmp(popped_slot_message.payload_slot.buffer_pointer(), payload.data(), payload.size()), 0);
        EXPECT_EQ(popped_slot_message.source_node_identifier, CORE_TEST_NODE_IDENTIFIER);
        EXPECT_EQ(popped_slot_message.timestamp_milliseconds, 12345);
        EXPECT_EQ(popped_sequence_number, 1001ULL);
        EXPECT_EQ(popped_reliability_mode, ReliabilityMode::RELIABLE);
        EXPECT_EQ(popped_stream_handle, TransportHandle::INVALID);
        EXPECT_FALSE(reassembly_manager.has_pending_assemblies());
    }

    /**
     * @brief Verify ReassemblyManager has_context, get_subject, and evict_sequence guard empty identifier and sequence zero.
     */
    TEST(CoreReassemblySuite, ReassemblyManagerZeroSequenceOrEmptyIdentifierEarlyReturn)
    {
        MemoryArena arena((1024 * 1024), 4096, (1024 * 1024));
        ReassemblyManager reassembly_manager(arena, 64, 50, 30000);

        NodeIdentifier const empty_identifier{};
        NodeIdentifier valid_identifier{};
        valid_identifier.fill(0x55);

        EXPECT_FALSE(reassembly_manager.has_context(empty_identifier, 100));
        EXPECT_FALSE(reassembly_manager.has_context(valid_identifier, 0));
        EXPECT_FALSE(reassembly_manager.has_context(empty_identifier, 0));

        EXPECT_FALSE(reassembly_manager.get_subject(empty_identifier, 100).has_value());
        EXPECT_FALSE(reassembly_manager.get_subject(valid_identifier, 0).has_value());
        EXPECT_FALSE(reassembly_manager.get_subject(empty_identifier, 0).has_value());

        reassembly_manager.evict_sequence(empty_identifier, 100);
        reassembly_manager.evict_sequence(valid_identifier, 0);
        reassembly_manager.evict_sequence(empty_identifier, 0);
    }

    /**
     * @brief Verify ReassemblyManager out-of-order chunk assembly and monotonic timeout eviction into drop table.
     */
    TEST(CoreReassemblySuite, ReassemblyManagerOutOfOrderAssemblyAndTimeoutEviction)
    {
        MemoryArena arena((1024 * 1024), 4096, (1024 * 1024));
        SequenceCacheTable drop_table(32);
        ReassemblyManager reassembly_manager(arena, 64, 50, 500, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, 16, DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES, &drop_table);

        auto const baseline_time = std::chrono::steady_clock::now();
        std::vector<uint8_t> const part_two = {0x31, 0x32, 0x33};
        std::vector<uint8_t> const part_one = {0x21, 0x22};
        std::vector<uint8_t> const part_zero = {0x11};

        bool accepted = false;
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 10, 2, 3, part_two.data(), part_two.size(), std::nullopt, ReliabilityMode::RELIABLE, 1000, TransportHandle::INVALID, accepted, baseline_time).has_value());
        EXPECT_TRUE(accepted);
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 10, 1, 3, part_one.data(), part_one.size(), std::nullopt, ReliabilityMode::RELIABLE, 1000, TransportHandle::INVALID, accepted, baseline_time).has_value());
        EXPECT_TRUE(accepted);

        std::optional<Message> completed = reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 10, 0, 3, part_zero.data(), part_zero.size(), "core/out_of_order", ReliabilityMode::RELIABLE, 1000, TransportHandle::INVALID, accepted, baseline_time);
        ASSERT_TRUE(completed.has_value());
        EXPECT_EQ(completed->subject, "core/out_of_order");
        ASSERT_EQ(completed->payload_size, 6u);
        std::vector<uint8_t> const expected_bytes = {0x11, 0x21, 0x22, 0x31, 0x32, 0x33};
        EXPECT_EQ(std::memcmp(completed->data(), expected_bytes.data(), expected_bytes.size()), 0);
        completed.reset();

        TransportHandle const timed_out_stream{0x7001};
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 20, 0, 2, part_zero.data(), part_zero.size(), "core/unreliable_timeout", ReliabilityMode::UNRELIABLE, 2000, TransportHandle::INVALID, accepted, baseline_time).has_value());
        EXPECT_TRUE(accepted);
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 21, 0, 2, part_zero.data(), part_zero.size(), "core/reliable_timeout", ReliabilityMode::RELIABLE, 2000, timed_out_stream, accepted, baseline_time).has_value());
        EXPECT_TRUE(accepted);
        EXPECT_EQ(reassembly_manager.active_context_count(), 2u);

        std::vector<TransportHandle> expired_streams;
        reassembly_manager.evict_expired((baseline_time + std::chrono::milliseconds(60)), &expired_streams);
        EXPECT_EQ(reassembly_manager.active_context_count(), 1u);
        EXPECT_TRUE(expired_streams.empty());
        EXPECT_TRUE(drop_table.contains(CORE_TEST_NODE_IDENTIFIER, 20));
        EXPECT_FALSE(drop_table.contains(CORE_TEST_NODE_IDENTIFIER, 21));

        reassembly_manager.evict_expired((baseline_time + std::chrono::milliseconds(600)), &expired_streams);
        EXPECT_EQ(reassembly_manager.active_context_count(), 0u);
        ASSERT_EQ(expired_streams.size(), 1u);
        EXPECT_EQ(expired_streams[0], timed_out_stream);
        EXPECT_TRUE(drop_table.contains(CORE_TEST_NODE_IDENTIFIER, 21));
    }

    /**
     * @brief Verify unique chunk progress refreshes reliable reassembly expiry while duplicate chunks do not.
     */
    TEST(CoreReassemblySuite, ReassemblyManagerActiveChunkProgressRefreshesExpirationTimer)
    {
        MemoryArena arena(1024 * 1024, 4096, 1024 * 1024);
        SequenceCacheTable drop_table(32);
        ReassemblyManager reassembly_manager(arena, 64, 50, 500, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, 16, DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES, &drop_table);

        auto const baseline_time = std::chrono::steady_clock::now();
        std::vector<uint8_t> const part_zero = {0x11};
        std::vector<uint8_t> const part_one = {0x22};
        std::vector<uint8_t> const part_two = {0x33};

        bool accepted = false;
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 30, 0, 3, part_zero.data(), part_zero.size(), "core/active_progress", ReliabilityMode::RELIABLE, 1000, TransportHandle::INVALID, accepted, baseline_time).has_value());
        EXPECT_TRUE(accepted);

        // Unique chunk 1 at 400 ms refreshes the 500 ms idle deadline to 900 ms.
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 30, 1, 3, part_one.data(), part_one.size(), std::nullopt, ReliabilityMode::RELIABLE, 1000, TransportHandle::INVALID, accepted, baseline_time + std::chrono::milliseconds(400)).has_value());
        EXPECT_TRUE(accepted);

        reassembly_manager.evict_expired(baseline_time + std::chrono::milliseconds(700));
        EXPECT_EQ(reassembly_manager.active_context_count(), 1u);
        EXPECT_FALSE(drop_table.contains(CORE_TEST_NODE_IDENTIFIER, 30));

        // Duplicate chunk 1 at 800 ms must not extend the deadline past 900 ms.
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 30, 1, 3, part_one.data(), part_one.size(), std::nullopt, ReliabilityMode::RELIABLE, 1000, TransportHandle::INVALID, accepted, baseline_time + std::chrono::milliseconds(800)).has_value());
        EXPECT_TRUE(accepted);

        reassembly_manager.evict_expired(baseline_time + std::chrono::milliseconds(950));
        EXPECT_EQ(reassembly_manager.active_context_count(), 0u);
        EXPECT_TRUE(drop_table.contains(CORE_TEST_NODE_IDENTIFIER, 30));

        // A second sequence spanning 800 ms (> 500 ms timeout) completes cleanly with steady progress.
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 31, 0, 3, part_zero.data(), part_zero.size(), "core/completes_slowly", ReliabilityMode::RELIABLE, 2000, TransportHandle::INVALID, accepted, baseline_time).has_value());
        EXPECT_TRUE(accepted);
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 31, 1, 3, part_one.data(), part_one.size(), std::nullopt, ReliabilityMode::RELIABLE, 2000, TransportHandle::INVALID, accepted, baseline_time + std::chrono::milliseconds(400)).has_value());
        EXPECT_TRUE(accepted);
        reassembly_manager.evict_expired(baseline_time + std::chrono::milliseconds(750));
        EXPECT_EQ(reassembly_manager.active_context_count(), 1u);

        std::optional<Message> completed = reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 31, 2, 3, part_two.data(), part_two.size(), std::nullopt, ReliabilityMode::RELIABLE, 2000, TransportHandle::INVALID, accepted, baseline_time + std::chrono::milliseconds(800));
        ASSERT_TRUE(completed.has_value());
        EXPECT_EQ(completed.value().subject, "core/completes_slowly");
        ASSERT_EQ(completed.value().payload_size, 3u);
        EXPECT_EQ(reassembly_manager.active_context_count(), 0u);
    }

    /**
     * @brief Verify ReassemblyManager enforces orphaned continuation chunk caps and maximum payload limits without leaks.
     */
    TEST(CoreReassemblySuite, ReassemblyManagerOrphanedChunkCapAndMaxPayloadRejection)
    {
        std::size_t constexpr maximum_message_size_bytes = 64;
        MemoryArena arena((1024 * 1024), 4096, (1024 * 1024));
        SequenceCacheTable drop_table(32);
        ReassemblyManager reassembly_manager(arena, 2, 50, 30000, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, 16, maximum_message_size_bytes, &drop_table);

        std::vector<uint8_t> const small_chunk = {0xAA, 0xBB};
        bool accepted = false;
        auto const now = std::chrono::steady_clock::now();

        (void)reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 100, 1, 2, small_chunk.data(), small_chunk.size(), std::nullopt, ReliabilityMode::UNRELIABLE, 100, TransportHandle::INVALID, accepted, now);
        EXPECT_TRUE(accepted);
        (void)reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 101, 1, 2, small_chunk.data(), small_chunk.size(), std::nullopt, ReliabilityMode::RELIABLE, 100, TransportHandle::INVALID, accepted, now);
        EXPECT_TRUE(accepted);
        EXPECT_EQ(reassembly_manager.count_orphaned_chunks(CORE_TEST_NODE_IDENTIFIER), 2u);

        // Third orphaned continuation chunk must evict oldest orphan (unreliable sequence 100 first) and record it in drop_table
        (void)reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 102, 1, 2, small_chunk.data(), small_chunk.size(), std::nullopt, ReliabilityMode::RELIABLE, 100, TransportHandle::INVALID, accepted, now);
        EXPECT_TRUE(accepted);
        EXPECT_EQ(reassembly_manager.count_orphaned_chunks(CORE_TEST_NODE_IDENTIFIER), 2u);
        EXPECT_FALSE(reassembly_manager.has_context(CORE_TEST_NODE_IDENTIFIER, 100));
        EXPECT_TRUE(drop_table.contains(CORE_TEST_NODE_IDENTIFIER, 100));

        // Oversized chunk exceeding maximum_message_size_bytes must be rejected cleanly
        std::vector<uint8_t> const oversized_chunk(65, 0xFF);
        EXPECT_FALSE(reassembly_manager.process_chunk(CORE_TEST_NODE_IDENTIFIER, 200, 0, 1, oversized_chunk.data(), oversized_chunk.size(), "core/oversized", ReliabilityMode::RELIABLE, 100, TransportHandle::INVALID, accepted, now).has_value());
        EXPECT_FALSE(accepted);
        EXPECT_FALSE(reassembly_manager.has_context(CORE_TEST_NODE_IDENTIFIER, 200));

        reassembly_manager.clear();
        EXPECT_EQ(arena.available_slots(), arena.total_slots());
    }

    /**
     * @brief Verify SequenceCacheTable handles high-volume wrap eviction with zero-free lookups.
     */
    TEST(CoreReassemblySuite, DropTableAndDeduplicationCacheSingleThreadedHighVolumeChurnAndEviction)
    {
        std::size_t constexpr cache_capacity = 256;
        std::size_t constexpr total_sequences = 1024;
        SequenceCacheTable drop_table(cache_capacity);
        SequenceCacheTable deduplication_cache(cache_capacity);
        NodeIdentifier const deterministic_identifier = {0x12, 0x34, 0x56, 0x78, 0x9A, 0xBC, 0xDE, 0xF0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88};

        for (uint64_t sequence_index = 1; sequence_index <= total_sequences; ++sequence_index)
        {
            drop_table.insert(deterministic_identifier, sequence_index);
            EXPECT_FALSE(deduplication_cache.contains_or_insert(deterministic_identifier, sequence_index, 0));
            EXPECT_TRUE(deduplication_cache.contains_or_insert(deterministic_identifier, sequence_index, 0));
        }

        EXPECT_EQ(drop_table.size(), cache_capacity);
        EXPECT_EQ(deduplication_cache.size(), cache_capacity);

        uint64_t const oldest_retained_sequence = ((total_sequences - cache_capacity) + 1);
        EXPECT_FALSE(drop_table.contains(deterministic_identifier, 1));
        EXPECT_FALSE(deduplication_cache.contains(deterministic_identifier, 1, 0));
        EXPECT_TRUE(drop_table.contains(deterministic_identifier, oldest_retained_sequence));
        EXPECT_TRUE(drop_table.contains(deterministic_identifier, total_sequences));
        EXPECT_TRUE(deduplication_cache.contains(deterministic_identifier, total_sequences, 0));
    }

    /**
     * @brief Verify SequenceCacheTable safely handles zero-initialized source identifiers.
     */
    TEST(CoreReassemblySuite, EmptySourceIdentifierSafeHandling)
    {
        NodeIdentifier const empty_source_identifier{};

        SequenceCacheTable deduplication_cache(16);
        EXPECT_FALSE(deduplication_cache.contains_or_insert(empty_source_identifier, 10, 0));
        EXPECT_TRUE(deduplication_cache.contains_or_insert(empty_source_identifier, 10, 0));

        SequenceCacheTable drop_table(16);
        EXPECT_FALSE(drop_table.contains(empty_source_identifier, 20));
        drop_table.insert(empty_source_identifier, 20);
        EXPECT_TRUE(drop_table.contains(empty_source_identifier, 20));
    }

    /**
     * @brief Verify SequenceCacheTable open-addressing wrap eviction, backward-shift deletion, and clear.
     */
    TEST(CoreReassemblySuite, SequenceCacheTableOpenAddressingWrapEvictAndBackwardShiftRemove)
    {
        SequenceCacheTable cache_table(4);
        NodeIdentifier const source_a = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};

        EXPECT_FALSE(cache_table.contains_or_insert(source_a, 10, 0));
        EXPECT_FALSE(cache_table.contains_or_insert(source_a, 11, 0));
        EXPECT_FALSE(cache_table.contains_or_insert(source_a, 12, 0));
        EXPECT_FALSE(cache_table.contains_or_insert(source_a, 13, 0));
        EXPECT_EQ(cache_table.size(), 4u);

        cache_table.remove(source_a, 11, 0);
        cache_table.remove(source_a, 12, 0);
        EXPECT_EQ(cache_table.size(), 2u);
        EXPECT_TRUE(cache_table.contains(source_a, 10, 0));
        EXPECT_FALSE(cache_table.contains(source_a, 11, 0));
        EXPECT_FALSE(cache_table.contains(source_a, 12, 0));
        EXPECT_TRUE(cache_table.contains(source_a, 13, 0));

        for (uint64_t sequence = 100; sequence < 200; ++sequence)
            EXPECT_FALSE(cache_table.contains_or_insert(source_a, sequence, 0));

        EXPECT_EQ(cache_table.size(), 4u);
        EXPECT_FALSE(cache_table.contains(source_a, 10, 0));
        EXPECT_FALSE(cache_table.contains(source_a, 195, 0));
        EXPECT_TRUE(cache_table.contains(source_a, 196, 0));
        EXPECT_TRUE(cache_table.contains(source_a, 199, 0));

        cache_table.clear();
        EXPECT_EQ(cache_table.size(), 0u);
        EXPECT_FALSE(cache_table.contains(source_a, 199, 0));
    }

    /**
     * @brief Verify SequenceCacheTable clamps zero capacity safely to one entry.
     */
    TEST(CoreReassemblySuite, SequenceCacheTableZeroCapacityClampsToOne)
    {
        SequenceCacheTable cache_table(0);

        EXPECT_FALSE(cache_table.contains_or_insert(CORE_TEST_NODE_IDENTIFIER, 1, 0));
        EXPECT_EQ(cache_table.size(), 1u);
        EXPECT_TRUE(cache_table.contains(CORE_TEST_NODE_IDENTIFIER, 1, 0));

        EXPECT_FALSE(cache_table.contains_or_insert(CORE_TEST_NODE_IDENTIFIER, 2, 0));
        EXPECT_EQ(cache_table.size(), 1u);
        EXPECT_FALSE(cache_table.contains(CORE_TEST_NODE_IDENTIFIER, 1, 0));
        EXPECT_TRUE(cache_table.contains(CORE_TEST_NODE_IDENTIFIER, 2, 0));
    }

    /**
     * @brief Verify ReassemblyChunkPool::return_slot validates storage ranges before deleting when is_heap_fallback is corrupted.
     */
    TEST(CoreReassemblySuite, ReassemblyChunkPoolReturnSlotPreventsDeleteOnInternalStorageWithCorruptedHeapFallbackFlag)
    {
        MemoryArena test_arena(4096, 64, 4096);
        ReassemblyChunkPool chunk_pool(test_arena, 4096);

        ChunkSlot small_slot = chunk_pool.acquire_slot(128);
        ASSERT_NE(small_slot.buffer_pointer, nullptr);
        EXPECT_FALSE(small_slot.is_large_pool);
        EXPECT_FALSE(small_slot.is_heap_fallback);

        small_slot.is_heap_fallback = true;
        chunk_pool.return_slot(small_slot);
        EXPECT_EQ(small_slot.buffer_pointer, nullptr);

        ChunkSlot large_slot = chunk_pool.acquire_slot(4096);
        ASSERT_NE(large_slot.buffer_pointer, nullptr);
        EXPECT_TRUE(large_slot.is_large_pool);
        EXPECT_FALSE(large_slot.is_heap_fallback);

        large_slot.is_heap_fallback = true;
        chunk_pool.return_slot(large_slot);
        EXPECT_EQ(large_slot.buffer_pointer, nullptr);
    }

    /**
     * @brief Verify ReassemblyChunkPool::return_slot reclaims both small and large slots even when both is_heap_fallback and slot_index are corrupted.
     */
    TEST(CoreReassemblySuite, ReassemblyChunkPoolReturnSlotReclaimsSlotWhenHeapFallbackFlagAndIndexCorrupted)
    {
        MemoryArena arena(65536, 4096, 65536);
        ReassemblyChunkPool chunk_pool(arena, 8192);

        ChunkSlot small_slot = chunk_pool.acquire_slot(512);
        ASSERT_NE(small_slot.buffer_pointer, nullptr);
        ASSERT_FALSE(small_slot.is_large_pool);
        ASSERT_FALSE(small_slot.is_heap_fallback);

        uint8_t *original_small_pointer = small_slot.buffer_pointer;
        std::size_t const original_small_index = small_slot.slot_index;

        small_slot.is_heap_fallback = true;
        small_slot.slot_index = 999999;

        chunk_pool.return_slot(small_slot);
        EXPECT_EQ(small_slot.buffer_pointer, nullptr);

        ChunkSlot reacquired_small_slot = chunk_pool.acquire_slot(512);
        ASSERT_NE(reacquired_small_slot.buffer_pointer, nullptr);
        EXPECT_EQ(reacquired_small_slot.buffer_pointer, original_small_pointer);
        EXPECT_EQ(reacquired_small_slot.slot_index, original_small_index);
        chunk_pool.return_slot(reacquired_small_slot);

        ChunkSlot large_slot = chunk_pool.acquire_slot(4096);
        ASSERT_NE(large_slot.buffer_pointer, nullptr);
        ASSERT_TRUE(large_slot.is_large_pool);
        ASSERT_FALSE(large_slot.is_heap_fallback);

        uint8_t *original_large_pointer = large_slot.buffer_pointer;
        std::size_t const original_large_index = large_slot.slot_index;

        large_slot.is_heap_fallback = true;
        large_slot.slot_index = 888888;

        chunk_pool.return_slot(large_slot);
        EXPECT_EQ(large_slot.buffer_pointer, nullptr);

        ChunkSlot reacquired_large_slot = chunk_pool.acquire_slot(4096);
        ASSERT_NE(reacquired_large_slot.buffer_pointer, nullptr);
        EXPECT_EQ(reacquired_large_slot.buffer_pointer, original_large_pointer);
        EXPECT_EQ(reacquired_large_slot.slot_index, original_large_index);
        chunk_pool.return_slot(reacquired_large_slot);
    }

    /**
     * @brief Verify ReassemblyChunkPool small, large hint clamping, and bounded heap-overflow lifecycle.
     */
    TEST(CoreReassemblySuite, ReassemblyChunkPoolSmallLargeAndHeapFallbackLifecycle)
    {
        std::size_t const overflow_budget = (DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES * 2);
        MemoryArena arena(4096, 1024, overflow_budget);
        ReassemblyChunkPool chunk_pool(arena, 512);

        ChunkSlot small_slot = chunk_pool.acquire_slot(SMALL_CHUNK_SLOT_SIZE_BYTES);
        ASSERT_NE(small_slot.buffer_pointer, nullptr);
        EXPECT_FALSE(small_slot.is_large_pool);
        EXPECT_FALSE(small_slot.is_heap_fallback);
        chunk_pool.return_slot(small_slot);

        // large_slot_size_hint = 512 must have been clamped up to DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES
        ChunkSlot large_slot = chunk_pool.acquire_slot(DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES);
        ASSERT_NE(large_slot.buffer_pointer, nullptr);
        EXPECT_TRUE(large_slot.is_large_pool);
        EXPECT_FALSE(large_slot.is_heap_fallback);
        chunk_pool.return_slot(large_slot);

        std::size_t const oversized_chunk_bytes = (DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES + 1024);
        ChunkSlot heap_slot = chunk_pool.acquire_slot(oversized_chunk_bytes);
        ASSERT_NE(heap_slot.buffer_pointer, nullptr);
        EXPECT_TRUE(heap_slot.is_heap_fallback);
        EXPECT_EQ(arena.current_heap_overflow_bytes(), oversized_chunk_bytes);

        ChunkSlot exhausted_slot = chunk_pool.acquire_slot(overflow_budget);
        EXPECT_EQ(exhausted_slot.buffer_pointer, nullptr);

        chunk_pool.return_slot(heap_slot);
        EXPECT_EQ(heap_slot.buffer_pointer, nullptr);
        EXPECT_EQ(arena.current_heap_overflow_bytes(), 0u);
    }

    /**
     * @brief Verify StrictSequenceBuffer rejects malformed chunks and deduplicates matching chunk indices.
     */
    TEST(CoreReassemblySuite, StrictSequenceBufferMalformedAndDuplicateChunkHandling)
    {
        StrictSequenceBuffer buffer(16);
        NodeIdentifier const source_identifier{10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120, 130, 140, 150, 160};
        uint64_t const sequence_number = 101;

        StrictPendingChunk zero_total_chunk;
        zero_total_chunk.chunk_index = 0;
        zero_total_chunk.total_chunks = 0;
        EXPECT_EQ(buffer.buffer_chunk(source_identifier, sequence_number, std::move(zero_total_chunk)), StrictBufferResult::INCONSISTENT_SEQUENCE);

        StrictPendingChunk out_of_bounds_chunk;
        out_of_bounds_chunk.chunk_index = 5;
        out_of_bounds_chunk.total_chunks = 3;
        EXPECT_EQ(buffer.buffer_chunk(source_identifier, sequence_number, std::move(out_of_bounds_chunk)), StrictBufferResult::INCONSISTENT_SEQUENCE);

        StrictPendingChunk valid_chunk_one;
        valid_chunk_one.chunk_index = 1;
        valid_chunk_one.total_chunks = 3;
        EXPECT_EQ(buffer.buffer_chunk(source_identifier, sequence_number, std::move(valid_chunk_one)), StrictBufferResult::BUFFERED_WITH_BACKPRESSURE);

        StrictPendingChunk duplicate_chunk_one;
        duplicate_chunk_one.chunk_index = 1;
        duplicate_chunk_one.total_chunks = 3;
        EXPECT_EQ(buffer.buffer_chunk(source_identifier, sequence_number, std::move(duplicate_chunk_one)), StrictBufferResult::BUFFERED);

        StrictPendingChunk valid_chunk_two;
        valid_chunk_two.chunk_index = 2;
        valid_chunk_two.total_chunks = 3;
        EXPECT_EQ(buffer.buffer_chunk(source_identifier, sequence_number, std::move(valid_chunk_two)), StrictBufferResult::BUFFERED_WITH_BACKPRESSURE);

        std::vector<StrictPendingChunk> extracted = buffer.take_sequence(source_identifier, sequence_number);
        ASSERT_EQ(extracted.size(), 2u);
        EXPECT_EQ(extracted[0].chunk_index, 1u);
        EXPECT_EQ(extracted[1].chunk_index, 2u);
    }

    /**
     * @brief Verify StrictSequenceBuffer rejects sequence zero and empty source identifiers.
     */
    TEST(CoreReassemblySuite, StrictSequenceBufferZeroSequenceAndEmptyIdentifierProtection)
    {
        StrictSequenceBuffer sequence_buffer(16);
        NodeIdentifier const empty_identifier{};
        NodeIdentifier const valid_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

        auto make_test_chunk = []()
        {
            StrictPendingChunk test_chunk;
            test_chunk.chunk_index = 1;
            test_chunk.total_chunks = 2;
            return test_chunk;
        };

        EXPECT_EQ(sequence_buffer.buffer_chunk(empty_identifier, 0, make_test_chunk()), StrictBufferResult::INCONSISTENT_SEQUENCE);
        EXPECT_EQ(sequence_buffer.buffer_chunk(valid_identifier, 0, make_test_chunk()), StrictBufferResult::INCONSISTENT_SEQUENCE);
        EXPECT_EQ(sequence_buffer.buffer_chunk(empty_identifier, 42, make_test_chunk()), StrictBufferResult::INCONSISTENT_SEQUENCE);
        EXPECT_EQ(sequence_buffer.sequence_count(), 0u);

        sequence_buffer.purge_sequence(empty_identifier, 0);
        sequence_buffer.purge_sequence(valid_identifier, 0);
        sequence_buffer.purge_sequence(empty_identifier, 42);

        EXPECT_TRUE(sequence_buffer.take_sequence(empty_identifier, 0).empty());
        EXPECT_TRUE(sequence_buffer.take_sequence(valid_identifier, 0).empty());
        EXPECT_TRUE(sequence_buffer.take_sequence(empty_identifier, 42).empty());

        sequence_buffer.purge_by_source_identifier(empty_identifier);
        EXPECT_EQ(sequence_buffer.sequence_count(), 0u);
    }

    namespace
    {
        /**
         * @brief Owned copy of one delivered assembled message buffer captured by RecordingInboundObserver.
         */
        struct CapturedAssembledMessage
        {
            /**
             * @brief Captured topic subject string.
             */
            std::string subject{};

            /**
             * @brief Captured assembled payload byte array.
             */
            std::vector<uint8_t> payload{};
        };

        /**
         * @brief Deterministic mock MeshCoreInboundObserver recording protocol engine events in single-threaded core tests.
         */
        class RecordingInboundObserver final : public MeshCoreInboundObserver
        {
        public:
            /**
             * @brief Flag controlling whether handshake is reported as completed.
             */
            bool handshake_completed{false};

            /**
             * @brief Flag enabling strict passing mode reporting.
             */
            bool strict_passing_active{false};

            /**
             * @brief Flag controlling whether strict subject is permitted on at least one peer.
             */
            bool strict_subject_allowed{true};

            /**
             * @brief Flag controlling whether inbound delivery capacity is available.
             */
            bool delivery_capacity_available{true};

            /**
             * @brief Flag indicating whether relay targets should be reported.
             */
            bool has_relay_targets{false};

            /**
             * @brief Configured incoming subject filter action for test scenarios.
             */
            IncomingSubjectFilterAction filter_action{IncomingSubjectFilterAction::ALLOW};

            /**
             * @brief Count of protocol violation callbacks triggered.
             */
            std::size_t violation_count{0};

            /**
             * @brief Count of backpressure pause requests triggered.
             */
            std::size_t pause_count{0};

            /**
             * @brief Captured decoded handshakes.
             */
            std::vector<DecodedHandshakeFrame> handshakes{};

            /**
             * @brief Sequence numbers relayed during primary or strict-buffered emission.
             */
            std::vector<std::pair<uint32_t, bool>> relayed_chunks{};

            /**
             * @brief Retained backing slots holding assembled payloads during test execution.
             */
            std::vector<SlotDescriptor> retained_slots{};

            /**
             * @brief Scratch subject string keeping the leased subject view valid during callback execution.
             */
            std::string leased_subject_scratch{};

            /**
             * @brief Fully assembled inbound messages captured by the protocol engine.
             */
            std::vector<CapturedAssembledMessage> assembled_messages{};

            /**
             * @brief Build a lease callback retaining slot ownership inside this observer.
             * @returns SlotBufferLeaseCallback adapter for InboundProtocolEngine calls.
             */
            [[nodiscard]] SlotBufferLeaseCallback create_lease_callback()
            {
                return [this](AssembledSlotMessage &&slot_message) -> AssembledMessageBuffer
                {
                    this->leased_subject_scratch.assign(slot_message.subject_view());
                    uint8_t const *const payload_pointer = (slot_message.payload_slot.is_valid() ? slot_message.payload_slot.buffer_pointer() : nullptr);
                    this->retained_slots.push_back(std::move(slot_message.payload_slot));

                    AssembledMessageBuffer leased_buffer;
                    leased_buffer.subject = std::string_view(this->leased_subject_scratch);
                    leased_buffer.payload_buffer.data = const_cast<uint8_t *>(payload_pointer);
                    leased_buffer.payload_size = slot_message.payload_size;
                    leased_buffer.source_node_identifier = slot_message.source_node_identifier;
                    leased_buffer.timestamp_milliseconds = slot_message.timestamp_milliseconds;
                    return leased_buffer;
                };
            }

            void on_protocol_violation() override
            {
                ++this->violation_count;
            }

            [[nodiscard]] bool is_handshake_completed() const override
            {
                return this->handshake_completed;
            }

            [[nodiscard]] bool on_handshake_frame(DecodedHandshakeFrame const &handshake_frame) override
            {
                this->handshakes.push_back(handshake_frame);
                this->handshake_completed = true;
                return true;
            }

            [[nodiscard]] bool is_sequence_dropped_on_session(NodeIdentifier const & /* source */, uint64_t const /* sequence_number */) const override
            {
                return false;
            }

            [[nodiscard]] IncomingSubjectFilterAction evaluate_incoming_subject_filter(NodeIdentifier const & /* source */, uint64_t const /* sequence_number */, std::optional<std::string_view> const /* subject */, uint32_t const /* chunk_index */) override
            {
                return this->filter_action;
            }

            [[nodiscard]] bool is_strict_passing_active() const override
            {
                return this->strict_passing_active;
            }

            [[nodiscard]] bool is_strict_subject_allowed_on_any_peer(NodeIdentifier const & /* source */, std::string_view const /* subject */, EndpointIdentifier const /* ingress_endpoint */) const override
            {
                return this->strict_subject_allowed;
            }

            [[nodiscard]] bool on_relay_data_frame(DecodedDataFrame const &data_frame, EndpointIdentifier const /* ingress_endpoint */, TransportHandle const /* ingress_handle */, bool const is_strict_buffered_release, std::string_view const /* resolved_subject */) override
            {
                this->relayed_chunks.emplace_back(data_frame.chunk_index, is_strict_buffered_release);
                return this->has_relay_targets;
            }

            void on_backpressure_pause_requested(TransportHandle const /* stream_handle */) override
            {
                ++this->pause_count;
            }

            [[nodiscard]] bool has_inbound_delivery_capacity() const override
            {
                return this->delivery_capacity_available;
            }

            void on_message_assembled(AssembledMessageBuffer &&assembled_buffer) override
            {
                CapturedAssembledMessage captured;
                captured.subject = std::string(assembled_buffer.subject);
                if ((assembled_buffer.payload_buffer.data != nullptr) && (assembled_buffer.payload_size > 0U))
                    captured.payload.assign(assembled_buffer.payload_buffer.data, (assembled_buffer.payload_buffer.data + assembled_buffer.payload_size));
                this->assembled_messages.push_back(std::move(captured));
            }
        };
    } // namespace

    /**
     * @brief Verify InboundProtocolEngine ingests fragmented handshake frames and maintains drop/dedup caches cleanly.
     */
    TEST(CoreReassemblySuite, InboundProtocolEngineStreamHandshakeAndCacheMaintenance)
    {
        MemoryArena arena((2 * 1024 * 1024), 4096, 65536);
        InboundProtocolConfiguration protocol_configuration;
        protocol_configuration.maximum_message_size_bytes = 65536;
        InboundProtocolEngine engine(arena, protocol_configuration);
        RecordingInboundObserver observer;
        SlotBufferLeaseCallback const lease_callback = observer.create_lease_callback();

        auto const now = std::chrono::steady_clock::now();
        NodeIdentifier const peer_identifier = {0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0, 0xC0, 0xD0, 0xE0, 0xF0, 0x01};

        MeshCoreConfiguration sender_configuration;
        sender_configuration.arena_size_bytes = (512U * 1024U);
        sender_configuration.arena_slot_size_bytes = 4096U;
        sender_configuration.wire_headroom_bytes = 16U;
        MeshCore sender_core(sender_configuration);
        sender_core.set_local_node_identifier(peer_identifier);

        std::size_t const handshake_length = sender_core.encode_handshake_into(nullptr, 0U, 29000U);
        ASSERT_GT(handshake_length, 0U);

        std::vector<uint8_t> combined_wire(handshake_length, 0U);
        ASSERT_EQ(sender_core.encode_handshake_into(combined_wire.data(), combined_wire.size(), 29000U), handshake_length);

        TransportHandle const stream_handle{0x6101};
        std::size_t cursor = 0;
        while (cursor < combined_wire.size())
        {
            std::size_t const step = std::min<std::size_t>(5, (combined_wire.size() - cursor));
            ASSERT_TRUE(engine.ingest_stream_bytes(stream_handle, (combined_wire.data() + cursor), step, 65536, EndpointIdentifier{1}, now, observer, lease_callback));
            cursor += step;
        }

        EXPECT_EQ(observer.violation_count, 0u);
        ASSERT_EQ(observer.handshakes.size(), 1u);
        EXPECT_TRUE(observer.handshakes[0].is_supported_protocol_version);
        EXPECT_EQ(observer.handshakes[0].listen_port, 29000u);

        // Verify drop and deduplication query helpers on InboundProtocolEngine
        EXPECT_FALSE(engine.is_sequence_dropped(peer_identifier, 99ULL));
        engine.record_dropped_sequence(peer_identifier, 99ULL);
        EXPECT_TRUE(engine.is_sequence_dropped(peer_identifier, 99ULL));

        EXPECT_FALSE(engine.check_and_mark_deduplication(peer_identifier, 123ULL, 0));
        EXPECT_TRUE(engine.check_and_mark_deduplication(peer_identifier, 123ULL, 0));
    }

    /**
     * @brief Verify InboundProtocolEngine rejects malformed protobufs and unsupported protocol versions while enforcing multi-chunk reassembly and strict buffering.
     */
    TEST(CoreReassemblySuite, InboundProtocolEngineValidationReassemblyAndStrictBuffering)
    {
        MemoryArena arena((2 * 1024 * 1024), 1024, 65536);
        InboundProtocolConfiguration protocol_configuration;
        protocol_configuration.maximum_message_size_bytes = 65536;
        InboundProtocolEngine engine(arena, protocol_configuration);
        RecordingInboundObserver observer;
        SlotBufferLeaseCallback const lease_callback = observer.create_lease_callback();

        auto const now = std::chrono::steady_clock::now();
        TransportHandle const session_handle{0x6201};

        // Malformed protobuf triggers protocol violation
        uint8_t const invalid_protobuf[] = {0xFF, 0xFF, 0xFF};
        EXPECT_FALSE(engine.process_raw_frame(session_handle, EndpointIdentifier{2}, invalid_protobuf, sizeof(invalid_protobuf), invalid_protobuf, sizeof(invalid_protobuf), 0, now, observer, lease_callback));
        EXPECT_EQ(observer.violation_count, 1u);

        // Unsupported handshake protocol version sets is_supported_protocol_version = false
        std::vector<uint8_t> unsupported_bytes = {0x12U, 0x10U};
        unsupported_bytes.insert(unsupported_bytes.end(), CORE_TEST_NODE_IDENTIFIER.begin(), CORE_TEST_NODE_IDENTIFIER.end());
        unsupported_bytes.insert(unsupported_bytes.end(), {0x1AU, 0x02U, 0x08U, 0x00U});
        EXPECT_TRUE(engine.process_raw_frame(session_handle, EndpointIdentifier{2}, unsupported_bytes.data(), unsupported_bytes.size(), unsupported_bytes.data(), unsupported_bytes.size(), 0, now, observer, lease_callback));
        ASSERT_EQ(observer.handshakes.size(), 1u);
        EXPECT_FALSE(observer.handshakes[0].is_supported_protocol_version);

        // Enable strict passing mode and arrive continuation chunk 1 before chunk 0
        observer.strict_passing_active = true;
        observer.strict_subject_allowed = true;
        observer.has_relay_targets = true;

        MeshCoreConfiguration sender_configuration;
        sender_configuration.arena_size_bytes = (256U * 1024U);
        sender_configuration.arena_slot_size_bytes = 1024U;
        sender_configuration.wire_headroom_bytes = 16U;
        MeshCore sender_core(sender_configuration);
        sender_core.set_local_node_identifier(CORE_TEST_NODE_IDENTIFIER);

        std::vector<uint8_t> const payload(1500, 0x3C);
        std::optional<OutboundChunkPlan> const plan = sender_core.calculate_outbound_plan("core/strict/reassembly", payload.size(), ReliabilityMode::RELIABLE);
        ASSERT_TRUE(plan.has_value());
        ASSERT_GE(plan->total_chunks, 2U);

        std::vector<std::vector<uint8_t>> sliced;
        std::size_t payload_offset = 0U;
        for (uint32_t chunk_index = 0U; chunk_index < plan->total_chunks; ++chunk_index)
        {
            uint32_t const capacity = ((chunk_index == 0U) ? plan->chunk_zero_capacity : plan->continuation_capacity);
            std::size_t const slice_length = std::min<std::size_t>((payload.size() - payload_offset), static_cast<std::size_t>(capacity));
            std::string_view const subject = ((chunk_index == 0U) ? std::string_view("core/strict/reassembly") : std::string_view{});
            std::size_t const wire_length = sender_core.encode_data_chunk_into(subject, 123ULL, chunk_index, plan->total_chunks, ReliabilityMode::RELIABLE, 2000LL, (payload.data() + payload_offset), slice_length, nullptr, 0U);
            ASSERT_GT(wire_length, 0U);
            std::vector<uint8_t> frame_bytes(wire_length, 0U);
            ASSERT_EQ(sender_core.encode_data_chunk_into(subject, 123ULL, chunk_index, plan->total_chunks, ReliabilityMode::RELIABLE, 2000LL, (payload.data() + payload_offset), slice_length, frame_bytes.data(), frame_bytes.size()), wire_length);
            sliced.push_back(std::move(frame_bytes));
            payload_offset += slice_length;
        }

        // Deliver continuation chunks first so strict buffering stores them
        for (std::size_t index = 1; index < sliced.size(); ++index)
            ASSERT_TRUE(engine.ingest_stream_bytes(session_handle, sliced[index].data(), sliced[index].size(), 65536, EndpointIdentifier{2}, now, observer, lease_callback));
        EXPECT_TRUE(observer.assembled_messages.empty());
        EXPECT_EQ(engine.strict_pending_sequence_count(), 1u);

        // Deliver chunk 0 -> releases strict buffered continuation chunks and completes full message reassembly
        ASSERT_TRUE(engine.ingest_stream_bytes(session_handle, sliced[0].data(), sliced[0].size(), 65536, EndpointIdentifier{2}, now, observer, lease_callback));

        EXPECT_EQ(engine.strict_pending_sequence_count(), 0u);
        ASSERT_EQ(observer.assembled_messages.size(), 1u);
        EXPECT_EQ(observer.assembled_messages[0].subject, "core/strict/reassembly");
        EXPECT_EQ(observer.assembled_messages[0].payload, payload);

        // Verify strict-buffered release callbacks fired after chunk 0
        std::size_t buffered_release_count = 0;
        for (auto const &relay_entry : observer.relayed_chunks)
            if (relay_entry.second)
                ++buffered_release_count;
        EXPECT_EQ(buffered_release_count, (sliced.size() - 1));
    }

    /**
     * @brief Verify ReassemblyChunkPool aligns small slots below the datagram MTU and enforces configured slot counts.
     */
    TEST(CoreReassemblySuite, ReassemblyChunkPoolMtuBoundaryAndConfiguredSlotCounts)
    {
        EXPECT_EQ(SMALL_CHUNK_SLOT_SIZE_BYTES, MAXIMUM_SUBJECT_LENGTH);
        EXPECT_LT(SMALL_CHUNK_SLOT_SIZE_BYTES, wire_codec::TARGET_DATAGRAM_MAXIMUM_TRANSMISSION_UNIT);

        MemoryArena zero_overflow_arena(4096U, 4096U, 0U);
        constexpr std::size_t CONFIGURED_SMALL_SLOTS = 2U;
        constexpr std::size_t CONFIGURED_LARGE_SLOTS = 3U;
        ReassemblyChunkPool chunk_pool(zero_overflow_arena, DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES, CONFIGURED_SMALL_SLOTS, CONFIGURED_LARGE_SLOTS);
        EXPECT_EQ(chunk_pool.small_slot_count(), CONFIGURED_SMALL_SLOTS);
        EXPECT_EQ(chunk_pool.large_slot_count(), CONFIGURED_LARGE_SLOTS);
        EXPECT_EQ(chunk_pool.small_slot_size_bytes(), SMALL_CHUNK_SLOT_SIZE_BYTES);
        EXPECT_EQ(chunk_pool.large_slot_size_bytes(), DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES);

        ChunkSlot boundary_small_one = chunk_pool.acquire_slot(SMALL_CHUNK_SLOT_SIZE_BYTES);
        ChunkSlot boundary_small_two = chunk_pool.acquire_slot(SMALL_CHUNK_SLOT_SIZE_BYTES);
        ASSERT_NE(boundary_small_one.buffer_pointer, nullptr);
        ASSERT_NE(boundary_small_two.buffer_pointer, nullptr);
        EXPECT_FALSE(boundary_small_one.is_large_pool);
        EXPECT_FALSE(boundary_small_two.is_large_pool);

        // Chunks strictly larger than SMALL_CHUNK_SLOT_SIZE_BYTES (1136 B) go directly to the large pool.
        ChunkSlot above_mtu_large = chunk_pool.acquire_slot((SMALL_CHUNK_SLOT_SIZE_BYTES + 1U));
        ASSERT_NE(above_mtu_large.buffer_pointer, nullptr);
        EXPECT_TRUE(above_mtu_large.is_large_pool);

        // Once small pool is saturated, small chunks spill into remaining large pool slots until exhausted.
        ChunkSlot spill_slot_one = chunk_pool.acquire_slot(128U);
        ChunkSlot spill_slot_two = chunk_pool.acquire_slot(128U);
        ASSERT_NE(spill_slot_one.buffer_pointer, nullptr);
        ASSERT_NE(spill_slot_two.buffer_pointer, nullptr);
        EXPECT_TRUE(spill_slot_one.is_large_pool);
        EXPECT_TRUE(spill_slot_two.is_large_pool);

        ChunkSlot exhausted_slot = chunk_pool.acquire_slot(128U);
        EXPECT_EQ(exhausted_slot.buffer_pointer, nullptr);

        chunk_pool.return_slot(boundary_small_one);
        chunk_pool.return_slot(boundary_small_two);
        chunk_pool.return_slot(above_mtu_large);
        chunk_pool.return_slot(spill_slot_one);
        chunk_pool.return_slot(spill_slot_two);
    }

    /**
     * @brief Verify fixed-budget ReassemblyManager preallocates overflow chunks and caps exceeding sequences while dynamic mode grows.
     */
    TEST(CoreReassemblySuite, ReassemblyManagerPreallocationAndDynamicChunkGrowthBehavior)
    {
        constexpr std::size_t SLOT_BYTES = 2048U;
        constexpr std::size_t MAX_MESSAGE_BYTES = 150000U;
        constexpr uint32_t POOL_CAPACITY = 4U;

        // 1. Fixed-budget mode (maximum_heap_overflow_bytes == 0) preallocates chunk slots and rejects oversized chunk counts.
        MemoryArena fixed_arena((8U * SLOT_BYTES), SLOT_BYTES, 0U);
        ReassemblyManager fixed_manager(fixed_arena, 64U, 100U, 1000U, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, POOL_CAPACITY, MAX_MESSAGE_BYTES, nullptr, 16U, 128U);

        ReassemblyContext *const probe_context = fixed_manager.context_pool().acquire_raw();
        ASSERT_NE(probe_context, nullptr);
        std::size_t const preallocated_capacity = probe_context->overflow_chunk_capacity();
        fixed_manager.context_pool().release_raw(probe_context);
        ASSERT_GT(preallocated_capacity, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY);

        constexpr uint32_t WITHIN_BUDGET_CHUNKS = 70U;
        ASSERT_LE(WITHIN_BUDGET_CHUNKS, static_cast<uint32_t>(preallocated_capacity));
        std::vector<uint8_t> const small_piece = {0x42U, 0x24U};
        bool accepted = false;
        auto const now = std::chrono::steady_clock::now();

        for (uint32_t chunk_index = 0U; chunk_index < (WITHIN_BUDGET_CHUNKS - 1U); ++chunk_index)
        {
            std::optional<std::string_view> const subject = ((chunk_index == 0U) ? std::optional<std::string_view>("fixed/preallocated") : std::nullopt);
            EXPECT_FALSE(fixed_manager.process_chunk_into_slot(CORE_TEST_NODE_IDENTIFIER, 501ULL, chunk_index, WITHIN_BUDGET_CHUNKS, small_piece.data(), small_piece.size(), subject, ReliabilityMode::RELIABLE, 1000LL, TransportHandle::INVALID, accepted, now).has_value());
            EXPECT_TRUE(accepted);
        }
        std::optional<AssembledSlotMessage> fixed_completed = fixed_manager.process_chunk_into_slot(CORE_TEST_NODE_IDENTIFIER, 501ULL, (WITHIN_BUDGET_CHUNKS - 1U), WITHIN_BUDGET_CHUNKS, small_piece.data(), small_piece.size(), std::nullopt, ReliabilityMode::RELIABLE, 1000LL, TransportHandle::INVALID, accepted, now);
        ASSERT_TRUE(fixed_completed.has_value());
        EXPECT_EQ(fixed_completed->subject_view(), "fixed/preallocated");
        EXPECT_EQ(fixed_completed->payload_size, (WITHIN_BUDGET_CHUNKS * small_piece.size()));
        fixed_completed.reset();

        uint32_t const exceeding_chunks = static_cast<uint32_t>((preallocated_capacity + 10U));
        ASSERT_LE(exceeding_chunks, MAXIMUM_CHUNKS_PER_SEQUENCE);
        EXPECT_FALSE(fixed_manager.process_chunk_into_slot(CORE_TEST_NODE_IDENTIFIER, 502ULL, 0U, exceeding_chunks, small_piece.data(), small_piece.size(), std::optional<std::string_view>("fixed/exceed"), ReliabilityMode::RELIABLE, 1000LL, TransportHandle::INVALID, accepted, now).has_value());
        EXPECT_FALSE(accepted);

        ReassemblyContext *const post_context = fixed_manager.context_pool().acquire_raw();
        ASSERT_NE(post_context, nullptr);
        EXPECT_EQ(post_context->overflow_chunk_capacity(), preallocated_capacity);
        fixed_manager.context_pool().release_raw(post_context);

        // 2. Native dynamic mode (maximum_heap_overflow_bytes > 0) dynamically grows beyond 64 chunks when needed.
        MemoryArena dynamic_arena((8U * SLOT_BYTES), SLOT_BYTES, (1024U * 1024U));
        ReassemblyManager dynamic_manager(dynamic_arena, 64U, 100U, 1000U, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, POOL_CAPACITY, MAX_MESSAGE_BYTES, nullptr, 16U, 128U);
        constexpr uint32_t DYNAMIC_CHUNKS = 140U;
        for (uint32_t chunk_index = 0U; chunk_index < (DYNAMIC_CHUNKS - 1U); ++chunk_index)
        {
            std::optional<std::string_view> const subject = ((chunk_index == 0U) ? std::optional<std::string_view>("dynamic/grown") : std::nullopt);
            EXPECT_FALSE(dynamic_manager.process_chunk_into_slot(CORE_TEST_NODE_IDENTIFIER, 601ULL, chunk_index, DYNAMIC_CHUNKS, small_piece.data(), small_piece.size(), subject, ReliabilityMode::RELIABLE, 1000LL, TransportHandle::INVALID, accepted, now).has_value());
            EXPECT_TRUE(accepted);
        }
        std::optional<AssembledSlotMessage> dynamic_completed = dynamic_manager.process_chunk_into_slot(CORE_TEST_NODE_IDENTIFIER, 601ULL, (DYNAMIC_CHUNKS - 1U), DYNAMIC_CHUNKS, small_piece.data(), small_piece.size(), std::nullopt, ReliabilityMode::RELIABLE, 1000LL, TransportHandle::INVALID, accepted, now);
        ASSERT_TRUE(dynamic_completed.has_value());
        EXPECT_EQ(dynamic_completed->subject_view(), "dynamic/grown");
        EXPECT_EQ(dynamic_completed->payload_size, (DYNAMIC_CHUNKS * small_piece.size()));
        dynamic_completed.reset();

        // 3. Large-slot fixed-budget arena also derives capacity for single-slot UNRELIABLE datagram chunks.
        constexpr std::size_t LARGE_SINGLE_SLOT_BYTES = 100000U;
        MemoryArena large_slot_fixed_arena(LARGE_SINGLE_SLOT_BYTES, LARGE_SINGLE_SLOT_BYTES, 0U);
        ReassemblyManager large_slot_manager(large_slot_fixed_arena, 64U, 100U, 1000U, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, 2U, LARGE_SINGLE_SLOT_BYTES, nullptr, 128U, 4U);

        ReassemblyContext *const large_slot_probe = large_slot_manager.context_pool().acquire_raw();
        ASSERT_NE(large_slot_probe, nullptr);
        std::size_t const large_slot_preallocated_capacity = large_slot_probe->overflow_chunk_capacity();
        large_slot_manager.context_pool().release_raw(large_slot_probe);
        EXPECT_GE(large_slot_preallocated_capacity, 80U);

        constexpr uint32_t UNRELIABLE_LARGE_SLOT_CHUNKS = 80U;
        for (uint32_t chunk_index = 0U; chunk_index < (UNRELIABLE_LARGE_SLOT_CHUNKS - 1U); ++chunk_index)
        {
            std::optional<std::string_view> const subject = ((chunk_index == 0U) ? std::optional<std::string_view>("fixed/unreliable_large_slot") : std::nullopt);
            EXPECT_FALSE(large_slot_manager.process_chunk_into_slot(CORE_TEST_NODE_IDENTIFIER, 701ULL, chunk_index, UNRELIABLE_LARGE_SLOT_CHUNKS, small_piece.data(), small_piece.size(), subject, ReliabilityMode::UNRELIABLE, 1000LL, TransportHandle::INVALID, accepted, now).has_value());
            EXPECT_TRUE(accepted);
        }
        std::optional<AssembledSlotMessage> unreliable_completed = large_slot_manager.process_chunk_into_slot(CORE_TEST_NODE_IDENTIFIER, 701ULL, (UNRELIABLE_LARGE_SLOT_CHUNKS - 1U), UNRELIABLE_LARGE_SLOT_CHUNKS, small_piece.data(), small_piece.size(), std::nullopt, ReliabilityMode::UNRELIABLE, 1000LL, TransportHandle::INVALID, accepted, now);
        ASSERT_TRUE(unreliable_completed.has_value());
        EXPECT_EQ(unreliable_completed->subject_view(), "fixed/unreliable_large_slot");
        EXPECT_EQ(unreliable_completed->payload_size, (UNRELIABLE_LARGE_SLOT_CHUNKS * small_piece.size()));
    }
} // namespace sss::communication::core
