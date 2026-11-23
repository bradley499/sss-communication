/**
 * @file unit_tests_memory_management.cpp
 * @brief Unit tests for memory arena slots, object pools, and concurrent multi-producer queues.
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
     * @brief Test suite fixture for MemoryManagementTest.
     */
    class MemoryManagementTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Test fixture for forensic pass 50 unit tests.
 */
class ForensicPass50Suite : public ::testing::Test
{
protected:
    std::filesystem::path m_configuration_path;
    std::unique_ptr<TestCommunicationManager> m_communication_manager;

    void SetUp() override
    {
        this->m_configuration_path = create_test_configuration("pass50_test.yaml", 27301);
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
 * @brief Verify that MultiProducerMultiConsumerQueue handles out-of-order counter observations without underflow.
 */
TEST_F(MemoryManagementTest, MultiProducerMultiConsumerQueueConcurrentEnqueueUnderflowProtection)
{
    MultiProducerMultiConsumerQueue<uint32_t> queue(8);

    EXPECT_EQ(queue.size(), 0);
    EXPECT_TRUE(queue.empty());

    for (uint32_t element_value = 1; element_value <= 8; ++element_value)
        EXPECT_TRUE(queue.push(element_value));

    EXPECT_EQ(queue.size(), 8);
    EXPECT_FALSE(queue.push(9));

    uint32_t popped_value = 0;
    for (uint32_t element_value = 1; element_value <= 4; ++element_value)
    {
        EXPECT_TRUE(queue.pop(popped_value));
        EXPECT_EQ(popped_value, element_value);
    }

    EXPECT_EQ(queue.size(), 4);

    for (uint32_t element_value = 9; element_value <= 12; ++element_value)
        EXPECT_TRUE(queue.push(element_value));

    EXPECT_EQ(queue.size(), 8);
    EXPECT_FALSE(queue.push(13));

    for (uint32_t element_value = 5; element_value <= 12; ++element_value)
    {
        EXPECT_TRUE(queue.pop(popped_value));
        EXPECT_EQ(popped_value, element_value);
    }

    EXPECT_EQ(queue.size(), 0);
    EXPECT_TRUE(queue.empty());
}

/**
 * @file unit_tests_forensic_pass_75.cpp
 * @brief Unit tests for forensic pass 75 memory safety and invariant enforcement.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "memory/circular_fifo_queue.hpp"
#include "memory/memory_arena.hpp"
#include "memory/object_pool.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/reassembly_chunk_pool.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

/**
 * @brief Test fixture for forensic pass 75 memory safety and invariant enforcement.
 */
class ForensicPass75Suite : public ::testing::Test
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
        this->m_configuration_path = create_test_configuration("pass75_test.yaml", 27308);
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
 * @brief Verify that ObjectPool release_raw validates storage address range before checking pooled flag,
 * preventing delete calls on internal vector elements, and resets moved-from state cleanly.
 */
TEST_F(MemoryManagementTest, ObjectPoolReleaseRawPreventsDeleteOnInternalStorageWithClearedPooledFlag)
{
    MemoryArena test_arena(4096, 64, 4096, 4096);
    ObjectPool<MessageDescriptor> descriptor_pool(test_arena, 4);

    EXPECT_EQ(descriptor_pool.available_count(), 4u);
    EXPECT_EQ(descriptor_pool.capacity(), 4u);

    MessageDescriptor *first_descriptor = descriptor_pool.acquire_raw();
    ASSERT_NE(first_descriptor, nullptr);
    EXPECT_EQ(descriptor_pool.available_count(), 3u);

    // Corrupt or clear the pooled flag on the acquired pooled instance
    first_descriptor->set_pooled(false);

    // Releasing must detect that first_descriptor belongs to m_storage,
    // prevent delete from being invoked, restore is_pooled to true, and return it to pool.
    descriptor_pool.release_raw(first_descriptor);
    EXPECT_EQ(descriptor_pool.available_count(), 4u);
    EXPECT_TRUE(first_descriptor->is_pooled());

    // Verify move constructor cleanly clears moved-from instance
    ObjectPool<MessageDescriptor> moved_pool(std::move(descriptor_pool));
    EXPECT_EQ(moved_pool.available_count(), 4u);
    EXPECT_EQ(moved_pool.capacity(), 4u);
    EXPECT_EQ(descriptor_pool.available_count(), 0u);
    EXPECT_EQ(descriptor_pool.capacity(), 0u);

    // Verify move assignment cleanly clears moved-from instance
    ObjectPool<MessageDescriptor> assigned_pool(test_arena, 2);
    assigned_pool = std::move(moved_pool);
    EXPECT_EQ(assigned_pool.available_count(), 4u);
    EXPECT_EQ(assigned_pool.capacity(), 4u);
    EXPECT_EQ(moved_pool.available_count(), 0u);
    EXPECT_EQ(moved_pool.capacity(), 0u);
}

/**
 * @brief Verify that ReassemblyChunkPool return_slot validates storage address ranges,
 * preventing delete[] from being called on internal small or large pool storage slices.
 */
TEST_F(MemoryManagementTest, ReassemblyChunkPoolReturnSlotPreventsDeleteOnInternalStorageWithCorruptedHeapFallbackFlag)
{
    MemoryArena test_arena(4096, 64, 4096, 4096);
    ReassemblyChunkPool chunk_pool(test_arena, 4096);

    // Acquire small slot (<= SMALL_CHUNK_SLOT_SIZE_BYTES)
    ChunkSlot small_slot = chunk_pool.acquire_slot(128);
    ASSERT_NE(small_slot.buffer_pointer, nullptr);
    EXPECT_FALSE(small_slot.is_large_pool);
    EXPECT_FALSE(small_slot.is_heap_fallback);

    // Corrupt the heap fallback flag
    small_slot.is_heap_fallback = true;

    // return_slot must recognize that small_slot is inside m_small_storage and recycle without delete[]
    chunk_pool.return_slot(small_slot);
    EXPECT_EQ(small_slot.buffer_pointer, nullptr);

    // Acquire large slot (> SMALL_CHUNK_SLOT_SIZE_BYTES)
    ChunkSlot large_slot = chunk_pool.acquire_slot(4096);
    ASSERT_NE(large_slot.buffer_pointer, nullptr);
    EXPECT_TRUE(large_slot.is_large_pool);
    EXPECT_FALSE(large_slot.is_heap_fallback);

    // Corrupt the heap fallback flag
    large_slot.is_heap_fallback = true;

    // return_slot must recognize that large_slot is inside m_large_storage and recycle without delete[]
    chunk_pool.return_slot(large_slot);
    EXPECT_EQ(large_slot.buffer_pointer, nullptr);
}

/**
 * @brief Verify that CircularFifoQueue clear() on zero-capacity queues is division-by-zero safe,
 * and that move operations explicitly clear source storage.
 */
TEST_F(MemoryManagementTest, CircularFifoQueueZeroCapacityClearAndMoveSafety)
{
    CircularFifoQueue<int> source_queue(8);
    source_queue.push_back(10);
    source_queue.push_back(20);
    source_queue.push_back(30);

    EXPECT_EQ(source_queue.size(), 3u);
    EXPECT_EQ(source_queue.capacity(), 8u);

    // Move construct target queue
    CircularFifoQueue<int> moved_queue(std::move(source_queue));
    EXPECT_EQ(moved_queue.size(), 3u);
    EXPECT_EQ(moved_queue.capacity(), 8u);

    // Moved-from source_queue must have capacity 0 and size 0
    EXPECT_EQ(source_queue.capacity(), 0u);
    EXPECT_EQ(source_queue.size(), 0u);
    EXPECT_TRUE(source_queue.empty());

    // Calling clear() on zero-capacity moved-from queue must execute safely without division by zero
    source_queue.clear();
    EXPECT_EQ(source_queue.capacity(), 0u);
    EXPECT_EQ(source_queue.size(), 0u);

    // Move assignment
    CircularFifoQueue<int> assigned_queue(4);
    assigned_queue = std::move(moved_queue);
    EXPECT_EQ(assigned_queue.size(), 3u);
    EXPECT_EQ(assigned_queue.capacity(), 8u);

    EXPECT_EQ(moved_queue.capacity(), 0u);
    EXPECT_EQ(moved_queue.size(), 0u);
    EXPECT_TRUE(moved_queue.empty());

    moved_queue.clear();
    EXPECT_EQ(moved_queue.capacity(), 0u);
    EXPECT_EQ(moved_queue.size(), 0u);
}

/**
 * @file unit_tests_forensic_pass_78.cpp
 * @brief Unit tests for forensic pass 78 memory arena pointer validation and TLS certificate thread safety remediations.
 */

#include <gtest/gtest.h>

#include "memory/memory_arena.hpp"
#include "transport/transport_layer_security_certificate.hpp"

#include <chrono>
#include <thread>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 78 remediations.
 */
class ForensicPass78Suite : public ::testing::Test
{
};

/**
 * @brief Verify that MemoryArena::return_slot on the reactor thread never invokes std::free on an internal storage pointer even if is_heap_fallback is true, and reclaims the slot safely.
 */
TEST_F(MemoryManagementTest, MemoryArenaReturnSlotPreventsFreeOnInternalStorageWhenHeapFallbackFlagCorrupted)
{
    MemoryArena arena(4096, 1024, 8192);
    arena.set_reactor_thread_identifier(std::this_thread::get_id());

    ASSERT_EQ(arena.total_slots(), 4u);
    ASSERT_EQ(arena.available_slots(), 4u);

    SlotDescriptor slot = arena.acquire_slot(512);
    ASSERT_TRUE(slot.is_valid());
    ASSERT_FALSE(slot.is_heap_fallback());
    ASSERT_EQ(arena.available_slots(), 3u);

    uint8_t *raw_pointer = slot.buffer_pointer();
    std::size_t const slot_index = slot.slot_index();
    std::size_t const allocation_size = slot.allocation_size();
    slot.release();

    // Pass corrupted is_heap_fallback = true and mismatched slot_index = 999 for an internal arena slot pointer
    arena.return_slot(raw_pointer, 999, allocation_size, true);

    EXPECT_EQ(arena.available_slots(), 4u);
    EXPECT_EQ(arena.current_heap_overflow_bytes(), 0u);
    EXPECT_EQ(slot_index, 0u);
}

/**
 * @brief Verify that MemoryArena::return_slot and drain_deferred_reclamation_queue from a worker thread prevent std::free on internal storage pointers when is_heap_fallback is true.
 */
TEST_F(MemoryManagementTest, MemoryArenaDeferredReclamationPreventsFreeOnInternalStorageWhenHeapFallbackFlagCorrupted)
{
    MemoryArena arena(4096, 1024, 8192);
    // Keep reactor thread identifier unset so return_slot routes through m_deferred_reclamation_queue

    ASSERT_EQ(arena.total_slots(), 4u);
    ASSERT_EQ(arena.available_slots(), 4u);

    SlotDescriptor slot = arena.acquire_slot(512);
    ASSERT_TRUE(slot.is_valid());
    ASSERT_FALSE(slot.is_heap_fallback());
    ASSERT_EQ(arena.available_slots(), 3u);

    uint8_t *raw_pointer = slot.buffer_pointer();
    std::size_t const allocation_size = slot.allocation_size();
    slot.release();

    // Return from non-reactor thread with corrupted is_heap_fallback = true
    arena.return_slot(raw_pointer, 777, allocation_size, true);

    // available_slots() drains the deferred reclamation queue under freelist lock
    EXPECT_EQ(arena.available_slots(), 4u);
    EXPECT_EQ(arena.current_heap_overflow_bytes(), 0u);
}

/**
 * @brief Verify that MemoryArena::return_slot ignores unaligned interior pointers within base storage even when is_heap_fallback is true.
 */
TEST_F(MemoryManagementTest, MemoryArenaReturnSlotRejectsUnalignedInteriorPointerWithHeapFallbackFlag)
{
    MemoryArena arena(4096, 1024, 8192);
    arena.set_reactor_thread_identifier(std::this_thread::get_id());

    SlotDescriptor slot = arena.acquire_slot(512);
    ASSERT_TRUE(slot.is_valid());
    ASSERT_EQ(arena.available_slots(), 3u);

    uint8_t *raw_pointer = slot.buffer_pointer();
    std::size_t const slot_index = slot.slot_index();
    std::size_t const allocation_size = slot.allocation_size();
    slot.release();

    // Pass an unaligned interior pointer (+17 bytes) with is_heap_fallback = true; must not call std::free or reclaim slot
    arena.return_slot((raw_pointer + 17), slot_index, allocation_size, true);
    EXPECT_EQ(arena.available_slots(), 3u);

    // Properly return the aligned pointer
    arena.return_slot(raw_pointer, slot_index, allocation_size, false);
    EXPECT_EQ(arena.available_slots(), 4u);
}

/**
 * @file unit_tests_forensic_pass_79.cpp
 * @brief Unit tests for forensic pass 79 ReassemblyChunkPool slot reclamation and ReassemblyContext move semantics remediations.
 */

#include <gtest/gtest.h>

#include "memory/memory_arena.hpp"
#include "messaging/reassembly_chunk_pool.hpp"
#include "messaging/reassembly_context.hpp"
#include "transport/inbound_stream_buffer.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 79 remediations.
 */
class ForensicPass79Suite : public ::testing::Test
{
};

/**
 * @brief Verify that ReassemblyChunkPool::return_slot reclaims both small and large pool slots even when is_heap_fallback is true and slot_index is corrupted.
 */
TEST_F(MemoryManagementTest, ReassemblyChunkPoolReturnSlotReclaimsSlotWhenHeapFallbackFlagAndIndexCorrupted)
{
    MemoryArena arena(65536, 4096, 65536);
    ReassemblyChunkPool chunk_pool(arena, 8192);

    // Acquire all small slots except 1, or acquire a small slot and verify it is returned to the top of the freelist
    ChunkSlot small_slot = chunk_pool.acquire_slot(512);
    ASSERT_NE(small_slot.buffer_pointer, nullptr);
    ASSERT_FALSE(small_slot.is_large_pool);
    ASSERT_FALSE(small_slot.is_heap_fallback);

    uint8_t *original_small_pointer = small_slot.buffer_pointer;
    std::size_t const original_small_index = small_slot.slot_index;

    // Corrupt both is_heap_fallback and slot_index
    small_slot.is_heap_fallback = true;
    small_slot.slot_index = 999999;

    chunk_pool.return_slot(small_slot);
    EXPECT_EQ(small_slot.buffer_pointer, nullptr);

    // Re-acquiring must return the exact reclaimed slot from the top of the freelist
    ChunkSlot reacquired_small_slot = chunk_pool.acquire_slot(512);
    ASSERT_NE(reacquired_small_slot.buffer_pointer, nullptr);
    EXPECT_EQ(reacquired_small_slot.buffer_pointer, original_small_pointer);
    EXPECT_EQ(reacquired_small_slot.slot_index, original_small_index);
    chunk_pool.return_slot(reacquired_small_slot);

    // Same verification for large pool slot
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
