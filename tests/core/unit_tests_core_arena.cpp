/**
 * @file unit_tests_core_arena.cpp
 * @brief Standalone unit tests for sss::communication::core::arena components.
 */

#include <gtest/gtest.h>

#include <sss/communication/communication.hpp>

#include "arena/arena_lifetime_state.hpp"
#include "arena/memory_arena.hpp"
#include "arena/object_pool.hpp"
#include "arena/slab_pool.hpp"
#include "arena/slot_descriptor.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

namespace sss::communication::core
{
    namespace
    {
        /**
         * @brief Mock slot recycler counting synchronous slot returns.
         */
        class MockSlotRecycler
        {
        private:
            /**
             * @brief Counter tracking how many times return_slot was invoked.
             */
            std::size_t m_return_count;

        public:
            /**
             * @brief Construct a MockSlotRecycler with zero recorded returns.
             */
            explicit MockSlotRecycler() noexcept
                : m_return_count(0)
            {
            }

            /**
             * @brief Record a returned slot.
             * @param buffer_pointer Pointer to slot buffer.
             * @param slot_index Slot index.
             * @param allocation_size Allocation size in bytes.
             * @param is_heap_fallback True if heap fallback allocation.
             */
            void return_slot(uint8_t * /* buffer_pointer */, std::size_t const /* slot_index */, std::size_t const /* allocation_size */, bool const /* is_heap_fallback */) noexcept
            {
                ++this->m_return_count;
            }

            /**
             * @brief Static trampoline routing ArenaLifetimeState callbacks to MockSlotRecycler.
             * @param owner_context Opaque pointer to MockSlotRecycler instance.
             * @param buffer_pointer Pointer to slot buffer.
             * @param slot_index Slot index.
             * @param allocation_size Allocation size in bytes.
             * @param is_heap_fallback True if heap fallback allocation.
             */
            static void return_slot_callback(void *owner_context, uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept
            {
                if (owner_context != nullptr)
                    static_cast<MockSlotRecycler *>(owner_context)->return_slot(buffer_pointer, slot_index, allocation_size, is_heap_fallback);
            }

            /**
             * @brief Query total recorded return_slot invocations.
             * @returns Recorded return count.
             */
            [[nodiscard]] std::size_t return_count() const noexcept
            {
                return this->m_return_count;
            }
        };
    } // namespace

    /**
     * @brief Verify MemoryArena saturation ratio transitions across fixed slots and bounded heap overflow.
     */
    TEST(CoreArenaSuite, MemoryArenaSaturationRatioAndBoundedHeapFallback)
    {
        std::size_t constexpr arena_size_bytes = (65536 * 4);
        std::size_t constexpr buffer_size_bytes = 65536;
        std::size_t constexpr maximum_heap_overflow_bytes = (65536 * 2);

        MemoryArena memory_arena(arena_size_bytes, buffer_size_bytes, maximum_heap_overflow_bytes);

        EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 0.0);

        std::vector<SlotDescriptor> slots;
        for (std::size_t slot_index = 0; slot_index < memory_arena.total_slots(); ++slot_index)
        {
            slots.push_back(memory_arena.acquire_slot(100));
            EXPECT_TRUE(slots.back().is_valid());
        }

        EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 1.0);

        SlotDescriptor heap_slot = memory_arena.acquire_slot(100);
        EXPECT_TRUE(heap_slot.is_valid());
        EXPECT_TRUE(heap_slot.is_heap_fallback());
        EXPECT_GT(memory_arena.saturation_ratio(), 1.0);
        EXPECT_GT(memory_arena.current_heap_overflow_bytes(), 0u);

        heap_slot = SlotDescriptor{};
        slots.clear();

        EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 0.0);
        EXPECT_EQ(memory_arena.current_heap_overflow_bytes(), 0u);
    }

    /**
     * @brief Verify ObjectPool::release_raw validates internal storage addresses before checking pooled flags and resets moved-from state.
     */
    TEST(CoreArenaSuite, ObjectPoolReleaseRawPreventsDeleteOnInternalStorageWithClearedPooledFlag)
    {
        struct PoolTestObject
        {
            std::array<uint8_t, 64> storage{};
            bool m_is_pooled{false};

            [[nodiscard]] bool is_pooled() const noexcept
            {
                return this->m_is_pooled;
            }

            void set_pooled(bool const pooled) noexcept
            {
                this->m_is_pooled = pooled;
            }
        };

        MemoryArena test_arena(4096, 64, 4096);
        ObjectPool<PoolTestObject> object_pool(test_arena, 4);

        EXPECT_EQ(object_pool.available_count(), 4u);
        EXPECT_EQ(object_pool.capacity(), 4u);

        PoolTestObject *first_object = object_pool.acquire_raw();
        ASSERT_NE(first_object, nullptr);
        EXPECT_EQ(object_pool.available_count(), 3u);

        first_object->set_pooled(false);

        object_pool.release_raw(first_object);
        EXPECT_EQ(object_pool.available_count(), 4u);
        EXPECT_TRUE(first_object->is_pooled());

        ObjectPool<PoolTestObject> moved_pool(std::move(object_pool));
        EXPECT_EQ(moved_pool.available_count(), 4u);
        EXPECT_EQ(moved_pool.capacity(), 4u);
        EXPECT_EQ(object_pool.available_count(), 0u);
        EXPECT_EQ(object_pool.capacity(), 0u);

        ObjectPool<PoolTestObject> assigned_pool(test_arena, 2);
        assigned_pool = std::move(moved_pool);
        EXPECT_EQ(assigned_pool.available_count(), 4u);
        EXPECT_EQ(assigned_pool.capacity(), 4u);
        EXPECT_EQ(moved_pool.available_count(), 0u);
        EXPECT_EQ(moved_pool.capacity(), 0u);
    }

    /**
     * @brief Verify MemoryArena::return_slot never calls std::free on internal storage even when is_heap_fallback is corrupted.
     */
    TEST(CoreArenaSuite, MemoryArenaReturnSlotPreventsFreeOnInternalStorageWhenHeapFallbackFlagCorrupted)
    {
        MemoryArena arena(4096, 1024, 8192);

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

        arena.return_slot(raw_pointer, 999, allocation_size, true);

        EXPECT_EQ(arena.available_slots(), 4u);
        EXPECT_EQ(arena.current_heap_overflow_bytes(), 0u);
        EXPECT_EQ(slot_index, 0u);
    }

    /**
     * @brief Verify MemoryArena::return_slot rejects unaligned interior pointers within base storage even when is_heap_fallback is true.
     */
    TEST(CoreArenaSuite, MemoryArenaReturnSlotRejectsUnalignedInteriorPointerWithHeapFallbackFlag)
    {
        MemoryArena arena(4096, 1024, 8192);

        SlotDescriptor slot = arena.acquire_slot(512);
        ASSERT_TRUE(slot.is_valid());
        ASSERT_EQ(arena.available_slots(), 3u);

        uint8_t *raw_pointer = slot.buffer_pointer();
        std::size_t const slot_index = slot.slot_index();
        std::size_t const allocation_size = slot.allocation_size();
        slot.release();

        arena.return_slot((raw_pointer + 17), slot_index, allocation_size, true);
        EXPECT_EQ(arena.available_slots(), 3u);

        arena.return_slot(raw_pointer, slot_index, allocation_size, false);
        EXPECT_EQ(arena.available_slots(), 4u);
    }

    /**
     * @brief Verify MemoryArena rejects zero slot size with std::invalid_argument when exceptions are enabled.
     */
    TEST(CoreArenaSuite, MemoryArenaZeroSlotSizeThrowsInvalidArgument)
    {
        EXPECT_THROW({ MemoryArena invalid_arena(4096, 0, 1024); }, std::invalid_argument);
    }

    /**
     * @brief Verify MemoryArena with arena_size_bytes smaller than buffer_size_bytes uses bounded heap fallback cleanly.
     */
    TEST(CoreArenaSuite, MemoryArenaSmallerThanSingleSlotUsesBoundedHeapFallback)
    {
        MemoryArena arena(512, 1024, 256);

        EXPECT_EQ(arena.total_slots(), 0u);
        EXPECT_EQ(arena.available_slots(), 0u);
        EXPECT_DOUBLE_EQ(arena.saturation_ratio(), 1.0);

        SlotDescriptor first_fallback = arena.acquire_slot(64);
        ASSERT_TRUE(first_fallback.is_valid());
        EXPECT_TRUE(first_fallback.is_heap_fallback());
        EXPECT_GT(arena.current_heap_overflow_bytes(), 0u);

        SlotDescriptor exhausted_slot = arena.acquire_slot(256);
        EXPECT_FALSE(exhausted_slot.is_valid());

        first_fallback.reset();
        EXPECT_EQ(arena.current_heap_overflow_bytes(), 0u);
    }

    /**
     * @brief Verify SlotDescriptor and shared buffers safely outlive destroyed MemoryArena without leaks or dangling access.
     */
    TEST(CoreArenaSuite, MemoryArenaSlotAndSharedBufferOutliveArenaSafely)
    {
        std::shared_ptr<ArenaLifetimeState> observed_lifetime_state;
        SlotDescriptor surviving_fixed_slot;
        std::shared_ptr<uint8_t const[]> surviving_shared_buffer;

        {
            MemoryArena temporary_arena(1024, 1024, 2048);
            observed_lifetime_state = temporary_arena.lifetime_state();
            ASSERT_TRUE((observed_lifetime_state != nullptr));
            EXPECT_TRUE(observed_lifetime_state->is_attached());

            surviving_fixed_slot = temporary_arena.acquire_slot(128);
            ASSERT_TRUE(surviving_fixed_slot.is_valid());
            EXPECT_FALSE(surviving_fixed_slot.is_heap_fallback());

            SlotDescriptor heap_slot = temporary_arena.acquire_slot(128);
            ASSERT_TRUE(heap_slot.is_valid());
            EXPECT_TRUE(heap_slot.is_heap_fallback());
            heap_slot.buffer_pointer()[0] = 0x5A;
            surviving_shared_buffer = temporary_arena.create_shared_buffer(std::move(heap_slot));
            ASSERT_NE(surviving_shared_buffer, nullptr);
            EXPECT_EQ(surviving_shared_buffer[0], 0x5A);
            EXPECT_GT(observed_lifetime_state->current_heap_overflow_bytes(), 0u);
        }

        EXPECT_FALSE(observed_lifetime_state->is_attached());

        surviving_fixed_slot.reset();
        EXPECT_GT(observed_lifetime_state->current_heap_overflow_bytes(), 0u);

        surviving_shared_buffer.reset();
        EXPECT_EQ(observed_lifetime_state->current_heap_overflow_bytes(), 0u);
    }

    /**
     * @brief Verify MemoryArena with an injected ArenaLifetimeState does not detach an externally owned recycler on destruction.
     */
    TEST(CoreArenaSuite, MemoryArenaExternalLifetimeStateLeavesRecyclerAttachmentToOwner)
    {
        auto external_state = std::make_shared<ArenaLifetimeState>();
        MockSlotRecycler external_recycler;
        external_state->attach_recycler(&external_recycler, &MockSlotRecycler::return_slot_callback);
        ASSERT_TRUE(external_state->is_attached());

        SlotDescriptor fixed_slot;
        {
            MemoryArena wrapped_arena(2048, 1024, 4096, external_state);
            EXPECT_EQ(wrapped_arena.lifetime_state(), external_state);
            fixed_slot = wrapped_arena.acquire_slot(64);
            ASSERT_TRUE(fixed_slot.is_valid());
        }

        EXPECT_TRUE(external_state->is_attached());
        fixed_slot.reset();
        EXPECT_EQ(external_recycler.return_count(), 1u);
        external_state->detach_recycler();
        EXPECT_FALSE(external_state->is_attached());
    }

    /**
     * @brief Verify SlotDescriptor move construction and move assignment transfer ownership without double slot return.
     */
    TEST(CoreArenaSuite, SlotDescriptorMoveSemanticsPreventDoubleReturn)
    {
        MemoryArena arena(2048, 1024, 0);
        ASSERT_EQ(arena.available_slots(), 2u);

        SlotDescriptor original_slot = arena.acquire_slot(64);
        ASSERT_TRUE(original_slot.is_valid());
        EXPECT_EQ(arena.available_slots(), 1u);

        SlotDescriptor moved_slot(std::move(original_slot));
        EXPECT_FALSE(original_slot.is_valid());
        EXPECT_TRUE(moved_slot.is_valid());
        EXPECT_EQ(arena.available_slots(), 1u);

        SlotDescriptor assigned_slot;
        assigned_slot = std::move(moved_slot);
        EXPECT_FALSE(moved_slot.is_valid());
        EXPECT_TRUE(assigned_slot.is_valid());
        EXPECT_EQ(arena.available_slots(), 1u);

        assigned_slot.reset();
        EXPECT_EQ(arena.available_slots(), 2u);
    }

    /**
     * @brief Verify ObjectPool with zero preallocated capacity draws from arena overflow, rejects exhaustion, and ignores double release.
     */
    TEST(CoreArenaSuite, ObjectPoolZeroCapacityOverflowBudgetAndDoubleRelease)
    {
        struct PoolTestObject
        {
            std::array<uint8_t, 64> storage{};
            bool m_is_pooled{false};

            [[nodiscard]] bool is_pooled() const noexcept
            {
                return this->m_is_pooled;
            }

            void set_pooled(bool const pooled) noexcept
            {
                this->m_is_pooled = pooled;
            }
        };

        std::size_t const exact_single_object_budget = sizeof(PoolTestObject);
        MemoryArena exact_budget_arena(1024, 1024, exact_single_object_budget);

        ObjectPool<PoolTestObject> zero_capacity_pool(exact_budget_arena, 0);
        EXPECT_EQ(zero_capacity_pool.capacity(), 0u);
        EXPECT_EQ(zero_capacity_pool.available_count(), 0u);

        PoolTestObject *first_overflow = zero_capacity_pool.acquire_raw();
        ASSERT_NE(first_overflow, nullptr);
        EXPECT_FALSE(first_overflow->is_pooled());
        EXPECT_EQ(exact_budget_arena.current_heap_overflow_bytes(), sizeof(PoolTestObject));

        PoolTestObject *second_overflow = zero_capacity_pool.acquire_raw();
        EXPECT_EQ(second_overflow, nullptr);

        zero_capacity_pool.release_raw(first_overflow);
        EXPECT_EQ(exact_budget_arena.current_heap_overflow_bytes(), 0u);

        ObjectPool<PoolTestObject> pooled_instance_pool(exact_budget_arena, 1);
        PoolTestObject *pooled_object = pooled_instance_pool.acquire_raw();
        ASSERT_NE(pooled_object, nullptr);
        EXPECT_EQ(pooled_instance_pool.available_count(), 0u);

        pooled_instance_pool.release_raw(pooled_object);
        EXPECT_EQ(pooled_instance_pool.available_count(), 1u);

        pooled_instance_pool.release_raw(pooled_object);
        EXPECT_EQ(pooled_instance_pool.available_count(), 1u);
    }

    /**
     * @brief Verify SlabPool validation, ordered slot reuse, double-return protection, and ownership bounds checks.
     */
    TEST(CoreArenaSuite, SlabPoolAcquireReturnDoubleReturnAndBoundsProtection)
    {
        EXPECT_THROW({ SlabPool invalid_pool(0U, 4U); }, std::invalid_argument);

        SlabPool empty_pool(64U, 0U);
        EXPECT_EQ(empty_pool.total_slots(), 0U);
        EXPECT_EQ(empty_pool.available_slots(), 0U);
        EXPECT_EQ(empty_pool.slot_size_bytes(), 64U);
        EXPECT_EQ(empty_pool.try_acquire(16U).buffer_pointer, nullptr);

        SlabPool slab_pool(128U, 2U);
        EXPECT_EQ(slab_pool.total_slots(), 2U);
        EXPECT_EQ(slab_pool.available_slots(), 2U);
        EXPECT_EQ(slab_pool.slot_size_bytes(), 128U);
        EXPECT_EQ(slab_pool.try_acquire(129U).buffer_pointer, nullptr);
        EXPECT_EQ(slab_pool.available_slots(), 2U);

        SlabAllocation const first_allocation = slab_pool.try_acquire(64U);
        ASSERT_NE(first_allocation.buffer_pointer, nullptr);
        EXPECT_EQ(first_allocation.slot_index, 0U);
        EXPECT_EQ(first_allocation.allocation_size, 128U);
        EXPECT_EQ(slab_pool.available_slots(), 1U);
        EXPECT_TRUE(slab_pool.contains_pointer(first_allocation.buffer_pointer));

        uint8_t external_byte = 0U;
        EXPECT_FALSE(slab_pool.contains_pointer(&external_byte));
        EXPECT_FALSE(slab_pool.try_return(&external_byte, 0U, true));

        EXPECT_TRUE(slab_pool.try_return((first_allocation.buffer_pointer + 13U), first_allocation.slot_index, true));
        EXPECT_EQ(slab_pool.available_slots(), 1U);

        EXPECT_TRUE(slab_pool.try_return(first_allocation.buffer_pointer, first_allocation.slot_index, false));
        EXPECT_EQ(slab_pool.available_slots(), 2U);

        EXPECT_TRUE(slab_pool.try_return(first_allocation.buffer_pointer, first_allocation.slot_index, false));
        EXPECT_EQ(slab_pool.available_slots(), 2U);
    }
} // namespace sss::communication::core
