#include "reassembly/reassembly_chunk_pool.hpp"

#include <algorithm>
#include <new>

namespace sss::communication::core
{
    ReassemblyChunkPool::ReassemblyChunkPool(MemoryArena &arena, std::size_t const large_slot_size_hint, std::size_t const small_slot_count, std::size_t const large_slot_count)
        : m_small_pool(SMALL_CHUNK_SLOT_SIZE_BYTES, small_slot_count),
          m_large_pool(std::max<std::size_t>(DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES, large_slot_size_hint), large_slot_count),
          m_arena_lifetime_state(arena.lifetime_state())
    {
    }

    ChunkSlot ReassemblyChunkPool::acquire_slot(std::size_t const payload_size)
    {
        SlabAllocation const small_allocation = this->m_small_pool.try_acquire(payload_size);
        if (small_allocation.buffer_pointer != nullptr)
        {
            ChunkSlot slot;
            slot.buffer_pointer = small_allocation.buffer_pointer;
            slot.allocation_size = small_allocation.allocation_size;
            slot.slot_index = small_allocation.slot_index;
            slot.is_large_pool = false;
            slot.is_heap_fallback = false;
            return slot;
        }

        SlabAllocation const large_allocation = this->m_large_pool.try_acquire(payload_size);
        if (large_allocation.buffer_pointer != nullptr)
        {
            ChunkSlot slot;
            slot.buffer_pointer = large_allocation.buffer_pointer;
            slot.allocation_size = large_allocation.allocation_size;
            slot.slot_index = large_allocation.slot_index;
            slot.is_large_pool = true;
            slot.is_heap_fallback = false;
            return slot;
        }

        if ((this->m_arena_lifetime_state == nullptr) || !this->m_arena_lifetime_state->try_reserve_heap_overflow(payload_size))
            return ChunkSlot{};

        uint8_t *heap_buffer = new (std::nothrow) uint8_t[payload_size];
        if (heap_buffer != nullptr)
        {
            ChunkSlot slot;
            slot.buffer_pointer = heap_buffer;
            slot.allocation_size = payload_size;
            slot.slot_index = 0;
            slot.is_large_pool = false;
            slot.is_heap_fallback = true;
            return slot;
        }

        this->m_arena_lifetime_state->release_heap_overflow(payload_size);
        return ChunkSlot{};
    }

    void ReassemblyChunkPool::return_slot(ChunkSlot &slot) noexcept
    {
        if (slot.buffer_pointer == nullptr)
            return;

        if (this->m_small_pool.try_return(slot.buffer_pointer, slot.slot_index, slot.is_heap_fallback) || this->m_large_pool.try_return(slot.buffer_pointer, slot.slot_index, slot.is_heap_fallback))
        {
            slot = ChunkSlot{};
            return;
        }

        if (slot.is_heap_fallback)
        {
            delete[] slot.buffer_pointer;
            if (this->m_arena_lifetime_state != nullptr)
                this->m_arena_lifetime_state->release_heap_overflow(slot.allocation_size);
        }
        slot = ChunkSlot{};
    }

    std::size_t ReassemblyChunkPool::small_slot_count() const noexcept
    {
        return this->m_small_pool.total_slots();
    }

    std::size_t ReassemblyChunkPool::large_slot_count() const noexcept
    {
        return this->m_large_pool.total_slots();
    }

    std::size_t ReassemblyChunkPool::small_slot_size_bytes() const noexcept
    {
        return this->m_small_pool.slot_size_bytes();
    }

    std::size_t ReassemblyChunkPool::large_slot_size_bytes() const noexcept
    {
        return this->m_large_pool.slot_size_bytes();
    }
} // namespace sss::communication::core
