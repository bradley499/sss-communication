#include "messaging/reassembly_chunk_pool.hpp"

#include <algorithm>
#include <new>

namespace sss::communication
{
    ReassemblyChunkPool::ReassemblyChunkPool(MemoryArena &arena, std::size_t const large_slot_size_hint)
        : m_mutex(),
          m_large_slot_size(std::max<std::size_t>(DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES, large_slot_size_hint)),
          m_small_storage(SMALL_CHUNK_SLOT_SIZE_BYTES * SMALL_CHUNK_SLOT_COUNT),
          m_small_freelist(),
          m_small_in_use(SMALL_CHUNK_SLOT_COUNT, false),
          m_large_storage(this->m_large_slot_size * LARGE_CHUNK_SLOT_COUNT),
          m_large_freelist(),
          m_large_in_use(LARGE_CHUNK_SLOT_COUNT, false),
          m_arena_lifetime_state(arena.lifetime_state())
    {
        this->m_small_freelist.reserve(SMALL_CHUNK_SLOT_COUNT);
        for (std::size_t slot_index = 0; slot_index < SMALL_CHUNK_SLOT_COUNT; ++slot_index)
            this->m_small_freelist.push_back(slot_index);

        this->m_large_freelist.reserve(LARGE_CHUNK_SLOT_COUNT);
        for (std::size_t slot_index = 0; slot_index < LARGE_CHUNK_SLOT_COUNT; ++slot_index)
            this->m_large_freelist.push_back(slot_index);
    }

    ChunkSlot ReassemblyChunkPool::acquire_slot(std::size_t const payload_size)
    {
        {
            std::lock_guard<concurrency::Mutex> lock(this->m_mutex);

            if ((payload_size <= SMALL_CHUNK_SLOT_SIZE_BYTES) && !this->m_small_freelist.empty())
            {
                std::size_t const slot_index = this->m_small_freelist.back();
                this->m_small_freelist.pop_back();
                this->m_small_in_use[slot_index] = true;

                ChunkSlot slot;
                slot.buffer_pointer = (this->m_small_storage.data() + (slot_index * SMALL_CHUNK_SLOT_SIZE_BYTES));
                slot.allocation_size = SMALL_CHUNK_SLOT_SIZE_BYTES;
                slot.slot_index = slot_index;
                slot.is_large_pool = false;
                slot.is_heap_fallback = false;
                return slot;
            }

            if ((payload_size <= this->m_large_slot_size) && !this->m_large_freelist.empty())
            {
                std::size_t const slot_index = this->m_large_freelist.back();
                this->m_large_freelist.pop_back();
                this->m_large_in_use[slot_index] = true;

                ChunkSlot slot;
                slot.buffer_pointer = (this->m_large_storage.data() + (slot_index * this->m_large_slot_size));
                slot.allocation_size = this->m_large_slot_size;
                slot.slot_index = slot_index;
                slot.is_large_pool = true;
                slot.is_heap_fallback = false;
                return slot;
            }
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

        uintptr_t const pointer_address = reinterpret_cast<uintptr_t>(slot.buffer_pointer);
        uintptr_t const small_base_address = ((!this->m_small_storage.empty()) ? reinterpret_cast<uintptr_t>(this->m_small_storage.data()) : 0);
        uintptr_t const large_base_address = ((!this->m_large_storage.empty()) ? reinterpret_cast<uintptr_t>(this->m_large_storage.data()) : 0);

        bool const is_in_small_storage = ((small_base_address != 0) && (pointer_address >= small_base_address) && (pointer_address < (small_base_address + this->m_small_storage.size())));

        bool const is_in_large_storage = ((large_base_address != 0) && (pointer_address >= large_base_address) && (pointer_address < (large_base_address + this->m_large_storage.size())));

        if (is_in_small_storage || is_in_large_storage)
        {
            std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
            if (is_in_large_storage)
            {
                if ((this->m_large_slot_size > 0) && (((pointer_address - large_base_address) % this->m_large_slot_size) == 0))
                {
                    std::size_t const computed_slot_index = static_cast<std::size_t>(((pointer_address - large_base_address) / this->m_large_slot_size));
                    if ((computed_slot_index < LARGE_CHUNK_SLOT_COUNT) && (!slot.is_heap_fallback ? (slot.slot_index == computed_slot_index) : true) && this->m_large_in_use[computed_slot_index])
                    {
                        this->m_large_in_use[computed_slot_index] = false;
                        this->m_large_freelist.push_back(computed_slot_index);
                    }
                }
            }
            else if (((pointer_address - small_base_address) % SMALL_CHUNK_SLOT_SIZE_BYTES) == 0)
            {
                std::size_t const computed_slot_index = static_cast<std::size_t>(((pointer_address - small_base_address) / SMALL_CHUNK_SLOT_SIZE_BYTES));
                if ((computed_slot_index < SMALL_CHUNK_SLOT_COUNT) && (!slot.is_heap_fallback ? (slot.slot_index == computed_slot_index) : true) && this->m_small_in_use[computed_slot_index])
                {
                    this->m_small_in_use[computed_slot_index] = false;
                    this->m_small_freelist.push_back(computed_slot_index);
                }
            }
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
} // namespace sss::communication
