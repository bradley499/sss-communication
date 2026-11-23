#pragma once

#include "memory/memory_arena.hpp"
#include "utility/concurrency.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Size in bytes of each small chunk buffer slot.
     */
    constexpr std::size_t SMALL_CHUNK_SLOT_SIZE_BYTES = 2048;

    /**
     * @brief Total number of preallocated small chunk slots in the pool.
     */
    constexpr std::size_t SMALL_CHUNK_SLOT_COUNT = 4096;

    /**
     * @brief Default size in bytes of each large chunk buffer slot.
     */
    constexpr std::size_t DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES = 65536;

    /**
     * @brief Total number of preallocated large chunk slots in the pool.
     */
    constexpr std::size_t LARGE_CHUNK_SLOT_COUNT = 128;

    /**
     * @brief Descriptor representing a borrowed chunk memory slot from the pool.
     */
    struct ChunkSlot
    {
        /**
         * @brief Pointer to the raw memory buffer.
         */
        uint8_t *buffer_pointer{nullptr};

        /**
         * @brief Total allocated size of the slot in bytes.
         */
        std::size_t allocation_size{0};

        /**
         * @brief Index of the allocated slot in the freelist.
         */
        std::size_t slot_index{0};

        /**
         * @brief Flag indicating if the slot was borrowed from the large pool.
         */
        bool is_large_pool{false};

        /**
         * @brief Flag indicating if the slot was dynamically allocated on the heap fallback.
         */
        bool is_heap_fallback{false};
    };

    /**
     * @brief Preallocated memory pool for buffering incoming frame chunks during reassembly.
     */
    class ReassemblyChunkPool
    {
    private:
        /**
         * @brief Mutex protecting concurrent access to slot freelists.
         */
        mutable concurrency::Mutex m_mutex;

        /**
         * @brief Configured size of each large chunk slot in bytes.
         */
        std::size_t m_large_slot_size;

        /**
         * @brief Contiguous storage for preallocated small chunk slots.
         */
        std::vector<uint8_t> m_small_storage;

        /**
         * @brief Stack of available small chunk slot indices.
         */
        std::vector<std::size_t> m_small_freelist;

        /**
         * @brief Bitset tracking leased state for each preallocated small chunk slot.
         */
        std::vector<bool> m_small_in_use;

        /**
         * @brief Contiguous storage for preallocated large chunk slots.
         */
        std::vector<uint8_t> m_large_storage;

        /**
         * @brief Stack of available large chunk slot indices.
         */
        std::vector<std::size_t> m_large_freelist;

        /**
         * @brief Bitset tracking leased state for each preallocated large chunk slot.
         */
        std::vector<bool> m_large_in_use;

        /**
         * @brief Shared memory arena lifetime state for heap overflow accounting.
         */
        std::shared_ptr<ArenaLifetimeState> m_arena_lifetime_state;

    public:
        /**
         * @brief Construct the preallocated chunk pool.
         * @param arena Memory arena managing the heap overflow budget.
         * @param large_slot_size_hint Suggested size in bytes for large slots.
         */
        explicit ReassemblyChunkPool(MemoryArena &arena, std::size_t const large_slot_size_hint = DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES);

        /**
         * @brief Destroy the chunk pool and release backing storage.
         */
        ~ReassemblyChunkPool() = default;

        /**
         * @brief Deleted copy constructor.
         */
        ReassemblyChunkPool(ReassemblyChunkPool const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        ReassemblyChunkPool &operator=(ReassemblyChunkPool const &) = delete;

        /**
         * @brief Deleted move constructor.
         */
        ReassemblyChunkPool(ReassemblyChunkPool &&) = delete;

        /**
         * @brief Deleted move assignment operator.
         */
        ReassemblyChunkPool &operator=(ReassemblyChunkPool &&) = delete;

        /**
         * @brief Acquire a preallocated chunk slot of at least the requested byte capacity.
         * @param payload_size Required byte capacity for the chunk payload.
         * @returns ChunkSlot descriptor holding valid memory, or invalid descriptor if exhausted.
         */
        [[nodiscard]] ChunkSlot acquire_slot(std::size_t const payload_size);

        /**
         * @brief Return a borrowed chunk slot to the preallocated pool.
         * @param slot Reference to the ChunkSlot descriptor to return.
         */
        void return_slot(ChunkSlot &slot) noexcept;
    };
} // namespace sss::communication
