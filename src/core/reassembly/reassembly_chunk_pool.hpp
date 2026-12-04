#pragma once

#include "arena/memory_arena.hpp"
#include "arena/slab_pool.hpp"
#include "framing/wire_codec.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace sss::communication::core
{
    /**
     * @brief Size in bytes of each small chunk buffer slot bounded below the datagram MTU.
     */
    constexpr std::size_t SMALL_CHUNK_SLOT_SIZE_BYTES = wire_codec::MAXIMUM_UNRELIABLE_CHUNK_PAYLOAD_BYTES;

    /**
     * @brief Default number of preallocated small chunk slots in the pool.
     */
    constexpr std::size_t DEFAULT_SMALL_CHUNK_SLOT_COUNT = 4096U;

    /**
     * @brief Default size in bytes of each large chunk buffer slot.
     */
    constexpr std::size_t DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES = 65536U;

    /**
     * @brief Default number of preallocated large chunk slots in the pool.
     */
    constexpr std::size_t DEFAULT_LARGE_CHUNK_SLOT_COUNT = 128U;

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
     * @brief Single-threaded preallocated memory pool for buffering incoming frame chunks during reassembly.
     */
    class ReassemblyChunkPool
    {
    private:
        /**
         * @brief Preallocated slab pool serving small datagram-sized chunks.
         */
        SlabPool m_small_pool;

        /**
         * @brief Preallocated slab pool serving large stream-sized chunks.
         */
        SlabPool m_large_pool;

        /**
         * @brief Shared memory arena lifetime state for heap overflow accounting.
         */
        std::shared_ptr<ArenaLifetimeState> m_arena_lifetime_state;

    public:
        /**
         * @brief Construct the preallocated chunk pool.
         * @param arena Memory arena managing the heap overflow budget.
         * @param large_slot_size_hint Suggested size in bytes for large slots.
         * @param small_slot_count Number of preallocated small chunk slots.
         * @param large_slot_count Number of preallocated large chunk slots.
         */
        explicit ReassemblyChunkPool(MemoryArena &arena, std::size_t const large_slot_size_hint = DEFAULT_LARGE_CHUNK_SLOT_SIZE_BYTES, std::size_t const small_slot_count = DEFAULT_SMALL_CHUNK_SLOT_COUNT, std::size_t const large_slot_count = DEFAULT_LARGE_CHUNK_SLOT_COUNT);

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

        /**
         * @brief Get the configured count of preallocated small chunk slots.
         * @returns Preallocated small chunk slot count.
         */
        [[nodiscard]] std::size_t small_slot_count() const noexcept;

        /**
         * @brief Get the configured count of preallocated large chunk slots.
         * @returns Preallocated large chunk slot count.
         */
        [[nodiscard]] std::size_t large_slot_count() const noexcept;

        /**
         * @brief Get the fixed byte capacity of each small chunk slot.
         * @returns Small chunk slot size in bytes.
         */
        [[nodiscard]] std::size_t small_slot_size_bytes() const noexcept;

        /**
         * @brief Get the fixed byte capacity of each large chunk slot.
         * @returns Large chunk slot size in bytes.
         */
        [[nodiscard]] std::size_t large_slot_size_bytes() const noexcept;
    };
} // namespace sss::communication::core
