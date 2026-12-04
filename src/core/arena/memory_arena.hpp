#pragma once

#include "arena/arena_lifetime_state.hpp"
#include "arena/slab_pool.hpp"
#include "arena/slot_descriptor.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace sss::communication::core
{
    /**
     * @brief Single-threaded static memory arena allocator with bounded heap fallback.
     */
    class MemoryArena
    {
    private:
        /**
         * @brief Maximum allowable heap fallback limit in bytes.
         */
        std::size_t m_maximum_heap_overflow_bytes;

        /**
         * @brief Unified preallocated fixed-slot slab allocator backing this arena.
         */
        SlabPool m_slab_pool;

        /**
         * @brief True when this arena created its own lifetime state and owns recycler attachment.
         */
        bool m_owns_recycler_attachment;

        /**
         * @brief Shared lifetime and heap overflow state.
         */
        std::shared_ptr<ArenaLifetimeState> m_lifetime_state;

        /**
         * @brief Trampoline callback routing slot returns from ArenaLifetimeState to the owning MemoryArena instance.
         * @param owner_context Opaque pointer to the owning MemoryArena instance.
         * @param buffer_pointer Pointer to the memory buffer.
         * @param slot_index Index of the slot in the arena.
         * @param allocation_size Total size in bytes.
         * @param is_heap_fallback True if allocated from system heap fallback.
         */
        static void return_slot_trampoline(void *owner_context, uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept;

    public:
        /**
         * @brief Construct the MemoryArena with capacity parameters.
         * @param arena_size_bytes Static capacity in bytes.
         * @param buffer_size_bytes Block size of each memory buffer in bytes.
         * @param maximum_heap_overflow_bytes Maximum heap fallback in bytes.
         * @param lifetime_state Optional external lifetime state when wrapped by a higher-level adapter.
         * @throws std::invalid_argument If buffer_size_bytes is zero.
         */
        explicit MemoryArena(std::size_t const arena_size_bytes, std::size_t const buffer_size_bytes, std::size_t const maximum_heap_overflow_bytes, std::shared_ptr<ArenaLifetimeState> lifetime_state = nullptr);

        /**
         * @brief Destroy the memory arena.
         */
        ~MemoryArena();

        /**
         * @brief Deleted copy constructor.
         */
        MemoryArena(MemoryArena const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        MemoryArena &operator=(MemoryArena const &) = delete;

        /**
         * @brief Check whether a raw pointer falls within the immutable base storage allocation.
         * @param buffer_pointer Pointer to inspect.
         * @returns True if pointer is inside base storage bounds.
         */
        [[nodiscard]] bool is_within_base_storage(uint8_t const *buffer_pointer) const noexcept;

        /**
         * @brief Return a shared pin keeping the immutable base storage alive beyond arena destruction.
         * @returns Type-erased shared pointer owning a reference to base storage.
         */
        [[nodiscard]] std::shared_ptr<void> base_storage_pin() const noexcept;

        /**
         * @brief Acquire a memory slot from the arena or dynamic heap fallback.
         * @param required_payload_size Payload size for heap calculation.
         * @returns Active slot descriptor, or invalid descriptor if memory is saturated.
         */
        [[nodiscard]] SlotDescriptor acquire_slot(std::size_t const required_payload_size = 0);

        /**
         * @brief Return a slot back to the arena or heap deallocation.
         * @param buffer_pointer Pointer to the memory buffer.
         * @param slot_index Index of the slot in the arena.
         * @param allocation_size Total size in bytes.
         * @param is_heap_fallback True if allocated from system heap fallback.
         */
        void return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept;

        /**
         * @brief Get the count of available fixed slots in the arena.
         * @returns Available slot count.
         */
        [[nodiscard]] std::size_t available_slots() const noexcept;

        /**
         * @brief Get the total number of fixed slots preallocated in the arena.
         * @returns Total slot count.
         */
        [[nodiscard]] std::size_t total_slots() const noexcept;

        /**
         * @brief Get the current total heap overflow bytes allocated.
         * @returns Current heap overflow in bytes.
         */
        [[nodiscard]] std::size_t current_heap_overflow_bytes() const noexcept;

        /**
         * @brief Get the maximum allowed heap overflow bytes.
         * @returns Maximum heap overflow limit in bytes.
         */
        [[nodiscard]] std::size_t maximum_heap_overflow_bytes() const noexcept;

        /**
         * @brief Get the fixed slot size in bytes.
         * @returns Slot size in bytes.
         */
        [[nodiscard]] std::size_t slot_size_bytes() const noexcept;

        /**
         * @brief Get the current memory saturation ratio.
         * @returns Saturation ratio between 0.0 and 1.0.
         */
        [[nodiscard]] double saturation_ratio() const noexcept;

        /**
         * @brief Attempt to reserve bytes from the heap overflow budget.
         * @param allocation_size Number of bytes to reserve.
         * @returns True if within budget and reserved, false if budget is exceeded.
         */
        [[nodiscard]] bool try_reserve_heap_overflow(std::size_t const allocation_size) noexcept;

        /**
         * @brief Release previously reserved bytes back to the heap overflow budget.
         * @param allocation_size Number of bytes to release.
         */
        void release_heap_overflow(std::size_t const allocation_size) noexcept;

        /**
         * @brief Get the shared lifetime and heap overflow state of this arena.
         * @returns Shared pointer to ArenaLifetimeState.
         */
        [[nodiscard]] std::shared_ptr<ArenaLifetimeState> const &lifetime_state() const noexcept;

        /**
         * @brief Convert an acquired slot descriptor into a reference-counted shared buffer.
         * @param slot Acquired slot descriptor to transfer.
         * @returns Shared pointer managing the slot buffer with automatic reclamation.
         */
        [[nodiscard]] std::shared_ptr<uint8_t const[]> create_shared_buffer(SlotDescriptor slot);
    };
} // namespace sss::communication::core
