#pragma once

#include "memory/arena_lifetime_state.hpp"
#include "memory/slot_recycler.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace sss::communication
{
    /**
     * @brief Move-only descriptor representing an acquired memory slot.
     */
    class SlotDescriptor
    {
    private:
        /**
         * @brief Pointer to the raw memory buffer.
         */
        uint8_t *m_buffer_pointer;

        /**
         * @brief Index of the allocated slot in the arena.
         */
        std::size_t m_slot_index;

        /**
         * @brief Total allocated size of the slot in bytes.
         */
        std::size_t m_allocation_size;

        /**
         * @brief Flag indicating if the slot was allocated from the heap fallback.
         */
        bool m_is_heap_fallback;

        /**
         * @brief Shared lifetime state tracking memory arena validity.
         */
        std::shared_ptr<ArenaLifetimeState> m_lifetime_state;

    public:
        /**
         * @brief Default constructor creating an invalid slot descriptor.
         */
        SlotDescriptor();

        /**
         * @brief Construct an active slot descriptor.
         * @param buffer_pointer Pointer to the allocated memory buffer.
         * @param slot_index Zero-based slot index in the arena.
         * @param allocation_size Total size in bytes.
         * @param is_heap_fallback True if allocated from system heap fallback.
         * @param lifetime_state Shared lifetime state of the owning arena.
         */
        explicit SlotDescriptor(uint8_t *buffer_pointer, std::size_t slot_index, std::size_t allocation_size, bool is_heap_fallback, std::shared_ptr<ArenaLifetimeState> lifetime_state = nullptr);

        /**
         * @brief Destroy slot descriptor and return slot if not moved.
         */
        ~SlotDescriptor();

        /**
         * @brief Deleted copy constructor enforcing move-only semantics.
         */
        SlotDescriptor(SlotDescriptor const &) = delete;

        /**
         * @brief Deleted copy assignment operator enforcing move-only semantics.
         */
        SlotDescriptor &operator=(SlotDescriptor const &) = delete;

        /**
         * @brief Move constructor transferring slot ownership.
         * @param other Source slot descriptor to move from.
         */
        SlotDescriptor(SlotDescriptor &&other) noexcept;

        /**
         * @brief Move assignment operator transferring slot ownership.
         * @param other Source slot descriptor to move from.
         * @returns Reference to this slot descriptor.
         */
        SlotDescriptor &operator=(SlotDescriptor &&other) noexcept;

        /**
         * @brief Check whether the slot descriptor holds a valid allocation.
         * @returns True if valid buffer pointer is held.
         */
        [[nodiscard]] bool is_valid() const noexcept;

        /**
         * @brief Get pointer to the raw memory buffer.
         * @returns Pointer to the memory buffer.
         */
        [[nodiscard]] uint8_t *buffer_pointer() const noexcept;

        /**
         * @brief Get index of the slot in the arena.
         * @returns Zero-based slot index.
         */
        [[nodiscard]] std::size_t slot_index() const noexcept;

        /**
         * @brief Get total allocation size in bytes.
         * @returns Size in bytes.
         */
        [[nodiscard]] std::size_t allocation_size() const noexcept;

        /**
         * @brief Check if the slot is a dynamic heap fallback allocation.
         * @returns True if allocated from system heap.
         */
        [[nodiscard]] bool is_heap_fallback() const noexcept;

        /**
         * @brief Get shared lifetime state tracking allocator validity.
         * @returns Reference to shared lifetime state pointer.
         */
        [[nodiscard]] std::shared_ptr<ArenaLifetimeState> const &lifetime_state() const noexcept;

        /**
         * @brief Release ownership of the buffer without returning it to the arena.
         * @returns Pointer to the released buffer.
         */
        uint8_t *release() noexcept;

        /**
         * @brief Reset the descriptor and return the slot to the owning arena.
         */
        void reset() noexcept;
    };
} // namespace sss::communication
