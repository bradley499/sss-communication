#pragma once

#include <cstddef>
#include <cstdint>

namespace sss::communication::core
{
    /**
     * @brief Callback function pointer type invoked to return a slot to its owning memory arena.
     */
    using SlotReturnCallback = void (*)(void *owner_context, uint8_t *buffer_pointer, std::size_t slot_index, std::size_t allocation_size, bool is_heap_fallback) noexcept;

    /**
     * @brief Shared single-threaded state tracking memory arena liveness and heap overflow accounting.
     */
    class ArenaLifetimeState
    {
    public:
        /**
         * @brief Default constructor.
         */
        explicit ArenaLifetimeState();

        /**
         * @brief Destroy the lifetime state.
         */
        ~ArenaLifetimeState() = default;

        ArenaLifetimeState(ArenaLifetimeState const &) = delete;
        ArenaLifetimeState &operator=(ArenaLifetimeState const &) = delete;
        ArenaLifetimeState(ArenaLifetimeState &&) = delete;
        ArenaLifetimeState &operator=(ArenaLifetimeState &&) = delete;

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
         * @brief Retrieve current heap overflow bytes count.
         * @returns Current heap overflow bytes.
         */
        [[nodiscard]] std::size_t current_heap_overflow_bytes() const noexcept;

        /**
         * @brief Retrieve maximum allowable heap overflow limit in bytes.
         * @returns Maximum heap overflow bytes.
         */
        [[nodiscard]] std::size_t maximum_heap_overflow_bytes() const noexcept;

        /**
         * @brief Set maximum allowable heap overflow limit in bytes.
         * @param bytes Limit value.
         */
        void set_maximum_heap_overflow_bytes(std::size_t const bytes) noexcept;

        /**
         * @brief Return a slot back to the attached arena owner or free heap fallback memory.
         * @param buffer_pointer Pointer to the slot memory buffer.
         * @param slot_index Index of the slot in the arena.
         * @param allocation_size Size of the allocated buffer in bytes.
         * @param is_heap_fallback Flag indicating if the allocation was a dynamic heap fallback.
         */
        void return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept;

        /**
         * @brief Attach the active slot return owner context and callback trampoline.
         * @param owner_context Opaque pointer to the owning arena instance.
         * @param return_callback Function pointer invoked when a slot is returned.
         */
        void attach_recycler(void *owner_context, SlotReturnCallback const return_callback) noexcept;

        /**
         * @brief Detach the active slot return owner on arena destruction.
         */
        void detach_recycler() noexcept;

        /**
         * @brief Check whether a slot return owner is currently attached.
         * @returns True if owner context and callback are attached, false if detached.
         */
        [[nodiscard]] bool is_attached() const noexcept;

    private:
        /**
         * @brief Opaque pointer to the active slot return owner, or nullptr when detached.
         */
        void *m_owner_context;

        /**
         * @brief Function pointer invoked to recycle slots when attached, or nullptr when detached.
         */
        SlotReturnCallback m_return_callback;

        /**
         * @brief Current tracking of allocated heap overflow bytes.
         */
        std::size_t m_current_heap_overflow_bytes;

        /**
         * @brief Maximum allowable heap fallback limit in bytes.
         */
        std::size_t m_maximum_heap_overflow_bytes;
    };

} // namespace sss::communication::core
