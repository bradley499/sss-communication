#pragma once

#include "memory/slot_recycler.hpp"
#include "utility/concurrency.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Shared state tracking memory arena liveness and heap overflow accounting.
     */
    class ArenaLifetimeState
    {
    public:
        /**
         * @brief Default constructor.
         */
        explicit ArenaLifetimeState();

        /**
         * @brief Destructor.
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
         * @brief Return a slot back to the attached recycler or free heap fallback memory.
         * @param buffer_pointer Pointer to the slot memory buffer.
         * @param slot_index Index of the slot in the allocator.
         * @param allocation_size Size of the allocated buffer in bytes.
         * @param is_heap_fallback Flag indicating if the allocation was a dynamic heap fallback.
         */
        void return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept;

        /**
         * @brief Attach the active slot recycler instance.
         * @param recycler Pointer to slot recycler implementation.
         */
        void attach_recycler(SlotRecycler *recycler) noexcept;

        /**
         * @brief Detach the active slot recycler on arena destruction.
         */
        void detach_recycler() noexcept;

        /**
         * @brief Check whether a recycler is currently attached.
         * @returns True if recycler is attached, false if detached.
         */
        [[nodiscard]] bool is_attached() const noexcept;

    private:
        /**
         * @brief Mutex synchronizing recycler lifecycle with slot returns.
         */
        mutable concurrency::Mutex m_mutex;

        /**
         * @brief Pointer to the active slot recycler, or nullptr when detached.
         */
        SlotRecycler *m_recycler;

        /**
         * @brief Current tracking of allocated heap overflow bytes.
         */
        std::atomic<std::size_t> m_current_heap_overflow_bytes;

        /**
         * @brief Maximum allowable heap fallback limit in bytes.
         */
        std::atomic<std::size_t> m_maximum_heap_overflow_bytes;
    };

} // namespace sss::communication
