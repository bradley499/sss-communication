#pragma once

#include "memory/arena_lifetime_state.hpp"
#include "memory/multi_producer_multi_consumer_queue.hpp"
#include "memory/slot_descriptor.hpp"
#include "utility/concurrency.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <thread>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Structure representing a deferred memory deallocation item.
     */
    struct DeferredReclamationItem
    {
        /**
         * @brief Pointer to the raw memory buffer.
         */
        uint8_t *buffer_pointer;

        /**
         * @brief Index of the allocated slot in the arena.
         */
        std::size_t slot_index;

        /**
         * @brief Total allocated size of the slot in bytes.
         */
        std::size_t allocation_size;

        /**
         * @brief Flag indicating if the allocation was a dynamic heap fallback.
         */
        bool is_heap_fallback;
    };

    /**
     * @brief Static memory arena allocator with bounded deferred heap fallback.
     */
    class MemoryArena : public SlotRecycler
    {
    private:
        /**
         * @brief Fixed block size of each slot in bytes.
         */
        std::size_t m_slot_size_bytes;

        /**
         * @brief Maximum allowable heap fallback limit in bytes.
         */
        std::size_t m_maximum_heap_overflow_bytes;

        /**
         * @brief Shared contiguous base memory storage buffer.
         */
        std::shared_ptr<std::vector<uint8_t>> m_base_storage;

        /**
         * @brief Aligned pointer to the start of memory storage.
         */
        uint8_t *m_aligned_base_pointer;

        /**
         * @brief Total number of fixed slots preallocated in the arena.
         */
        std::size_t m_total_slots;

        /**
         * @brief Stack of available slot indices.
         */
        mutable std::vector<std::size_t> m_freelist;

        /**
         * @brief Bitset tracking leased state for each preallocated slot.
         */
        mutable std::vector<bool> m_slot_in_use;

        /**
         * @brief Shared lifetime and heap overflow state.
         */
        std::shared_ptr<ArenaLifetimeState> m_lifetime_state;

        /**
         * @brief Identifier of the primary reactor thread.
         */
        std::atomic<std::thread::id> m_reactor_thread_identifier;

        /**
         * @brief Lock-free queue for slots reclaimed from worker threads.
         */
        mutable MultiProducerMultiConsumerQueue<DeferredReclamationItem> m_deferred_reclamation_queue;

        /**
         * @brief Mutex protecting slot freelist against concurrent allocation and reclamation.
         */
        mutable concurrency::Mutex m_freelist_mutex;

        /**
         * @brief Drain deferred reclamation items into freelist (internal helper assuming lock held).
         */
        void drain_deferred_reclamation_queue_internal() const;

        /**
         * @brief Initialize the storage buffer with alignment padding.
         * @param total_bytes Total size in bytes.
         * @returns Shared pointer to aligned memory buffer vector.
         */
        static std::shared_ptr<std::vector<uint8_t>> initialize_storage(std::size_t const total_bytes);

        /**
         * @brief Calculate the aligned pointer from the storage vector.
         * @param storage Storage vector reference.
         * @returns Aligned pointer.
         */
        static uint8_t *calculate_aligned_pointer(std::vector<uint8_t> &storage);

        /**
         * @brief Initialize the freelist of slot indices.
         * @param total_slots Total number of slots.
         * @returns Vector containing slot indices.
         */
        static std::vector<std::size_t> initialize_freelist(std::size_t const total_slots);

    public:
        /**
         * @brief Construct the MemoryArena with capacity parameters.
         * @param arena_size_bytes Static capacity in bytes.
         * @param buffer_size_bytes Block size of each memory buffer in bytes.
         * @param maximum_heap_overflow_bytes Maximum heap fallback in bytes.
         * @param deferred_queue_capacity Capacity of deferred reclamation queue.
         * @throws std::invalid_argument If buffer_size_bytes is zero.
         */
        explicit MemoryArena(std::size_t const arena_size_bytes, std::size_t const buffer_size_bytes, std::size_t const maximum_heap_overflow_bytes, std::size_t const deferred_queue_capacity = 8192);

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
        void return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept override;

        /**
         * @brief Drain pending slots from the deferred reclamation ring buffer.
         */
        void drain_deferred_reclamation_queue();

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
         * @brief Set the reactor thread identifier for thread-safe reclamation checks.
         * @param thread_identifier The thread identifier of the reactor loop.
         */
        void set_reactor_thread_identifier(std::thread::id const thread_identifier) noexcept;

        /**
         * @brief Clear the reactor thread identifier when reactor loop execution concludes.
         */
        void clear_reactor_thread_identifier() noexcept;

        /**
         * @brief Check whether the caller executes on the primary reactor thread.
         * @returns True if calling on reactor thread.
         */
        [[nodiscard]] bool is_reactor_thread() const noexcept;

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
} // namespace sss::communication
