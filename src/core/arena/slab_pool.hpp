#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Descriptor representing a fixed-size slot acquired from a SlabPool.
     */
    struct SlabAllocation
    {
        /**
         * @brief Pointer to the aligned slot memory buffer, or nullptr when unavailable.
         */
        uint8_t *buffer_pointer{nullptr};

        /**
         * @brief Zero-based slot index inside the owning slab pool.
         */
        std::size_t slot_index{0U};

        /**
         * @brief Total fixed byte capacity of the acquired slot.
         */
        std::size_t allocation_size{0U};
    };

    /**
     * @brief Single-threaded fixed-size byte slab allocator with cache-line alignment and double-return protection.
     */
    class SlabPool
    {
    private:
        /**
         * @brief Fixed byte size of each preallocated slot.
         */
        std::size_t m_slot_size_bytes;

        /**
         * @brief Total number of preallocated slots inside the contiguous backing storage.
         */
        std::size_t m_total_slots;

        /**
         * @brief Shared contiguous backing byte vector keeping slab memory pinnable across owner destruction.
         */
        std::shared_ptr<std::vector<uint8_t>> m_storage;

        /**
         * @brief Cache-line-aligned base pointer inside m_storage, or nullptr when total_slots is zero.
         */
        uint8_t *m_aligned_base_pointer;

        /**
         * @brief Last-in first-out stack of free slot indices.
         */
        std::vector<std::size_t> m_freelist;

        /**
         * @brief Bitset tracking leased status for each slot index to prevent double-returns in constant time.
         */
        std::vector<bool> m_slot_in_use;

        /**
         * @brief Allocate zero-initialized backing storage large enough for aligned slab slots.
         * @param slot_size_bytes Fixed byte capacity of each slot.
         * @param total_slots Total number of preallocated slots.
         * @returns Shared backing byte vector.
         * @throws std::invalid_argument If slot_size_bytes is zero and exceptions are enabled.
         */
        static std::shared_ptr<std::vector<uint8_t>> initialize_storage(std::size_t const slot_size_bytes, std::size_t const total_slots);

        /**
         * @brief Compute cache-line-aligned base pointer inside backing storage.
         * @param storage Backing byte vector reference.
         * @param total_slots Total preallocated slot count.
         * @returns Aligned base pointer, or nullptr when storage or total_slots is empty.
         */
        static uint8_t *calculate_aligned_pointer(std::vector<uint8_t> &storage, std::size_t const total_slots) noexcept;

        /**
         * @brief Build the initial freelist ordered so slot zero is acquired first.
         * @param total_slots Total number of preallocated slots.
         * @returns Vector of available slot indices in allocation order.
         */
        static std::vector<std::size_t> initialize_freelist(std::size_t const total_slots);

    public:
        /**
         * @brief Construct a fixed-size slab pool.
         * @param slot_size_bytes Fixed byte size of each slot.
         * @param total_slots Number of preallocated slots to carve out of contiguous storage.
         * @throws std::invalid_argument If slot_size_bytes is zero and exceptions are enabled.
         */
        explicit SlabPool(std::size_t const slot_size_bytes, std::size_t const total_slots);

        /**
         * @brief Destroy the slab pool and release local storage references.
         */
        ~SlabPool() = default;

        /**
         * @brief Deleted copy constructor.
         */
        SlabPool(SlabPool const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        SlabPool &operator=(SlabPool const &) = delete;

        /**
         * @brief Deleted move constructor.
         */
        SlabPool(SlabPool &&) = delete;

        /**
         * @brief Deleted move assignment operator.
         */
        SlabPool &operator=(SlabPool &&) = delete;

        /**
         * @brief Attempt to acquire a fixed slot capable of holding the requested byte count.
         * @param required_size Required payload byte capacity.
         * @returns Populated SlabAllocation when available and within slot size, or an invalid SlabAllocation otherwise.
         */
        [[nodiscard]] SlabAllocation try_acquire(std::size_t const required_size) noexcept;

        /**
         * @brief Validate ownership of a pointer and return its fixed slot when it belongs to this slab pool.
         * @param buffer_pointer Pointer to inspect and reclaim if aligned inside this slab.
         * @param slot_index Expected zero-based slot index recorded at acquisition time.
         * @param ignore_index_mismatch True to skip slot_index equality enforcement when metadata flags may be stale.
         * @returns True if buffer_pointer falls inside this pool's backing storage (caller must not free it as heap memory), false otherwise.
         */
        [[nodiscard]] bool try_return(uint8_t *buffer_pointer, std::size_t const slot_index, bool const ignore_index_mismatch = false) noexcept;

        /**
         * @brief Check whether a raw pointer falls within this pool's contiguous backing storage.
         * @param buffer_pointer Pointer to inspect.
         * @returns True if pointer resides inside backing storage bounds.
         */
        [[nodiscard]] bool contains_pointer(uint8_t const *buffer_pointer) const noexcept;

        /**
         * @brief Return the shared backing storage handle keeping slab memory alive across owner destruction.
         * @returns Const reference to the shared backing storage vector handle.
         */
        [[nodiscard]] std::shared_ptr<std::vector<uint8_t>> const &storage_handle() const noexcept;

        /**
         * @brief Get the count of currently unallocated fixed slots.
         * @returns Available slot count.
         */
        [[nodiscard]] std::size_t available_slots() const noexcept;

        /**
         * @brief Get the total preallocated fixed slot count.
         * @returns Total slot count.
         */
        [[nodiscard]] std::size_t total_slots() const noexcept;

        /**
         * @brief Get the fixed byte size of each slab slot.
         * @returns Slot size in bytes.
         */
        [[nodiscard]] std::size_t slot_size_bytes() const noexcept;
    };
} // namespace sss::communication::core
