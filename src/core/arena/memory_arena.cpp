#include "arena/memory_arena.hpp"
#include <cstdlib>
#include <limits>
#if defined(__cpp_exceptions)
#include <stdexcept>
#endif
#include <utility>

namespace sss::communication::core
{
    namespace
    {
        /**
         * @brief Conservative static lower-bound estimate for libwebsockets pre-padding when sizing dynamic heap fallback overhead without including libwebsockets headers.
         */
        constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = 16;

        /**
         * @brief Hardware cache line byte alignment boundary (typically 64 bytes on modern x86/ARM).
         */
        constexpr std::size_t CACHE_LINE_ALIGNMENT = 64;

        /**
         * @brief Maximum wire overhead estimate for 32-bit varint prefixing.
         */
        constexpr std::size_t VARINT_PREFIX_LENGTH = 5;

        /**
         * @brief Frame alignment padding offset for payload allocations.
         */
        constexpr std::size_t FRAME_ALIGNMENT_OFFSET = 16;

        /**
         * @brief Total overhead bytes added to dynamic heap fallback allocations.
         */
        constexpr std::size_t MAXIMUM_HEAP_ALLOCATION_OVERHEAD = (LIBWEBSOCKETS_PRE_PADDING + VARINT_PREFIX_LENGTH + FRAME_ALIGNMENT_OFFSET);

        /**
         * @brief Calculate the total number of fixed slots that fit within the arena capacity.
         * @param arena_bytes Total size of the arena memory region in bytes.
         * @param slot_bytes Size of each fixed slot block in bytes.
         * @returns Total number of whole slots available in the arena.
         * @throws std::invalid_argument If slot_bytes is zero and exceptions are enabled.
         */
        std::size_t compute_total_slots(std::size_t const arena_bytes, std::size_t const slot_bytes)
        {
            if (slot_bytes == 0)
            {
#if defined(__cpp_exceptions)
                throw std::invalid_argument("Slot size cannot be zero");
#else
                __builtin_trap();
#endif
            }
            return (arena_bytes / slot_bytes);
        }

    } // namespace

    void MemoryArena::return_slot_trampoline(void *owner_context, uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept
    {
        if (owner_context != nullptr)
            static_cast<MemoryArena *>(owner_context)->return_slot(buffer_pointer, slot_index, allocation_size, is_heap_fallback);
    }

    MemoryArena::MemoryArena(std::size_t const arena_size_bytes, std::size_t const buffer_size_bytes, std::size_t const maximum_heap_overflow_bytes, std::shared_ptr<ArenaLifetimeState> lifetime_state)
        : m_maximum_heap_overflow_bytes(maximum_heap_overflow_bytes),
          m_slab_pool(buffer_size_bytes, compute_total_slots(arena_size_bytes, buffer_size_bytes)),
          m_owns_recycler_attachment((lifetime_state == nullptr)),
          m_lifetime_state(((lifetime_state != nullptr) ? std::move(lifetime_state) : std::make_shared<ArenaLifetimeState>()))
    {
        if (this->m_owns_recycler_attachment)
            this->m_lifetime_state->attach_recycler(this, &MemoryArena::return_slot_trampoline);
        this->m_lifetime_state->set_maximum_heap_overflow_bytes(maximum_heap_overflow_bytes);
    }

    MemoryArena::~MemoryArena()
    {
        if (this->m_owns_recycler_attachment && (this->m_lifetime_state != nullptr))
            this->m_lifetime_state->detach_recycler();
    }

    bool MemoryArena::is_within_base_storage(uint8_t const *buffer_pointer) const noexcept
    {
        return this->m_slab_pool.contains_pointer(buffer_pointer);
    }

    std::shared_ptr<void> MemoryArena::base_storage_pin() const noexcept
    {
        return this->m_slab_pool.storage_handle();
    }

    SlotDescriptor MemoryArena::acquire_slot(std::size_t const required_payload_size)
    {
        SlabAllocation const slab_allocation = this->m_slab_pool.try_acquire(required_payload_size);
        if (slab_allocation.buffer_pointer != nullptr)
            return SlotDescriptor(slab_allocation.buffer_pointer, slab_allocation.slot_index, slab_allocation.allocation_size, false, this->m_lifetime_state);

        if (required_payload_size > (std::numeric_limits<std::size_t>::max() - MAXIMUM_HEAP_ALLOCATION_OVERHEAD))
            return SlotDescriptor();

        // Arena is saturated; calculate dynamic heap allocation size
        std::size_t const slot_size = this->m_slab_pool.slot_size_bytes();
        std::size_t const allocation_size = ((required_payload_size > 0) ? (required_payload_size + MAXIMUM_HEAP_ALLOCATION_OVERHEAD) : slot_size);

        if (!this->try_reserve_heap_overflow(allocation_size))
            return SlotDescriptor();

        void *raw_pointer = nullptr;
        int const allocation_status = posix_memalign(&raw_pointer, CACHE_LINE_ALIGNMENT, allocation_size);
        if ((allocation_status != 0) || (raw_pointer == nullptr))
        {
            this->release_heap_overflow(allocation_size);
            return SlotDescriptor();
        }

        return SlotDescriptor(static_cast<uint8_t *>(raw_pointer), 0, allocation_size, true, this->m_lifetime_state);
    }

    void MemoryArena::return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept
    {
        if (buffer_pointer == nullptr)
            return;

        if (this->m_slab_pool.try_return(buffer_pointer, slot_index, is_heap_fallback))
            return;

        if (is_heap_fallback)
        {
            std::free(buffer_pointer);
            this->release_heap_overflow(allocation_size);
        }
    }

    std::size_t MemoryArena::available_slots() const noexcept
    {
        return this->m_slab_pool.available_slots();
    }

    std::size_t MemoryArena::total_slots() const noexcept
    {
        return this->m_slab_pool.total_slots();
    }

    std::size_t MemoryArena::current_heap_overflow_bytes() const noexcept
    {
        return this->m_lifetime_state->current_heap_overflow_bytes();
    }

    std::size_t MemoryArena::maximum_heap_overflow_bytes() const noexcept
    {
        return this->m_maximum_heap_overflow_bytes;
    }

    std::size_t MemoryArena::slot_size_bytes() const noexcept
    {
        return this->m_slab_pool.slot_size_bytes();
    }

    double MemoryArena::saturation_ratio() const noexcept
    {
        std::size_t const total_slots = this->m_slab_pool.total_slots();
        if (total_slots == 0)
            return 1.0;

        std::size_t const freelist_size = this->m_slab_pool.available_slots();
        std::size_t const used_slots = ((total_slots > freelist_size) ? (total_slots - freelist_size) : 0);
        std::size_t const slot_size = this->m_slab_pool.slot_size_bytes();
        double const heap_slots = ((slot_size > 0) ? (static_cast<double>(this->m_lifetime_state->current_heap_overflow_bytes()) / static_cast<double>(slot_size)) : 0.0);
        return ((static_cast<double>(used_slots) + heap_slots) / static_cast<double>(total_slots));
    }

    bool MemoryArena::try_reserve_heap_overflow(std::size_t const allocation_size) noexcept
    {
        return this->m_lifetime_state->try_reserve_heap_overflow(allocation_size);
    }

    void MemoryArena::release_heap_overflow(std::size_t const allocation_size) noexcept
    {
        this->m_lifetime_state->release_heap_overflow(allocation_size);
    }

    std::shared_ptr<ArenaLifetimeState> const &MemoryArena::lifetime_state() const noexcept
    {
        return this->m_lifetime_state;
    }

    std::shared_ptr<uint8_t const[]> MemoryArena::create_shared_buffer(SlotDescriptor slot)
    {
        if (!slot.is_valid())
            return nullptr;

        uint8_t *slot_raw_pointer = slot.buffer_pointer();
        std::size_t const slot_index = slot.slot_index();
        std::size_t const allocation_size = slot.allocation_size();
        bool const is_heap_fallback = slot.is_heap_fallback();
        std::shared_ptr<ArenaLifetimeState> lifetime_state = slot.lifetime_state();
        std::shared_ptr<std::vector<uint8_t>> base_storage = ((!is_heap_fallback) ? this->m_slab_pool.storage_handle() : nullptr);

        slot.release();

        auto custom_deleter = [slot_raw_pointer, slot_index, allocation_size, is_heap_fallback, lifetime_state = std::move(lifetime_state), base_storage = std::move(base_storage)](uint8_t const *) mutable
        {
            if (slot_raw_pointer == nullptr)
                return;

            if (lifetime_state != nullptr)
                lifetime_state->return_slot(slot_raw_pointer, slot_index, allocation_size, is_heap_fallback);
            else if (is_heap_fallback)
                std::free(slot_raw_pointer);
            base_storage.reset();
        };

        return std::shared_ptr<uint8_t const[]>(slot_raw_pointer, custom_deleter);
    }
} // namespace sss::communication::core
