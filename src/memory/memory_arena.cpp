#include "memory/memory_arena.hpp"
#include <cstdlib>
#include <limits>
#include <stdexcept>
#include <utility>

namespace sss::communication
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
         * @throws std::invalid_argument If slot_bytes is zero.
         */
        std::size_t compute_total_slots(std::size_t const arena_bytes, std::size_t const slot_bytes)
        {
            if (slot_bytes == 0)
                throw std::invalid_argument("Slot size cannot be zero");
            return (arena_bytes / slot_bytes);
        }

    } // namespace

    std::shared_ptr<std::vector<uint8_t>> MemoryArena::initialize_storage(std::size_t const total_bytes)
    {
        return std::make_shared<std::vector<uint8_t>>((total_bytes + CACHE_LINE_ALIGNMENT), 0);
    }

    uint8_t *MemoryArena::calculate_aligned_pointer(std::vector<uint8_t> &storage)
    {
        uintptr_t const raw_address = reinterpret_cast<uintptr_t>(storage.data());
        uintptr_t const aligned_address = (((raw_address + CACHE_LINE_ALIGNMENT) - 1) & (~(CACHE_LINE_ALIGNMENT - 1)));
        return reinterpret_cast<uint8_t *>(aligned_address);
    }

    std::vector<std::size_t> MemoryArena::initialize_freelist(std::size_t const total_slots)
    {
        std::vector<std::size_t> freelist;
        freelist.reserve(total_slots);
        for (std::size_t slot_countdown = total_slots; slot_countdown > 0; --slot_countdown)
            freelist.push_back(slot_countdown - 1);
        return freelist;
    }

    MemoryArena::MemoryArena(std::size_t const arena_size_bytes, std::size_t const buffer_size_bytes, std::size_t const maximum_heap_overflow_bytes, std::size_t const deferred_queue_capacity)
        : m_slot_size_bytes(buffer_size_bytes),
          m_maximum_heap_overflow_bytes(maximum_heap_overflow_bytes),
          m_base_storage(initialize_storage(arena_size_bytes)),
          m_aligned_base_pointer(calculate_aligned_pointer(*this->m_base_storage)),
          m_total_slots(compute_total_slots(arena_size_bytes, buffer_size_bytes)),
          m_freelist(initialize_freelist(compute_total_slots(arena_size_bytes, buffer_size_bytes))),
          m_slot_in_use(compute_total_slots(arena_size_bytes, buffer_size_bytes), false),
          m_lifetime_state(std::make_shared<ArenaLifetimeState>()),
          m_reactor_thread_identifier(std::thread::id{}),
          m_deferred_reclamation_queue(deferred_queue_capacity),
          m_freelist_mutex()
    {
        this->m_lifetime_state->attach_recycler(this);
        this->m_lifetime_state->set_maximum_heap_overflow_bytes(maximum_heap_overflow_bytes);
    }

    MemoryArena::~MemoryArena()
    {
        if (this->m_lifetime_state != nullptr)
            this->m_lifetime_state->detach_recycler();
        this->drain_deferred_reclamation_queue();
    }

    SlotDescriptor MemoryArena::acquire_slot(std::size_t const required_payload_size)
    {
        {
            std::lock_guard<concurrency::Mutex> freelist_lock(this->m_freelist_mutex);
            this->drain_deferred_reclamation_queue_internal();

            if ((required_payload_size <= this->m_slot_size_bytes) && !this->m_freelist.empty())
            {
                std::size_t const slot_index = this->m_freelist.back();
                this->m_freelist.pop_back();
                this->m_slot_in_use[slot_index] = true;

                uint8_t *slot_pointer = (this->m_aligned_base_pointer + (slot_index * this->m_slot_size_bytes));
                return SlotDescriptor(slot_pointer, slot_index, this->m_slot_size_bytes, false, this->m_lifetime_state);
            }
        }

        if (required_payload_size > (std::numeric_limits<std::size_t>::max() - MAXIMUM_HEAP_ALLOCATION_OVERHEAD))
            return SlotDescriptor();

        // Arena is saturated; calculate dynamic heap allocation size
        std::size_t const allocation_size = ((required_payload_size > 0) ? (required_payload_size + MAXIMUM_HEAP_ALLOCATION_OVERHEAD) : this->m_slot_size_bytes);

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

        uintptr_t const pointer_address = reinterpret_cast<uintptr_t>(buffer_pointer);
        uintptr_t const storage_start_address = (((this->m_base_storage != nullptr) && !this->m_base_storage->empty()) ? reinterpret_cast<uintptr_t>(this->m_base_storage->data()) : 0);
        uintptr_t const storage_end_address = ((storage_start_address != 0) ? (storage_start_address + this->m_base_storage->size()) : 0);
        bool const is_within_base_storage = ((storage_start_address != 0) && (pointer_address >= storage_start_address) && (pointer_address < storage_end_address));

        if (is_heap_fallback && !is_within_base_storage)
        {
            std::free(buffer_pointer);
            this->release_heap_overflow(allocation_size);
            return;
        }

        uintptr_t const aligned_start_address = reinterpret_cast<uintptr_t>(this->m_aligned_base_pointer);
        if (!is_within_base_storage || (this->m_slot_size_bytes == 0) || (pointer_address < aligned_start_address) || (((pointer_address - aligned_start_address) % this->m_slot_size_bytes) != 0))
            return;

        std::size_t const computed_slot_index = static_cast<std::size_t>(((pointer_address - aligned_start_address) / this->m_slot_size_bytes));
        if ((computed_slot_index >= this->m_total_slots) || (!is_heap_fallback && (slot_index != computed_slot_index)))
            return;

        if (this->is_reactor_thread())
        {
            std::lock_guard<concurrency::Mutex> freelist_lock(this->m_freelist_mutex);
            if (!this->m_slot_in_use[computed_slot_index])
                return;
            this->m_slot_in_use[computed_slot_index] = false;
            this->m_freelist.push_back(computed_slot_index);
            return;
        }

        DeferredReclamationItem reclamation_item{buffer_pointer, computed_slot_index, allocation_size, false};
        if (!this->m_deferred_reclamation_queue.push(reclamation_item))
        {
            // If lock-free queue is full, return slot directly to freelist under mutex lock (prevents leaks)
            std::lock_guard<concurrency::Mutex> freelist_lock(this->m_freelist_mutex);
            if (!this->m_slot_in_use[computed_slot_index])
                return;
            this->m_slot_in_use[computed_slot_index] = false;
            this->m_freelist.push_back(computed_slot_index);
        }
    }

    void MemoryArena::drain_deferred_reclamation_queue()
    {
        std::lock_guard<concurrency::Mutex> freelist_lock(this->m_freelist_mutex);
        this->drain_deferred_reclamation_queue_internal();
    }

    void MemoryArena::drain_deferred_reclamation_queue_internal() const
    {
        uintptr_t const storage_start_address = (((this->m_base_storage != nullptr) && !this->m_base_storage->empty()) ? reinterpret_cast<uintptr_t>(this->m_base_storage->data()) : 0);
        uintptr_t const storage_end_address = ((storage_start_address != 0) ? (storage_start_address + this->m_base_storage->size()) : 0);
        uintptr_t const aligned_start_address = reinterpret_cast<uintptr_t>(this->m_aligned_base_pointer);

        DeferredReclamationItem reclamation_item{nullptr, 0, 0, false};
        while (this->m_deferred_reclamation_queue.pop(reclamation_item))
        {
            if (reclamation_item.buffer_pointer != nullptr)
            {
                uintptr_t const pointer_address = reinterpret_cast<uintptr_t>(reclamation_item.buffer_pointer);
                bool const is_within_base_storage = ((storage_start_address != 0) && (pointer_address >= storage_start_address) && (pointer_address < storage_end_address));

                if (reclamation_item.is_heap_fallback && !is_within_base_storage)
                {
                    std::free(reclamation_item.buffer_pointer);
                    this->m_lifetime_state->release_heap_overflow(reclamation_item.allocation_size);
                }
                else if (is_within_base_storage && (this->m_slot_size_bytes > 0) && (pointer_address >= aligned_start_address) && (((pointer_address - aligned_start_address) % this->m_slot_size_bytes) == 0))
                {
                    std::size_t const computed_slot_index = static_cast<std::size_t>(((pointer_address - aligned_start_address) / this->m_slot_size_bytes));
                    if ((computed_slot_index < this->m_total_slots) && (!reclamation_item.is_heap_fallback ? (reclamation_item.slot_index == computed_slot_index) : true) && this->m_slot_in_use[computed_slot_index])
                    {
                        this->m_slot_in_use[computed_slot_index] = false;
                        this->m_freelist.push_back(computed_slot_index);
                    }
                }
            }
        }
    }

    std::size_t MemoryArena::available_slots() const noexcept
    {
        std::lock_guard<concurrency::Mutex> freelist_lock(this->m_freelist_mutex);
        this->drain_deferred_reclamation_queue_internal();
        return this->m_freelist.size();
    }

    std::size_t MemoryArena::total_slots() const noexcept
    {
        return this->m_total_slots;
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
        return this->m_slot_size_bytes;
    }

    double MemoryArena::saturation_ratio() const noexcept
    {
        if (this->m_total_slots == 0)
            return 1.0;

        std::size_t freelist_size = 0;
        {
            std::lock_guard<concurrency::Mutex> freelist_lock(this->m_freelist_mutex);
            this->drain_deferred_reclamation_queue_internal();
            freelist_size = this->m_freelist.size();
        }

        std::size_t const used_slots = ((this->m_total_slots > freelist_size) ? (this->m_total_slots - freelist_size) : 0);
        double const heap_slots = ((this->m_slot_size_bytes > 0) ? (static_cast<double>(this->m_lifetime_state->current_heap_overflow_bytes()) / static_cast<double>(this->m_slot_size_bytes)) : 0.0);
        return ((static_cast<double>(used_slots) + heap_slots) / static_cast<double>(this->m_total_slots));
    }

    void MemoryArena::set_reactor_thread_identifier(std::thread::id const thread_identifier) noexcept
    {
        this->m_reactor_thread_identifier.store(thread_identifier, std::memory_order_release);
    }

    void MemoryArena::clear_reactor_thread_identifier() noexcept
    {
        this->m_reactor_thread_identifier.store(std::thread::id{}, std::memory_order_release);
    }

    bool MemoryArena::is_reactor_thread() const noexcept
    {
        return (std::this_thread::get_id() == this->m_reactor_thread_identifier.load(std::memory_order_acquire));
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
        std::shared_ptr<std::vector<uint8_t>> base_storage = ((!is_heap_fallback) ? this->m_base_storage : nullptr);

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
} // namespace sss::communication
