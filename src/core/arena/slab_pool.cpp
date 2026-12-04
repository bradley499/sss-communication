#include "arena/slab_pool.hpp"

#include <limits>
#if defined(__cpp_exceptions)
#include <stdexcept>
#endif

namespace sss::communication::core
{
    namespace
    {
        /**
         * @brief Hardware cache line byte alignment boundary used for contiguous slab bases.
         */
        constexpr std::size_t CACHE_LINE_ALIGNMENT = 64U;

        /**
         * @brief Throw std::invalid_argument (or trap when exceptions are disabled) for invalid slab parameters.
         * @param message Human-readable validation failure description.
         */
        [[noreturn]] void abort_invalid_slab_configuration(char const *const message)
        {
#if defined(__cpp_exceptions)
            throw std::invalid_argument(message);
#else
            (void)message;
            __builtin_trap();
#endif
        }
    } // namespace

    std::shared_ptr<std::vector<uint8_t>> SlabPool::initialize_storage(std::size_t const slot_size_bytes, std::size_t const total_slots)
    {
        if (slot_size_bytes == 0U)
            abort_invalid_slab_configuration("Slot size cannot be zero");

        if (total_slots == 0U)
            return std::make_shared<std::vector<uint8_t>>();

        if (total_slots > ((std::numeric_limits<std::size_t>::max() - CACHE_LINE_ALIGNMENT) / slot_size_bytes))
            abort_invalid_slab_configuration("Slab storage size overflow");

        std::size_t const storage_bytes = ((slot_size_bytes * total_slots) + CACHE_LINE_ALIGNMENT);
        return std::make_shared<std::vector<uint8_t>>(storage_bytes, 0U);
    }

    uint8_t *SlabPool::calculate_aligned_pointer(std::vector<uint8_t> &storage, std::size_t const total_slots) noexcept
    {
        if ((total_slots == 0U) || storage.empty())
            return nullptr;

        uintptr_t const raw_address = reinterpret_cast<uintptr_t>(storage.data());
        uintptr_t const aligned_address = (((raw_address + CACHE_LINE_ALIGNMENT) - 1U) & (~(CACHE_LINE_ALIGNMENT - 1U)));
        return reinterpret_cast<uint8_t *>(aligned_address);
    }

    std::vector<std::size_t> SlabPool::initialize_freelist(std::size_t const total_slots)
    {
        std::vector<std::size_t> freelist;
        freelist.reserve(total_slots);
        for (std::size_t slot_countdown = total_slots; slot_countdown > 0U; --slot_countdown)
            freelist.push_back(slot_countdown - 1U);
        return freelist;
    }

    SlabPool::SlabPool(std::size_t const slot_size_bytes, std::size_t const total_slots)
        : m_slot_size_bytes(slot_size_bytes),
          m_total_slots(total_slots),
          m_storage(initialize_storage(slot_size_bytes, total_slots)),
          m_aligned_base_pointer(calculate_aligned_pointer(*this->m_storage, total_slots)),
          m_freelist(initialize_freelist(total_slots)),
          m_slot_in_use(total_slots, false)
    {
    }

    SlabAllocation SlabPool::try_acquire(std::size_t const required_size) noexcept
    {
        if ((required_size > this->m_slot_size_bytes) || this->m_freelist.empty())
            return SlabAllocation{};

        std::size_t const slot_index = this->m_freelist.back();
        this->m_freelist.pop_back();
        this->m_slot_in_use[slot_index] = true;

        SlabAllocation allocation;
        allocation.buffer_pointer = (this->m_aligned_base_pointer + (slot_index * this->m_slot_size_bytes));
        allocation.slot_index = slot_index;
        allocation.allocation_size = this->m_slot_size_bytes;
        return allocation;
    }

    bool SlabPool::try_return(uint8_t *buffer_pointer, std::size_t const slot_index, bool const ignore_index_mismatch) noexcept
    {
        if (!this->contains_pointer(buffer_pointer))
            return false;

        uintptr_t const pointer_address = reinterpret_cast<uintptr_t>(buffer_pointer);
        uintptr_t const aligned_start_address = reinterpret_cast<uintptr_t>(this->m_aligned_base_pointer);
        if ((this->m_aligned_base_pointer == nullptr) || (this->m_slot_size_bytes == 0U) || (pointer_address < aligned_start_address) || (((pointer_address - aligned_start_address) % this->m_slot_size_bytes) != 0U))
            return true;

        std::size_t const computed_slot_index = static_cast<std::size_t>(((pointer_address - aligned_start_address) / this->m_slot_size_bytes));
        if ((computed_slot_index >= this->m_total_slots) || (!ignore_index_mismatch && (slot_index != computed_slot_index)))
            return true;

        if (!this->m_slot_in_use[computed_slot_index])
            return true;

        this->m_slot_in_use[computed_slot_index] = false;
        this->m_freelist.push_back(computed_slot_index);
        return true;
    }

    bool SlabPool::contains_pointer(uint8_t const *buffer_pointer) const noexcept
    {
        if ((buffer_pointer == nullptr) || (this->m_storage == nullptr) || this->m_storage->empty())
            return false;

        uintptr_t const pointer_address = reinterpret_cast<uintptr_t>(buffer_pointer);
        uintptr_t const storage_start_address = reinterpret_cast<uintptr_t>(this->m_storage->data());
        uintptr_t const storage_end_address = (storage_start_address + this->m_storage->size());
        return ((pointer_address >= storage_start_address) && (pointer_address < storage_end_address));
    }

    std::shared_ptr<std::vector<uint8_t>> const &SlabPool::storage_handle() const noexcept
    {
        return this->m_storage;
    }

    std::size_t SlabPool::available_slots() const noexcept
    {
        return this->m_freelist.size();
    }

    std::size_t SlabPool::total_slots() const noexcept
    {
        return this->m_total_slots;
    }

    std::size_t SlabPool::slot_size_bytes() const noexcept
    {
        return this->m_slot_size_bytes;
    }
} // namespace sss::communication::core
