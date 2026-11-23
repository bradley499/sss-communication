#include "memory/arena_lifetime_state.hpp"

#include <cstdlib>

namespace sss::communication
{
    ArenaLifetimeState::ArenaLifetimeState()
        : m_mutex(),
          m_recycler(nullptr),
          m_current_heap_overflow_bytes(0),
          m_maximum_heap_overflow_bytes(0)
    {
    }

    bool ArenaLifetimeState::try_reserve_heap_overflow(std::size_t const allocation_size) noexcept
    {
        if (allocation_size == 0)
            return true;
        std::size_t current_overflow = this->m_current_heap_overflow_bytes.load(std::memory_order_relaxed);
        do
        {
            std::size_t const maximum_allowed = this->m_maximum_heap_overflow_bytes.load(std::memory_order_relaxed);
            if ((allocation_size > maximum_allowed) || (current_overflow > (maximum_allowed - allocation_size)))
                return false;
        } while (!this->m_current_heap_overflow_bytes.compare_exchange_weak(current_overflow, (current_overflow + allocation_size), std::memory_order_relaxed));
        return true;
    }

    void ArenaLifetimeState::release_heap_overflow(std::size_t const allocation_size) noexcept
    {
        if (allocation_size == 0)
            return;

        std::size_t current_overflow = this->m_current_heap_overflow_bytes.load(std::memory_order_relaxed);
        while (current_overflow > 0)
        {
            std::size_t const new_overflow = ((current_overflow >= allocation_size) ? (current_overflow - allocation_size) : 0);
            if (this->m_current_heap_overflow_bytes.compare_exchange_weak(current_overflow, new_overflow, std::memory_order_relaxed))
                break;
        }
    }

    std::size_t ArenaLifetimeState::current_heap_overflow_bytes() const noexcept
    {
        return this->m_current_heap_overflow_bytes.load(std::memory_order_relaxed);
    }

    std::size_t ArenaLifetimeState::maximum_heap_overflow_bytes() const noexcept
    {
        return this->m_maximum_heap_overflow_bytes.load(std::memory_order_relaxed);
    }

    void ArenaLifetimeState::set_maximum_heap_overflow_bytes(std::size_t const bytes) noexcept
    {
        this->m_maximum_heap_overflow_bytes.store(bytes, std::memory_order_relaxed);
    }

    void ArenaLifetimeState::return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept
    {
        if (buffer_pointer == nullptr)
            return;

        std::lock_guard<concurrency::Mutex> lifetime_lock(this->m_mutex);
        if (this->m_recycler != nullptr)
        {
            this->m_recycler->return_slot(buffer_pointer, slot_index, allocation_size, is_heap_fallback);
            return;
        }

        if (is_heap_fallback)
        {
            std::free(buffer_pointer);
            this->release_heap_overflow(allocation_size);
        }
    }

    void ArenaLifetimeState::attach_recycler(SlotRecycler *recycler) noexcept
    {
        std::lock_guard<concurrency::Mutex> lifetime_lock(this->m_mutex);
        this->m_recycler = recycler;
    }

    void ArenaLifetimeState::detach_recycler() noexcept
    {
        std::lock_guard<concurrency::Mutex> lifetime_lock(this->m_mutex);
        this->m_recycler = nullptr;
    }

    bool ArenaLifetimeState::is_attached() const noexcept
    {
        std::lock_guard<concurrency::Mutex> lifetime_lock(this->m_mutex);
        return (this->m_recycler != nullptr);
    }

} // namespace sss::communication
