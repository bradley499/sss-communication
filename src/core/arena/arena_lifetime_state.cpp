#include "arena/arena_lifetime_state.hpp"

#include <cstdlib>

namespace sss::communication::core
{
    ArenaLifetimeState::ArenaLifetimeState()
        : m_owner_context(nullptr),
          m_return_callback(nullptr),
          m_current_heap_overflow_bytes(0),
          m_maximum_heap_overflow_bytes(0)
    {
    }

    bool ArenaLifetimeState::try_reserve_heap_overflow(std::size_t const allocation_size) noexcept
    {
        if (allocation_size == 0)
            return true;

        if ((allocation_size > this->m_maximum_heap_overflow_bytes) || (this->m_current_heap_overflow_bytes > (this->m_maximum_heap_overflow_bytes - allocation_size)))
            return false;

        this->m_current_heap_overflow_bytes += allocation_size;
        return true;
    }

    void ArenaLifetimeState::release_heap_overflow(std::size_t const allocation_size) noexcept
    {
        if (allocation_size == 0)
            return;

        if (this->m_current_heap_overflow_bytes >= allocation_size)
            this->m_current_heap_overflow_bytes -= allocation_size;
        else
            this->m_current_heap_overflow_bytes = 0;
    }

    std::size_t ArenaLifetimeState::current_heap_overflow_bytes() const noexcept
    {
        return this->m_current_heap_overflow_bytes;
    }

    std::size_t ArenaLifetimeState::maximum_heap_overflow_bytes() const noexcept
    {
        return this->m_maximum_heap_overflow_bytes;
    }

    void ArenaLifetimeState::set_maximum_heap_overflow_bytes(std::size_t const bytes) noexcept
    {
        this->m_maximum_heap_overflow_bytes = bytes;
    }

    void ArenaLifetimeState::return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept
    {
        if (buffer_pointer == nullptr)
            return;

        if (this->is_attached())
        {
            this->m_return_callback(this->m_owner_context, buffer_pointer, slot_index, allocation_size, is_heap_fallback);
            return;
        }

        if (is_heap_fallback)
        {
            std::free(buffer_pointer);
            this->release_heap_overflow(allocation_size);
        }
    }

    void ArenaLifetimeState::attach_recycler(void *owner_context, SlotReturnCallback const return_callback) noexcept
    {
        this->m_owner_context = owner_context;
        this->m_return_callback = return_callback;
    }

    void ArenaLifetimeState::detach_recycler() noexcept
    {
        this->m_owner_context = nullptr;
        this->m_return_callback = nullptr;
    }

    bool ArenaLifetimeState::is_attached() const noexcept
    {
        return ((this->m_owner_context != nullptr) && (this->m_return_callback != nullptr));
    }

} // namespace sss::communication::core
