#include "arena/slot_descriptor.hpp"

#include <cstdlib>
#include <utility>

namespace sss::communication::core
{
    SlotDescriptor::SlotDescriptor()
        : m_buffer_pointer(nullptr),
          m_slot_index(0),
          m_allocation_size(0),
          m_is_heap_fallback(false),
          m_lifetime_state(nullptr)
    {
    }

    SlotDescriptor::SlotDescriptor(uint8_t *buffer_pointer, std::size_t slot_index, std::size_t allocation_size, bool is_heap_fallback, std::shared_ptr<ArenaLifetimeState> lifetime_state)
        : m_buffer_pointer(buffer_pointer),
          m_slot_index(slot_index),
          m_allocation_size(allocation_size),
          m_is_heap_fallback(is_heap_fallback),
          m_lifetime_state(std::move(lifetime_state))
    {
    }

    SlotDescriptor::~SlotDescriptor()
    {
        this->reset();
    }

    SlotDescriptor::SlotDescriptor(SlotDescriptor &&other) noexcept
        : m_buffer_pointer(other.m_buffer_pointer),
          m_slot_index(other.m_slot_index),
          m_allocation_size(other.m_allocation_size),
          m_is_heap_fallback(other.m_is_heap_fallback),
          m_lifetime_state(std::move(other.m_lifetime_state))
    {
        other.m_buffer_pointer = nullptr;
        other.m_slot_index = 0;
        other.m_allocation_size = 0;
        other.m_is_heap_fallback = false;
        other.m_lifetime_state = nullptr;
    }

    SlotDescriptor &SlotDescriptor::operator=(SlotDescriptor &&other) noexcept
    {
        if (this != &other)
        {
            this->reset();
            this->m_buffer_pointer = other.m_buffer_pointer;
            this->m_slot_index = other.m_slot_index;
            this->m_allocation_size = other.m_allocation_size;
            this->m_is_heap_fallback = other.m_is_heap_fallback;
            this->m_lifetime_state = std::move(other.m_lifetime_state);

            other.m_buffer_pointer = nullptr;
            other.m_slot_index = 0;
            other.m_allocation_size = 0;
            other.m_is_heap_fallback = false;
            other.m_lifetime_state = nullptr;
        }
        return *this;
    }

    bool SlotDescriptor::is_valid() const noexcept
    {
        return (this->m_buffer_pointer != nullptr);
    }

    uint8_t *SlotDescriptor::buffer_pointer() const noexcept
    {
        return this->m_buffer_pointer;
    }

    std::size_t SlotDescriptor::slot_index() const noexcept
    {
        return this->m_slot_index;
    }

    std::size_t SlotDescriptor::allocation_size() const noexcept
    {
        return this->m_allocation_size;
    }

    bool SlotDescriptor::is_heap_fallback() const noexcept
    {
        return this->m_is_heap_fallback;
    }

    std::shared_ptr<ArenaLifetimeState> const &SlotDescriptor::lifetime_state() const noexcept
    {
        return this->m_lifetime_state;
    }

    uint8_t *SlotDescriptor::release() noexcept
    {
        uint8_t *released_pointer = this->m_buffer_pointer;
        this->m_buffer_pointer = nullptr;
        this->m_slot_index = 0;
        this->m_allocation_size = 0;
        this->m_is_heap_fallback = false;
        this->m_lifetime_state.reset();
        return released_pointer;
    }

    void SlotDescriptor::reset() noexcept
    {
        if (this->m_buffer_pointer != nullptr)
        {
            if (this->m_lifetime_state != nullptr)
                this->m_lifetime_state->return_slot(this->m_buffer_pointer, this->m_slot_index, this->m_allocation_size, this->m_is_heap_fallback);
            else if (this->m_is_heap_fallback)
                std::free(this->m_buffer_pointer);
        }
        this->m_buffer_pointer = nullptr;
        this->m_slot_index = 0;
        this->m_allocation_size = 0;
        this->m_is_heap_fallback = false;
        this->m_lifetime_state.reset();
    }
} // namespace sss::communication::core
