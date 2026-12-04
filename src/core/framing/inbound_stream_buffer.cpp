#include "framing/inbound_stream_buffer.hpp"

#include <algorithm>
#include <cstring>
#include <limits>

namespace sss::communication::core
{
    InboundStreamBuffer::InboundStreamBuffer()
        : m_storage(),
          m_read_offset(0),
          m_allow_dynamic_growth(true)
    {
    }

    InboundStreamBuffer::InboundStreamBuffer(InboundStreamBuffer &&other) noexcept
        : m_storage(std::move(other.m_storage)),
          m_read_offset(other.m_read_offset),
          m_allow_dynamic_growth(other.m_allow_dynamic_growth)
    {
        other.m_storage.clear();
        other.m_read_offset = 0;
        other.m_allow_dynamic_growth = true;
    }

    InboundStreamBuffer &InboundStreamBuffer::operator=(InboundStreamBuffer &&other) noexcept
    {
        if (this != &other)
        {
            this->m_storage = std::move(other.m_storage);
            this->m_read_offset = other.m_read_offset;
            this->m_allow_dynamic_growth = other.m_allow_dynamic_growth;
            other.m_storage.clear();
            other.m_read_offset = 0;
            other.m_allow_dynamic_growth = true;
        }
        return *this;
    }

    bool InboundStreamBuffer::empty() const noexcept
    {
        return (this->m_read_offset >= this->m_storage.size());
    }

    std::size_t InboundStreamBuffer::size() const noexcept
    {
        return ((this->m_storage.size() > this->m_read_offset) ? (this->m_storage.size() - this->m_read_offset) : 0);
    }

    uint8_t const *InboundStreamBuffer::data() const noexcept
    {
        return (this->m_storage.data() + this->m_read_offset);
    }

    bool InboundStreamBuffer::append(uint8_t const *source_bytes, std::size_t const byte_length, std::size_t const maximum_capacity) noexcept
    {
        if (byte_length == 0)
            return true;

        std::size_t const current_active_size = this->size();
        if (byte_length > (std::numeric_limits<std::size_t>::max() - current_active_size))
            return false;

        if (source_bytes == nullptr)
            return false;

        std::size_t const effective_maximum_capacity = (this->m_allow_dynamic_growth ? maximum_capacity : std::min<std::size_t>(maximum_capacity, this->m_storage.capacity()));
        if ((byte_length > effective_maximum_capacity) || (current_active_size > (effective_maximum_capacity - byte_length)))
            return false;

        if (this->empty())
        {
            this->m_storage.clear();
            this->m_read_offset = 0;
        }
        else if ((this->m_read_offset > 0) && ((this->m_read_offset >= (this->m_storage.size() / 2)) || (byte_length > ((effective_maximum_capacity > this->m_storage.size()) ? (effective_maximum_capacity - this->m_storage.size()) : 0))))
        {
            std::size_t const remaining_bytes = (this->m_storage.size() - this->m_read_offset);
            std::memmove(this->m_storage.data(), (this->m_storage.data() + this->m_read_offset), remaining_bytes);
            this->m_storage.resize(remaining_bytes);
            this->m_read_offset = 0;
        }

        std::size_t const previous_size = this->m_storage.size();
        if ((previous_size > effective_maximum_capacity) || (byte_length > (effective_maximum_capacity - previous_size)))
            return false;
        this->m_storage.resize(previous_size + byte_length);
        std::memcpy((this->m_storage.data() + previous_size), source_bytes, byte_length);
        return true;
    }

    void InboundStreamBuffer::consume(std::size_t const byte_length) noexcept
    {
        if (byte_length >= this->size())
        {
            this->m_storage.clear();
            this->m_read_offset = 0;
            return;
        }
        this->m_read_offset += byte_length;
    }

    void InboundStreamBuffer::clear() noexcept
    {
        this->m_storage.clear();
        this->m_read_offset = 0;
    }

    void InboundStreamBuffer::reserve(std::size_t const capacity_bytes, bool const allow_dynamic_growth)
    {
        this->m_allow_dynamic_growth = allow_dynamic_growth;
        if (capacity_bytes > this->m_storage.capacity())
            this->m_storage.reserve(capacity_bytes);
    }

    std::size_t InboundStreamBuffer::capacity() const noexcept
    {
        return this->m_storage.capacity();
    }
} // namespace sss::communication::core
