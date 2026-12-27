#include "reassembly/reassembly_context.hpp"

#include <algorithm>
#include <cstring>
#include <utility>

namespace sss::communication::core
{
    ReassemblyContext::ReassemblyContext()
        : m_chunk_pool(nullptr),
          m_sequence_number(0),
          m_total_chunks(0),
          m_subject_storage(),
          m_subject_length(0),
          m_has_chunk_zero(false),
          m_reliability_mode(ReliabilityMode::UNRELIABLE),
          m_timestamp_milliseconds(0),
          m_creation_time(),
          m_last_activity_time(),
          m_stream_handle(TransportHandle::INVALID),
          m_inline_chunk_threshold(MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY),
          m_maximum_message_size_bytes(DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES),
          m_fallback_chunk(),
          m_inline_chunks(),
          m_overflow_chunks(),
          m_use_overflow_storage(false),
          m_allow_dynamic_chunk_growth(true),
          m_total_payload_size(0),
          m_received_chunks_count(0),
          m_is_pooled(false)
    {
    }

    ReassemblyContext::ReassemblyContext(ReassemblyChunkPool *chunk_pool, uint64_t sequence_number, uint32_t total_chunks, ReliabilityMode reliability_mode, TransportHandle stream_handle, uint32_t inline_chunk_threshold, std::size_t maximum_message_size_bytes, std::chrono::steady_clock::time_point creation_time)
        : m_chunk_pool(chunk_pool),
          m_sequence_number(sequence_number),
          m_total_chunks(total_chunks),
          m_subject_storage(),
          m_subject_length(0),
          m_has_chunk_zero(false),
          m_reliability_mode(reliability_mode),
          m_timestamp_milliseconds(0),
          m_creation_time(creation_time),
          m_last_activity_time(creation_time),
          m_stream_handle(stream_handle),
          m_inline_chunk_threshold(inline_chunk_threshold),
          m_maximum_message_size_bytes(maximum_message_size_bytes),
          m_fallback_chunk(),
          m_inline_chunks(),
          m_overflow_chunks(),
          m_use_overflow_storage(((total_chunks > inline_chunk_threshold) || (total_chunks > MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY))),
          m_allow_dynamic_chunk_growth(true),
          m_total_payload_size(0),
          m_received_chunks_count(0),
          m_is_pooled(false)
    {
        if (this->m_use_overflow_storage)
            this->m_overflow_chunks.resize(total_chunks);
    }

    ReassemblyContext::~ReassemblyContext()
    {
        this->release_slots();
    }

    ReassemblyContext::ReassemblyContext(ReassemblyContext &&other) noexcept
        : m_chunk_pool(other.m_chunk_pool),
          m_sequence_number(other.m_sequence_number),
          m_total_chunks(other.m_total_chunks),
          m_subject_storage(),
          m_subject_length(other.m_subject_length),
          m_has_chunk_zero(other.m_has_chunk_zero),
          m_reliability_mode(other.m_reliability_mode),
          m_timestamp_milliseconds(other.m_timestamp_milliseconds),
          m_creation_time(other.m_creation_time),
          m_last_activity_time(other.m_last_activity_time),
          m_stream_handle(other.m_stream_handle),
          m_inline_chunk_threshold(other.m_inline_chunk_threshold),
          m_maximum_message_size_bytes(other.m_maximum_message_size_bytes),
          m_fallback_chunk(std::move(other.m_fallback_chunk)),
          m_inline_chunks(std::move(other.m_inline_chunks)),
          m_overflow_chunks(std::move(other.m_overflow_chunks)),
          m_use_overflow_storage(other.m_use_overflow_storage),
          m_allow_dynamic_chunk_growth(other.m_allow_dynamic_chunk_growth),
          m_total_payload_size(other.m_total_payload_size),
          m_received_chunks_count(other.m_received_chunks_count),
          m_is_pooled(other.m_is_pooled)
    {
        if (other.m_subject_length > 0)
            std::memcpy(this->m_subject_storage.data(), other.m_subject_storage.data(), other.m_subject_length);

        other.m_chunk_pool = nullptr;
        other.m_sequence_number = 0;
        other.m_total_chunks = 0;
        other.m_subject_length = 0;
        other.m_has_chunk_zero = false;
        other.m_timestamp_milliseconds = 0;
        other.m_use_overflow_storage = false;
        other.m_allow_dynamic_chunk_growth = true;
        other.m_total_payload_size = 0;
        other.m_received_chunks_count = 0;
        other.m_stream_handle = TransportHandle::INVALID;
        other.m_is_pooled = false;
        other.m_inline_chunks.fill(BufferedChunk{});
        other.m_overflow_chunks.clear();
        other.m_fallback_chunk = BufferedChunk{};
    }

    ReassemblyContext &ReassemblyContext::operator=(ReassemblyContext &&other) noexcept
    {
        if (this != &other)
        {
            this->release_slots();

            this->m_chunk_pool = other.m_chunk_pool;
            this->m_sequence_number = other.m_sequence_number;
            this->m_total_chunks = other.m_total_chunks;
            this->m_subject_length = other.m_subject_length;
            if (other.m_subject_length > 0)
                std::memcpy(this->m_subject_storage.data(), other.m_subject_storage.data(), other.m_subject_length);
            this->m_has_chunk_zero = other.m_has_chunk_zero;
            this->m_reliability_mode = other.m_reliability_mode;
            this->m_timestamp_milliseconds = other.m_timestamp_milliseconds;
            this->m_creation_time = other.m_creation_time;
            this->m_last_activity_time = other.m_last_activity_time;
            this->m_stream_handle = other.m_stream_handle;
            this->m_inline_chunk_threshold = other.m_inline_chunk_threshold;
            this->m_maximum_message_size_bytes = other.m_maximum_message_size_bytes;
            this->m_fallback_chunk = std::move(other.m_fallback_chunk);
            this->m_inline_chunks = std::move(other.m_inline_chunks);
            this->m_overflow_chunks = std::move(other.m_overflow_chunks);
            this->m_use_overflow_storage = other.m_use_overflow_storage;
            this->m_allow_dynamic_chunk_growth = other.m_allow_dynamic_chunk_growth;
            this->m_total_payload_size = other.m_total_payload_size;
            this->m_received_chunks_count = other.m_received_chunks_count;
            this->m_is_pooled = other.m_is_pooled;

            other.m_chunk_pool = nullptr;
            other.m_sequence_number = 0;
            other.m_total_chunks = 0;
            other.m_subject_length = 0;
            other.m_has_chunk_zero = false;
            other.m_timestamp_milliseconds = 0;
            other.m_use_overflow_storage = false;
            other.m_allow_dynamic_chunk_growth = true;
            other.m_total_payload_size = 0;
            other.m_received_chunks_count = 0;
            other.m_stream_handle = TransportHandle::INVALID;
            other.m_is_pooled = false;
            other.m_inline_chunks.fill(BufferedChunk{});
            other.m_overflow_chunks.clear();
            other.m_fallback_chunk = BufferedChunk{};
        }
        return *this;
    }

    bool ReassemblyContext::add_chunk(uint32_t const chunk_index, uint8_t const *payload_data, std::size_t const payload_size, std::optional<std::string_view> subject, int64_t const timestamp_milliseconds)
    {
        if (chunk_index >= this->m_total_chunks)
            return false;

        if (this->m_use_overflow_storage)
        {
            if (this->m_overflow_chunks.size() != this->m_total_chunks)
            {
                if (!this->m_allow_dynamic_chunk_growth && (this->m_total_chunks > this->m_overflow_chunks.capacity()))
                    return false;
                this->m_overflow_chunks.resize(this->m_total_chunks);
            }
            if (chunk_index >= this->m_overflow_chunks.size())
                return false;
        }
        else if (chunk_index >= MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY)
        {
            return false;
        }

        BufferedChunk &chunk = this->get_buffered_chunk(chunk_index);

        if (!chunk.received)
        {
            if ((payload_size > this->m_maximum_message_size_bytes) || (this->m_total_payload_size > (this->m_maximum_message_size_bytes - payload_size)))
                return false;

            if (chunk_index == 0)
            {
                if (!subject.has_value() || subject.value().empty() || (subject.value().size() > MAXIMUM_SUBJECT_LENGTH))
                    return false;
            }
            else if (subject.has_value())
            {
                return false;
            }

            if (payload_size > 0)
            {
                if ((payload_data == nullptr) || (this->m_chunk_pool == nullptr))
                    return false;

                ChunkSlot slot = this->m_chunk_pool->acquire_slot(payload_size);
                if (slot.buffer_pointer == nullptr)
                    return false;

                std::memcpy(slot.buffer_pointer, payload_data, payload_size);
                chunk.chunk_slot = slot;
                chunk.payload_size = payload_size;
                this->m_total_payload_size += payload_size;
            }
            else
            {
                chunk.payload_size = 0;
            }

            if (chunk_index == 0)
            {
                std::string_view const subject_view = subject.value();
                std::memcpy(this->m_subject_storage.data(), subject_view.data(), subject_view.size());
                this->m_subject_length = subject_view.size();
                this->m_has_chunk_zero = true;
                this->m_timestamp_milliseconds = timestamp_milliseconds;
            }
            chunk.received = true;
            ++this->m_received_chunks_count;
        }
        return true;
    }

    void ReassemblyContext::release_slots() noexcept
    {
        if (this->m_chunk_pool != nullptr)
        {
            for (auto &inline_chunk : this->m_inline_chunks)
            {
                if (inline_chunk.chunk_slot.buffer_pointer != nullptr)
                    this->m_chunk_pool->return_slot(inline_chunk.chunk_slot);
                inline_chunk = BufferedChunk{};
            }

            for (auto &overflow_chunk : this->m_overflow_chunks)
                if (overflow_chunk.chunk_slot.buffer_pointer != nullptr)
                    this->m_chunk_pool->return_slot(overflow_chunk.chunk_slot);

            if (this->m_fallback_chunk.chunk_slot.buffer_pointer != nullptr)
            {
                this->m_chunk_pool->return_slot(this->m_fallback_chunk.chunk_slot);
                this->m_fallback_chunk = BufferedChunk{};
            }
        }
        else
        {
            for (auto &inline_chunk : this->m_inline_chunks)
            {
                if ((inline_chunk.chunk_slot.buffer_pointer != nullptr) && inline_chunk.chunk_slot.is_heap_fallback)
                    delete[] inline_chunk.chunk_slot.buffer_pointer;
                inline_chunk = BufferedChunk{};
            }

            for (auto &overflow_chunk : this->m_overflow_chunks)
                if ((overflow_chunk.chunk_slot.buffer_pointer != nullptr) && overflow_chunk.chunk_slot.is_heap_fallback)
                    delete[] overflow_chunk.chunk_slot.buffer_pointer;

            if ((this->m_fallback_chunk.chunk_slot.buffer_pointer != nullptr) && this->m_fallback_chunk.chunk_slot.is_heap_fallback)
            {
                delete[] this->m_fallback_chunk.chunk_slot.buffer_pointer;
                this->m_fallback_chunk = BufferedChunk{};
            }
        }
        this->m_overflow_chunks.clear();
        this->m_total_payload_size = 0;
        this->m_received_chunks_count = 0;
    }

    void ReassemblyContext::reserve_chunk_capacity(uint32_t const preallocated_chunk_capacity, bool const allow_dynamic_growth)
    {
        this->m_allow_dynamic_chunk_growth = allow_dynamic_growth;
        if (preallocated_chunk_capacity > 0U)
            this->m_overflow_chunks.reserve(preallocated_chunk_capacity);
    }

    std::size_t ReassemblyContext::overflow_chunk_capacity() const noexcept
    {
        return this->m_overflow_chunks.capacity();
    }

    bool ReassemblyContext::reset(ReassemblyChunkPool *chunk_pool, uint64_t sequence_number, uint32_t total_chunks, ReliabilityMode reliability_mode, TransportHandle stream_handle, uint32_t inline_chunk_threshold, std::size_t maximum_message_size_bytes, std::chrono::steady_clock::time_point creation_time)
    {
        this->release_slots();

        this->m_chunk_pool = chunk_pool;
        this->m_sequence_number = sequence_number;
        this->m_total_chunks = total_chunks;
        this->m_subject_length = 0;
        this->m_has_chunk_zero = false;
        this->m_reliability_mode = reliability_mode;
        this->m_timestamp_milliseconds = 0;
        this->m_creation_time = creation_time;
        this->m_last_activity_time = creation_time;
        this->m_stream_handle = stream_handle;
        this->m_inline_chunk_threshold = inline_chunk_threshold;
        this->m_maximum_message_size_bytes = maximum_message_size_bytes;
        this->m_use_overflow_storage = ((total_chunks > inline_chunk_threshold) || (total_chunks > MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY));
        if (this->m_use_overflow_storage)
        {
            if (!this->m_allow_dynamic_chunk_growth && (total_chunks > this->m_overflow_chunks.capacity()))
            {
                this->m_total_chunks = 0;
                this->m_use_overflow_storage = false;
                this->m_overflow_chunks.clear();
                return false;
            }
            this->m_overflow_chunks.resize(total_chunks);
        }
        this->m_total_payload_size = 0;
        this->m_received_chunks_count = 0;
        this->m_inline_chunks.fill(BufferedChunk{});
        this->m_fallback_chunk = BufferedChunk{};
        return true;
    }

    bool ReassemblyContext::is_complete() const noexcept
    {
        return ((this->m_total_chunks > 0) && this->m_has_chunk_zero && (this->m_received_chunks_count == this->m_total_chunks));
    }

    BufferedChunk &ReassemblyContext::get_buffered_chunk(std::size_t const index) noexcept
    {
        if (!this->m_use_overflow_storage)
        {
            if (index >= MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY)
                return this->m_fallback_chunk;
            return this->m_inline_chunks[index];
        }
        if (index >= this->m_overflow_chunks.size())
            return this->m_fallback_chunk;
        return this->m_overflow_chunks[index];
    }

    BufferedChunk const &ReassemblyContext::get_buffered_chunk(std::size_t const index) const noexcept
    {
        if (!this->m_use_overflow_storage)
        {
            if (index >= MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY)
                return this->m_fallback_chunk;
            return this->m_inline_chunks[index];
        }
        if (index >= this->m_overflow_chunks.size())
            return this->m_fallback_chunk;
        return this->m_overflow_chunks[index];
    }

    bool ReassemblyContext::is_pooled() const noexcept
    {
        return this->m_is_pooled;
    }

    void ReassemblyContext::set_pooled(bool const pooled) noexcept
    {
        this->m_is_pooled = pooled;
    }

    std::string_view ReassemblyContext::subject() const noexcept
    {
        return {this->m_subject_storage.data(), this->m_subject_length};
    }

    bool ReassemblyContext::has_chunk_zero() const noexcept
    {
        return this->m_has_chunk_zero;
    }

    uint32_t ReassemblyContext::total_chunks() const noexcept
    {
        return this->m_total_chunks;
    }

    std::size_t ReassemblyContext::received_chunks_count() const noexcept
    {
        return this->m_received_chunks_count;
    }

    std::size_t ReassemblyContext::total_payload_size() const noexcept
    {
        return this->m_total_payload_size;
    }

    bool ReassemblyContext::has_received_chunk(uint32_t const chunk_index) const noexcept
    {
        if (chunk_index >= this->m_total_chunks)
            return false;
        return this->get_buffered_chunk(chunk_index).received;
    }

    ReliabilityMode ReassemblyContext::reliability_mode() const noexcept
    {
        return this->m_reliability_mode;
    }

    std::chrono::steady_clock::time_point ReassemblyContext::creation_time() const noexcept
    {
        return this->m_creation_time;
    }

    std::chrono::steady_clock::time_point ReassemblyContext::last_activity_time() const noexcept
    {
        return this->m_last_activity_time;
    }

    void ReassemblyContext::update_last_activity_time(std::chrono::steady_clock::time_point const activity_time) noexcept
    {
        if (activity_time > this->m_last_activity_time)
            this->m_last_activity_time = activity_time;
    }

    TransportHandle ReassemblyContext::stream_handle() const noexcept
    {
        return this->m_stream_handle;
    }

    bool ReassemblyContext::assemble_into_slot(MemoryArena &arena, SlotDescriptor &output_slot, std::size_t &payload_size_output, int64_t &timestamp_milliseconds_output) noexcept
    {
        if (!this->is_complete())
            return false;

        std::size_t const total_payload_size = this->m_total_payload_size;
        payload_size_output = total_payload_size;
        timestamp_milliseconds_output = this->m_timestamp_milliseconds;

        if (total_payload_size == 0)
        {
            output_slot.reset();
            this->release_slots();
            return true;
        }

        SlotDescriptor message_slot = arena.acquire_slot(total_payload_size);
        if (!message_slot.is_valid())
        {
            if (this->m_reliability_mode == ReliabilityMode::UNRELIABLE)
                this->release_slots();
            return false;
        }

        uint8_t *destination_buffer = message_slot.buffer_pointer();
        std::size_t write_offset = 0;

        for (std::size_t index = 0; index < this->m_total_chunks; ++index)
        {
            BufferedChunk const &chunk = this->get_buffered_chunk(index);
            if ((chunk.payload_size > 0) && (chunk.chunk_slot.buffer_pointer != nullptr))
            {
                std::memcpy((destination_buffer + write_offset), chunk.chunk_slot.buffer_pointer, chunk.payload_size);
                write_offset += chunk.payload_size;
            }
        }

        output_slot = std::move(message_slot);
        this->release_slots();
        return true;
    }

    bool ReassemblyContext::assemble_into_buffer(uint8_t *destination_buffer, std::size_t const destination_capacity, std::size_t &payload_index_output, std::size_t &payload_size_output, int64_t &timestamp_milliseconds_output) noexcept
    {
        if (!this->is_complete() || (destination_buffer == nullptr) || (this->m_subject_length == 0))
            return false;

        if ((this->m_subject_length > destination_capacity) || (this->m_total_payload_size > (destination_capacity - this->m_subject_length)))
            return false;

        std::memcpy(destination_buffer, this->m_subject_storage.data(), this->m_subject_length);

        std::size_t write_offset = this->m_subject_length;
        for (std::size_t chunk_index = 0; chunk_index < this->m_total_chunks; ++chunk_index)
        {
            BufferedChunk const &chunk = this->get_buffered_chunk(chunk_index);
            if ((chunk.payload_size > 0) && (chunk.chunk_slot.buffer_pointer != nullptr))
            {
                std::memcpy((destination_buffer + write_offset), chunk.chunk_slot.buffer_pointer, chunk.payload_size);
                write_offset += chunk.payload_size;
            }
        }

        payload_index_output = this->m_subject_length;
        payload_size_output = this->m_total_payload_size;
        timestamp_milliseconds_output = this->m_timestamp_milliseconds;

        this->release_slots();
        return true;
    }
} // namespace sss::communication::core
