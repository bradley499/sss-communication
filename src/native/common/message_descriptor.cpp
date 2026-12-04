#include "common/message_descriptor.hpp"
#include "hash_utility.hpp"

#include <utility>

namespace sss::communication
{
    MessageDescriptor::MessageDescriptor()
        : m_buffer_pointer(nullptr),
          m_wire_offset(0U),
          m_wire_length(0U),
          m_varint_length(0U),
          m_frame_payload_length(0U),
          m_buffer_token(core::INVALID_BUFFER_TOKEN),
          m_backing_storage_pin(nullptr),
          m_retired_tokens(nullptr),
          m_sequence_number(0ULL),
          m_chunk_index(0U),
          m_total_chunks(0U),
          m_reliability_mode(ReliabilityMode::UNRELIABLE),
          m_creation_time(),
          m_is_terminal_chunk(false),
          m_subject(),
          m_source_node_identifier{},
          m_subject_hash(0ULL),
          m_is_pooled(false)
    {
    }

    MessageDescriptor::MessageDescriptor(core::LeasedBuffer &&leased_buffer, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, std::shared_ptr<RetiredBufferTokenQueue> retired_tokens, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier)
        : m_buffer_pointer(leased_buffer.data),
          m_wire_offset(wire_offset),
          m_wire_length(wire_length),
          m_varint_length(varint_length),
          m_frame_payload_length(((wire_length >= varint_length) ? (wire_length - varint_length) : 0U)),
          m_buffer_token(leased_buffer.token),
          m_backing_storage_pin(std::move(leased_buffer.storage_pin)),
          m_retired_tokens(std::move(retired_tokens)),
          m_sequence_number(sequence_number),
          m_chunk_index(chunk_index),
          m_total_chunks(total_chunks),
          m_reliability_mode(reliability_mode),
          m_creation_time(creation_time),
          m_is_terminal_chunk(is_terminal_chunk),
          m_subject(subject),
          m_source_node_identifier(source_node_identifier),
          m_subject_hash(core::hash_utility::compute_fnv1a_64(subject)),
          m_is_pooled(false)
    {
        leased_buffer.data = nullptr;
        leased_buffer.token = core::INVALID_BUFFER_TOKEN;
    }

    MessageDescriptor::~MessageDescriptor()
    {
        this->release();
    }

    MessageDescriptor::MessageDescriptor(MessageDescriptor &&other) noexcept
        : m_buffer_pointer(other.m_buffer_pointer),
          m_wire_offset(other.m_wire_offset),
          m_wire_length(other.m_wire_length),
          m_varint_length(other.m_varint_length),
          m_frame_payload_length(other.m_frame_payload_length),
          m_buffer_token(other.m_buffer_token),
          m_backing_storage_pin(std::move(other.m_backing_storage_pin)),
          m_retired_tokens(std::move(other.m_retired_tokens)),
          m_sequence_number(other.m_sequence_number),
          m_chunk_index(other.m_chunk_index),
          m_total_chunks(other.m_total_chunks),
          m_reliability_mode(other.m_reliability_mode),
          m_creation_time(other.m_creation_time),
          m_is_terminal_chunk(other.m_is_terminal_chunk),
          m_subject(std::move(other.m_subject)),
          m_source_node_identifier(other.m_source_node_identifier),
          m_subject_hash(other.m_subject_hash),
          m_is_pooled(false)
    {
        other.m_buffer_pointer = nullptr;
        other.m_wire_offset = 0U;
        other.m_wire_length = 0U;
        other.m_varint_length = 0U;
        other.m_frame_payload_length = 0U;
        other.m_buffer_token = core::INVALID_BUFFER_TOKEN;
        other.m_sequence_number = 0ULL;
        other.m_chunk_index = 0U;
        other.m_total_chunks = 0U;
        other.m_is_terminal_chunk = false;
        other.m_source_node_identifier.fill(0U);
        other.m_subject_hash = 0ULL;
    }

    MessageDescriptor &MessageDescriptor::operator=(MessageDescriptor &&other) noexcept
    {
        if (this != &other)
        {
            this->release();

            this->m_buffer_pointer = other.m_buffer_pointer;
            this->m_wire_offset = other.m_wire_offset;
            this->m_wire_length = other.m_wire_length;
            this->m_varint_length = other.m_varint_length;
            this->m_frame_payload_length = other.m_frame_payload_length;
            this->m_buffer_token = other.m_buffer_token;
            this->m_backing_storage_pin = std::move(other.m_backing_storage_pin);
            this->m_retired_tokens = std::move(other.m_retired_tokens);
            this->m_sequence_number = other.m_sequence_number;
            this->m_chunk_index = other.m_chunk_index;
            this->m_total_chunks = other.m_total_chunks;
            this->m_reliability_mode = other.m_reliability_mode;
            this->m_creation_time = other.m_creation_time;
            this->m_is_terminal_chunk = other.m_is_terminal_chunk;
            this->m_subject = std::move(other.m_subject);
            this->m_source_node_identifier = other.m_source_node_identifier;
            this->m_subject_hash = other.m_subject_hash;

            other.m_buffer_pointer = nullptr;
            other.m_wire_offset = 0U;
            other.m_wire_length = 0U;
            other.m_varint_length = 0U;
            other.m_frame_payload_length = 0U;
            other.m_buffer_token = core::INVALID_BUFFER_TOKEN;
            other.m_sequence_number = 0ULL;
            other.m_chunk_index = 0U;
            other.m_total_chunks = 0U;
            other.m_is_terminal_chunk = false;
            other.m_source_node_identifier.fill(0U);
            other.m_subject_hash = 0ULL;
        }
        return *this;
    }

    uint8_t *MessageDescriptor::buffer_pointer() const noexcept
    {
        return this->m_buffer_pointer;
    }

    uint8_t *MessageDescriptor::wire_pointer() const noexcept
    {
        return ((this->m_buffer_pointer != nullptr) ? (this->m_buffer_pointer + this->m_wire_offset) : nullptr);
    }

    uint8_t *MessageDescriptor::frame_payload_pointer() const noexcept
    {
        return ((this->m_buffer_pointer != nullptr) ? ((this->m_buffer_pointer + this->m_wire_offset) + this->m_varint_length) : nullptr);
    }

    std::size_t MessageDescriptor::wire_length() const noexcept
    {
        return this->m_wire_length;
    }

    std::size_t MessageDescriptor::frame_payload_length() const noexcept
    {
        return this->m_frame_payload_length;
    }

    uint64_t MessageDescriptor::sequence_number() const noexcept
    {
        return this->m_sequence_number;
    }

    uint32_t MessageDescriptor::chunk_index() const noexcept
    {
        return this->m_chunk_index;
    }

    uint32_t MessageDescriptor::total_chunks() const noexcept
    {
        return this->m_total_chunks;
    }

    ReliabilityMode MessageDescriptor::reliability_mode() const noexcept
    {
        return this->m_reliability_mode;
    }

    std::chrono::steady_clock::time_point MessageDescriptor::creation_time() const noexcept
    {
        return this->m_creation_time;
    }

    bool MessageDescriptor::is_terminal_chunk() const noexcept
    {
        return this->m_is_terminal_chunk;
    }

    std::string const &MessageDescriptor::subject() const noexcept
    {
        return this->m_subject;
    }

    void MessageDescriptor::set_subject(std::string const &subject)
    {
        this->m_subject = subject;
        this->m_subject_hash = core::hash_utility::compute_fnv1a_64(this->m_subject);
    }

    uint64_t MessageDescriptor::subject_hash() const noexcept
    {
        return this->m_subject_hash;
    }

    void MessageDescriptor::set_subject_hash(uint64_t const subject_hash) noexcept
    {
        this->m_subject_hash = subject_hash;
    }

    void MessageDescriptor::update_subject_hash(std::string_view const subject) noexcept
    {
        this->m_subject_hash = core::hash_utility::compute_fnv1a_64(subject);
    }

    NodeIdentifier const &MessageDescriptor::source_node_identifier() const noexcept
    {
        return this->m_source_node_identifier;
    }

    bool MessageDescriptor::is_pooled() const noexcept
    {
        return this->m_is_pooled;
    }

    void MessageDescriptor::set_pooled(bool const pooled) noexcept
    {
        this->m_is_pooled = pooled;
    }

    void MessageDescriptor::release() noexcept
    {
        this->m_backing_storage_pin.reset();
        if ((this->m_buffer_token != core::INVALID_BUFFER_TOKEN) && (this->m_retired_tokens != nullptr))
        {
            std::lock_guard<std::mutex> retired_lock(this->m_retired_tokens->mutex);
            this->m_retired_tokens->tokens.push_back(this->m_buffer_token);
        }
        this->m_retired_tokens.reset();

        this->m_buffer_pointer = nullptr;
        this->m_wire_offset = 0U;
        this->m_wire_length = 0U;
        this->m_varint_length = 0U;
        this->m_frame_payload_length = 0U;
        this->m_buffer_token = core::INVALID_BUFFER_TOKEN;
        this->m_sequence_number = 0ULL;
        this->m_chunk_index = 0U;
        this->m_total_chunks = 0U;
        this->m_is_terminal_chunk = false;
        this->m_subject.clear();
        this->m_subject_hash = 0ULL;
    }

    void MessageDescriptor::reset(core::LeasedBuffer &&leased_buffer, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, std::shared_ptr<RetiredBufferTokenQueue> retired_tokens, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier)
    {
        this->m_backing_storage_pin.reset();
        if ((this->m_buffer_token != core::INVALID_BUFFER_TOKEN) && (this->m_retired_tokens != nullptr))
        {
            std::lock_guard<std::mutex> retired_lock(this->m_retired_tokens->mutex);
            this->m_retired_tokens->tokens.push_back(this->m_buffer_token);
        }

        this->m_buffer_pointer = leased_buffer.data;
        this->m_wire_offset = wire_offset;
        this->m_wire_length = wire_length;
        this->m_varint_length = varint_length;
        this->m_frame_payload_length = ((wire_length >= varint_length) ? (wire_length - varint_length) : 0U);
        this->m_buffer_token = leased_buffer.token;
        this->m_backing_storage_pin = std::move(leased_buffer.storage_pin);
        this->m_retired_tokens = std::move(retired_tokens);
        this->m_sequence_number = sequence_number;
        this->m_chunk_index = chunk_index;
        this->m_total_chunks = total_chunks;
        this->m_reliability_mode = reliability_mode;
        this->m_creation_time = creation_time;
        this->m_is_terminal_chunk = is_terminal_chunk;
        this->m_subject = subject;
        this->m_source_node_identifier = source_node_identifier;
        this->m_subject_hash = core::hash_utility::compute_fnv1a_64(subject);

        leased_buffer.data = nullptr;
        leased_buffer.token = core::INVALID_BUFFER_TOKEN;
    }
} // namespace sss::communication
