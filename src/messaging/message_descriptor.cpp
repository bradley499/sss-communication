#include "messaging/message_descriptor.hpp"
#include "utility/hash_utility.hpp"
#include <algorithm>
#include <utility>

namespace sss::communication
{
    MessageDescriptor::MessageDescriptor()
        : m_slot_descriptor(),
          m_storage_reference(nullptr),
          m_wire_offset(0),
          m_wire_length(0),
          m_varint_length(0),
          m_frame_payload_length(0),
          m_sequence_number(0),
          m_chunk_index(0),
          m_total_chunks(0),
          m_reliability_mode(ReliabilityMode::UNRELIABLE),
          m_creation_time(std::chrono::steady_clock::now()),
          m_is_terminal_chunk(false),
          m_subject(),
          m_source_node_identifier(),
          m_subject_hash(0),
          m_target_filter(TargetFilter::ALL),
          m_is_pooled(false)
    {
    }

    MessageDescriptor::MessageDescriptor(SlotDescriptor &&slot, std::shared_ptr<uint8_t const[]> storage_reference, std::size_t wire_offset, std::size_t wire_length, std::size_t varint_length, std::size_t frame_payload_length, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, ReliabilityMode reliability_mode, std::chrono::steady_clock::time_point creation_time, bool is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier)
        : m_slot_descriptor(std::move(slot)),
          m_storage_reference(std::move(storage_reference)),
          m_wire_offset(wire_offset),
          m_wire_length(wire_length),
          m_varint_length(varint_length),
          m_frame_payload_length(frame_payload_length),
          m_sequence_number(sequence_number),
          m_chunk_index(chunk_index),
          m_total_chunks(total_chunks),
          m_reliability_mode(reliability_mode),
          m_creation_time(creation_time),
          m_is_terminal_chunk(is_terminal_chunk),
          m_subject(subject),
          m_source_node_identifier(source_node_identifier),
          m_subject_hash(hash_utility::compute_fnv1a_64(subject)),
          m_target_filter(TargetFilter::ALL),
          m_is_pooled(false)
    {
        if ((this->m_storage_reference != nullptr) && this->m_slot_descriptor.is_valid())
            this->m_slot_descriptor.reset();
    }

    MessageDescriptor::~MessageDescriptor()
    {
    }

    MessageDescriptor::MessageDescriptor(MessageDescriptor &&other) noexcept
        : m_slot_descriptor(std::move(other.m_slot_descriptor)),
          m_storage_reference(std::move(other.m_storage_reference)),
          m_wire_offset(other.m_wire_offset),
          m_wire_length(other.m_wire_length),
          m_varint_length(other.m_varint_length),
          m_frame_payload_length(other.m_frame_payload_length),
          m_sequence_number(other.m_sequence_number),
          m_chunk_index(other.m_chunk_index),
          m_total_chunks(other.m_total_chunks),
          m_reliability_mode(other.m_reliability_mode),
          m_creation_time(other.m_creation_time),
          m_is_terminal_chunk(other.m_is_terminal_chunk),
          m_subject(std::move(other.m_subject)),
          m_source_node_identifier(std::move(other.m_source_node_identifier)),
          m_subject_hash(other.m_subject_hash),
          m_target_filter(other.m_target_filter),
          m_is_pooled(other.m_is_pooled)
    {
        other.m_wire_offset = 0;
        other.m_wire_length = 0;
        other.m_varint_length = 0;
        other.m_frame_payload_length = 0;
        other.m_sequence_number = 0;
        other.m_chunk_index = 0;
        other.m_total_chunks = 0;
        other.m_is_terminal_chunk = false;
        other.m_source_node_identifier.fill(0);
        other.m_subject_hash = 0;
        other.m_target_filter = TargetFilter::ALL;
        other.m_is_pooled = false;
    }

    MessageDescriptor &MessageDescriptor::operator=(MessageDescriptor &&other) noexcept
    {
        if (this != &other)
        {
            this->m_slot_descriptor = std::move(other.m_slot_descriptor);
            this->m_storage_reference = std::move(other.m_storage_reference);
            this->m_wire_offset = other.m_wire_offset;
            this->m_wire_length = other.m_wire_length;
            this->m_varint_length = other.m_varint_length;
            this->m_frame_payload_length = other.m_frame_payload_length;
            this->m_sequence_number = other.m_sequence_number;
            this->m_chunk_index = other.m_chunk_index;
            this->m_total_chunks = other.m_total_chunks;
            this->m_reliability_mode = other.m_reliability_mode;
            this->m_creation_time = other.m_creation_time;
            this->m_is_terminal_chunk = other.m_is_terminal_chunk;
            this->m_subject = std::move(other.m_subject);
            this->m_source_node_identifier = std::move(other.m_source_node_identifier);
            this->m_subject_hash = other.m_subject_hash;
            this->m_target_filter = other.m_target_filter;
            this->m_is_pooled = other.m_is_pooled;

            other.m_wire_offset = 0;
            other.m_wire_length = 0;
            other.m_varint_length = 0;
            other.m_frame_payload_length = 0;
            other.m_sequence_number = 0;
            other.m_chunk_index = 0;
            other.m_total_chunks = 0;
            other.m_is_terminal_chunk = false;
            other.m_source_node_identifier.fill(0);
            other.m_subject_hash = 0;
            other.m_target_filter = TargetFilter::ALL;
            other.m_is_pooled = false;
        }
        return *this;
    }

    uint8_t *MessageDescriptor::buffer_pointer() const noexcept
    {
        if (this->m_storage_reference != nullptr)
            return const_cast<uint8_t *>(this->m_storage_reference.get());
        return this->m_slot_descriptor.buffer_pointer();
    }

    uint8_t *MessageDescriptor::wire_pointer() const noexcept
    {
        uint8_t *raw_buffer = this->buffer_pointer();
        if (raw_buffer == nullptr)
            return nullptr;
        return (raw_buffer + this->m_wire_offset);
    }

    uint8_t *MessageDescriptor::frame_payload_pointer() const noexcept
    {
        uint8_t *wire_frame = this->wire_pointer();
        if (wire_frame == nullptr)
            return nullptr;
        return (wire_frame + this->m_varint_length);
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
        if (!subject.empty())
            this->m_subject_hash = hash_utility::compute_fnv1a_64(subject);
    }

    uint64_t MessageDescriptor::subject_hash() const noexcept
    {
        return this->m_subject_hash;
    }

    void MessageDescriptor::set_subject_hash(uint64_t const subject_hash) noexcept
    {
        this->m_subject_hash = subject_hash;
    }

    NodeIdentifier const &MessageDescriptor::source_node_identifier() const noexcept
    {
        return this->m_source_node_identifier;
    }

    MessageDescriptor::TargetFilter MessageDescriptor::target_filter() const noexcept
    {
        return this->m_target_filter;
    }

    void MessageDescriptor::set_target_filter(TargetFilter filter) noexcept
    {
        this->m_target_filter = filter;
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
        this->m_slot_descriptor.reset();
        this->m_storage_reference.reset();
        this->m_wire_offset = 0;
        this->m_wire_length = 0;
        this->m_varint_length = 0;
        this->m_frame_payload_length = 0;
        this->m_sequence_number = 0;
        this->m_chunk_index = 0;
        this->m_total_chunks = 0;
        this->m_reliability_mode = ReliabilityMode::UNRELIABLE;
        this->m_creation_time = std::chrono::steady_clock::time_point{};
        this->m_is_terminal_chunk = false;
        this->m_subject.clear();
        this->m_source_node_identifier.fill(0);
        this->m_subject_hash = 0;
        this->m_target_filter = TargetFilter::ALL;
    }

    void MessageDescriptor::reset(SlotDescriptor &&slot, std::shared_ptr<uint8_t const[]> storage_reference, std::size_t wire_offset, std::size_t wire_length, std::size_t varint_length, std::size_t frame_payload_length, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, ReliabilityMode reliability_mode, std::chrono::steady_clock::time_point creation_time, bool is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier)
    {
        this->m_slot_descriptor = std::move(slot);
        this->m_storage_reference = std::move(storage_reference);
        this->m_wire_offset = wire_offset;
        this->m_wire_length = wire_length;
        this->m_varint_length = varint_length;
        this->m_frame_payload_length = frame_payload_length;
        this->m_sequence_number = sequence_number;
        this->m_chunk_index = chunk_index;
        this->m_total_chunks = total_chunks;
        this->m_reliability_mode = reliability_mode;
        this->m_creation_time = creation_time;
        this->m_is_terminal_chunk = is_terminal_chunk;
        this->m_subject = subject;
        this->m_source_node_identifier = source_node_identifier;
        this->m_subject_hash = hash_utility::compute_fnv1a_64(subject);
        this->m_target_filter = TargetFilter::ALL;

        if ((this->m_storage_reference != nullptr) && this->m_slot_descriptor.is_valid())
            this->m_slot_descriptor.reset();
    }
} // namespace sss::communication
