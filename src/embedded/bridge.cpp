#include "bridge.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>

namespace sss::communication::embedded
{
    namespace
    {
        /**
         * @brief Convert non-negative finite floating-point milliseconds to signed 64-bit integer milliseconds.
         * @param raw_milliseconds Host timestamp in milliseconds.
         * @returns Clamped non-negative 64-bit integer milliseconds.
         */
        [[nodiscard]] int64_t sanitize_milliseconds(double const raw_milliseconds) noexcept
        {
            if (!std::isfinite(raw_milliseconds) || (raw_milliseconds <= 0.0))
                return 0LL;
            if (raw_milliseconds >= static_cast<double>(std::numeric_limits<int64_t>::max()))
                return std::numeric_limits<int64_t>::max();
            return static_cast<int64_t>(raw_milliseconds);
        }

        /**
         * @brief Write an unsigned 32-bit integer in little-endian byte order.
         * @param destination Destination byte pointer with at least four writable bytes.
         * @param value Unsigned 32-bit value to write.
         */
        void write_little_endian_uint32(uint8_t *const destination, uint32_t const value) noexcept
        {
            destination[0U] = static_cast<uint8_t>(value & 0xFFU);
            destination[1U] = static_cast<uint8_t>((value >> 8U) & 0xFFU);
            destination[2U] = static_cast<uint8_t>((value >> 16U) & 0xFFU);
            destination[3U] = static_cast<uint8_t>((value >> 24U) & 0xFFU);
        }

        /**
         * @brief Write an unsigned 64-bit integer in little-endian byte order.
         * @param destination Destination byte pointer with at least eight writable bytes.
         * @param value Unsigned 64-bit value to write.
         */
        void write_little_endian_uint64(uint8_t *const destination, uint64_t const value) noexcept
        {
            write_little_endian_uint32(destination, static_cast<uint32_t>(value & 0xFFFFFFFFULL));
            write_little_endian_uint32(destination + 4U, static_cast<uint32_t>(value >> 32U));
        }

        /**
         * @brief Unpack four 32-bit little-endian words into a 16-byte NodeIdentifier.
         * @param word_zero First word stored at bytes [0..3].
         * @param word_one Second word stored at bytes [4..7].
         * @param word_two Third word stored at bytes [8..11].
         * @param word_three Fourth word stored at bytes [12..15].
         * @returns Populated 16-byte NodeIdentifier array.
         */
        [[nodiscard]] NodeIdentifier unpack_node_identifier(uint32_t const word_zero, uint32_t const word_one, uint32_t const word_two, uint32_t const word_three) noexcept
        {
            NodeIdentifier identifier{};
            write_little_endian_uint32(identifier.data(), word_zero);
            write_little_endian_uint32(identifier.data() + 4U, word_one);
            write_little_endian_uint32(identifier.data() + 8U, word_two);
            write_little_endian_uint32(identifier.data() + 12U, word_three);
            return identifier;
        }
    } // namespace

    core::MeshCoreConfiguration Bridge::make_core_configuration() noexcept
    {
        core::MeshCoreConfiguration configuration;
        configuration.arena_size_bytes = ARENA_SIZE_BYTES;
        configuration.arena_slot_size_bytes = ARENA_SLOT_SIZE_BYTES;
        configuration.arena_maximum_heap_overflow_bytes = 0U;
        configuration.maximum_message_size_bytes = MAXIMUM_MESSAGE_SIZE_BYTES;
        configuration.maximum_frame_payload_bytes = ARENA_SLOT_SIZE_BYTES;
        configuration.reassembly_context_pool_capacity = REASSEMBLY_CONTEXT_POOL_CAPACITY;
        configuration.reassembly_small_chunk_slot_count = SMALL_CHUNK_SLOT_COUNT;
        configuration.reassembly_large_chunk_slot_count = LARGE_CHUNK_SLOT_COUNT;
        configuration.reassembly_preallocated_chunk_capacity = 0U;
        configuration.stream_decoder_buffer_capacity = STREAM_DECODER_BUFFER_CAPACITY;
        configuration.leased_message_buffer_capacity = 1U;
        return configuration;
    }

    Bridge::Bridge() noexcept
        : m_core(Bridge::make_core_configuration()),
          m_observer(),
          m_shared_buffer(SHARED_BUFFER_BYTES, 0U),
          m_outbound_wire_buffer(OUTBOUND_WIRE_BUFFER_BYTES, 0U),
          m_has_eviction_baseline(false),
          m_last_eviction_milliseconds(0LL),
          m_has_local_node_identifier(false),
          m_pending_handshake_reply(false),
          m_outbound_active(false),
          m_outbound_sequence_number(0ULL),
          m_outbound_chunk_index(0U),
          m_outbound_total_chunks(0U),
          m_outbound_chunk_zero_capacity(0U),
          m_outbound_continuation_capacity(0U),
          m_outbound_reliability_mode(ReliabilityMode::RELIABLE),
          m_outbound_timestamp_milliseconds(0LL),
          m_outbound_topic_length(0U),
          m_outbound_payload_length(0U),
          m_outbound_payload_offset(0U)
    {
    }

    uint8_t *Bridge::shared_buffer_pointer() noexcept
    {
        return this->m_shared_buffer.data();
    }

    uint32_t Bridge::shared_buffer_capacity() const noexcept
    {
        return static_cast<uint32_t>(this->m_shared_buffer.size());
    }

    uint8_t *Bridge::outbound_wire_pointer() noexcept
    {
        return this->m_outbound_wire_buffer.data();
    }

    uint32_t Bridge::outbound_wire_capacity() const noexcept
    {
        return static_cast<uint32_t>(this->m_outbound_wire_buffer.size());
    }

    int32_t Bridge::set_node_identifier(uint32_t const word_zero, uint32_t const word_one, uint32_t const word_two, uint32_t const word_three) noexcept
    {
        if (this->m_has_local_node_identifier)
            return ERROR_BUFFER_BOUNDS;

        NodeIdentifier const identifier = unpack_node_identifier(word_zero, word_one, word_two, word_three);
        if (core::is_node_identifier_empty(identifier))
            return ERROR_INVALID_ARGUMENT;

        this->m_core.set_local_node_identifier(identifier);
        this->m_observer.set_local_node_identifier(identifier);
        this->m_has_local_node_identifier = true;
        return 0;
    }

    void Bridge::maybe_evict_expired(int64_t const monotonic_milliseconds) noexcept
    {
        if (!this->m_has_eviction_baseline)
        {
            this->m_has_eviction_baseline = true;
            this->m_last_eviction_milliseconds = monotonic_milliseconds;
            return;
        }

        if ((monotonic_milliseconds - this->m_last_eviction_milliseconds) < EVICTION_INTERVAL_MILLISECONDS)
            return;

        this->m_last_eviction_milliseconds = monotonic_milliseconds;
        std::chrono::steady_clock::time_point const current_time{std::chrono::milliseconds(monotonic_milliseconds)};
        this->m_core.evict_expired(current_time, nullptr);
    }

    int32_t Bridge::pop_completed_into_shared_buffer() noexcept
    {
        if (!this->m_core.has_pending_assemblies())
            return STATUS_NONE;

        core::CompletedMessageMetadata metadata;
        uint8_t *const body_destination = (this->m_shared_buffer.data() + INBOUND_MESSAGE_HEADER_BYTES);
        std::size_t const body_capacity = (this->m_shared_buffer.size() - INBOUND_MESSAGE_HEADER_BYTES);
        if (!this->m_core.pop_completed_message(body_destination, body_capacity, metadata))
            return STATUS_NONE;

        std::memcpy(this->m_shared_buffer.data() + HEADER_SOURCE_IDENTIFIER_OFFSET, metadata.source_node_identifier.data(), NODE_IDENTIFIER_BYTES);
        write_little_endian_uint64(this->m_shared_buffer.data() + HEADER_TIMESTAMP_OFFSET, static_cast<uint64_t>(metadata.timestamp_milliseconds));
        write_little_endian_uint32(this->m_shared_buffer.data() + HEADER_TOPIC_LENGTH_OFFSET, static_cast<uint32_t>(metadata.subject_length));
        write_little_endian_uint32(this->m_shared_buffer.data() + HEADER_PAYLOAD_LENGTH_OFFSET, static_cast<uint32_t>(metadata.payload_size));

        return (this->m_core.has_pending_assemblies() ? STATUS_MESSAGE_READY_MORE : STATUS_MESSAGE_READY);
    }

    int32_t Bridge::encode_handshake() noexcept
    {
        if (!this->m_has_local_node_identifier || this->m_outbound_active || this->m_pending_handshake_reply)
            return ERROR_BUFFER_BOUNDS;

        std::size_t const written_bytes = this->m_core.encode_handshake_into(this->m_outbound_wire_buffer.data(), this->m_outbound_wire_buffer.size(), std::nullopt);
        if (written_bytes == 0U)
            return ERROR_ENCODE_FAILED;

        this->m_observer.mark_local_handshake_sent();
        return static_cast<int32_t>(written_bytes);
    }

    int32_t Bridge::ingest_wire(uint32_t const stream_identifier, uint32_t const byte_length, double const monotonic_milliseconds) noexcept
    {
        if (this->m_outbound_active || this->m_pending_handshake_reply || (static_cast<std::size_t>(byte_length) > this->m_shared_buffer.size()))
            return ERROR_BUFFER_BOUNDS;

        if (!this->m_has_local_node_identifier)
            return ERROR_BUFFER_BOUNDS;

        int64_t const current_milliseconds = sanitize_milliseconds(monotonic_milliseconds);
        this->maybe_evict_expired(current_milliseconds);

        if (byte_length > 0U)
        {
            this->m_observer.clear_protocol_violation();
            core::TransportHandle const stream_handle = ((stream_identifier == 0U) ? core::TransportHandle::INVALID : core::make_transport_handle(static_cast<uint64_t>(stream_identifier)));
            std::chrono::steady_clock::time_point const current_time{std::chrono::milliseconds(current_milliseconds)};
            std::size_t const total_byte_length = static_cast<std::size_t>(byte_length);

            if (stream_identifier == 0U)
            {
                bool const ingested = this->m_core.ingest_stream_bytes(stream_handle, this->m_shared_buffer.data(), total_byte_length, PEER_ENDPOINT_IDENTIFIER, current_time, this->m_observer);
                if (!ingested || this->m_observer.has_protocol_violation())
                    return ERROR_PROTOCOL_VIOLATION;
            }
            else
            {
                std::size_t feed_offset = 0U;
                while (feed_offset < total_byte_length)
                {
                    std::size_t const slice_length = std::min(INBOUND_STREAM_FEED_SLICE_BYTES, total_byte_length - feed_offset);
                    bool const ingested = this->m_core.ingest_stream_bytes(stream_handle, this->m_shared_buffer.data() + feed_offset, slice_length, PEER_ENDPOINT_IDENTIFIER, current_time, this->m_observer);
                    if (!ingested || this->m_observer.has_protocol_violation())
                        return ERROR_PROTOCOL_VIOLATION;

                    feed_offset += slice_length;
                }
            }
        }

        if (this->m_observer.consume_handshake_reply_pending())
        {
            this->m_pending_handshake_reply = true;
            return STATUS_HANDSHAKE_REPLY_READY;
        }

        if (this->m_observer.consume_handshake_completed_event())
            return STATUS_HANDSHAKE_COMPLETED;

        return this->pop_completed_into_shared_buffer();
    }

    int32_t Bridge::prepare_outbound(uint32_t const topic_length, uint32_t const payload_length, uint32_t const reliability_mode_value, double const monotonic_milliseconds, double const wall_clock_milliseconds) noexcept
    {
        if (!this->m_has_local_node_identifier || this->m_pending_handshake_reply || this->m_outbound_active)
            return ERROR_BUFFER_BOUNDS;

        if ((reliability_mode_value > 1U) || (topic_length == 0U) || (static_cast<std::size_t>(topic_length) > MAXIMUM_SUBJECT_LENGTH) || (static_cast<std::size_t>(payload_length) > MAXIMUM_MESSAGE_SIZE_BYTES))
            return ERROR_INVALID_ARGUMENT;

        std::size_t const total_bytes = (static_cast<std::size_t>(topic_length) + static_cast<std::size_t>(payload_length));
        if (total_bytes > this->m_shared_buffer.size())
            return ERROR_BUFFER_BOUNDS;

        int64_t const monotonic_integer_milliseconds = sanitize_milliseconds(monotonic_milliseconds);
        this->maybe_evict_expired(monotonic_integer_milliseconds);

        ReliabilityMode const reliability_mode = ((reliability_mode_value == 0U) ? ReliabilityMode::RELIABLE : ReliabilityMode::UNRELIABLE);
        std::string_view const topic_view(reinterpret_cast<char const *>(this->m_shared_buffer.data()), static_cast<std::size_t>(topic_length));
        std::optional<core::OutboundChunkPlan> const plan = this->m_core.calculate_outbound_plan(topic_view, static_cast<std::size_t>(payload_length), reliability_mode);
        if (!plan.has_value() || (plan.value().total_chunks == 0U))
            return ERROR_INVALID_ARGUMENT;

        this->m_outbound_active = true;
        this->m_outbound_sequence_number = this->m_core.allocate_sequence_number();
        this->m_outbound_chunk_index = 0U;
        this->m_outbound_total_chunks = plan.value().total_chunks;
        this->m_outbound_chunk_zero_capacity = plan.value().chunk_zero_capacity;
        this->m_outbound_continuation_capacity = plan.value().continuation_capacity;
        this->m_outbound_reliability_mode = reliability_mode;
        this->m_outbound_timestamp_milliseconds = sanitize_milliseconds(wall_clock_milliseconds);
        this->m_outbound_topic_length = topic_length;
        this->m_outbound_payload_length = payload_length;
        this->m_outbound_payload_offset = 0U;

        return static_cast<int32_t>(this->m_outbound_total_chunks);
    }

    int32_t Bridge::next_outbound_chunk() noexcept
    {
        if (this->m_pending_handshake_reply)
        {
            this->m_pending_handshake_reply = false;
            std::size_t const written_bytes = this->m_core.encode_handshake_into(this->m_outbound_wire_buffer.data(), this->m_outbound_wire_buffer.size(), std::nullopt);
            if (written_bytes == 0U)
                return ERROR_ENCODE_FAILED;
            return static_cast<int32_t>(written_bytes);
        }

        if (!this->m_outbound_active)
            return 0;

        bool const is_chunk_zero = (this->m_outbound_chunk_index == 0U);
        std::string_view const topic_view = (is_chunk_zero ? std::string_view(reinterpret_cast<char const *>(this->m_shared_buffer.data()), static_cast<std::size_t>(this->m_outbound_topic_length)) : std::string_view{});
        uint32_t const remaining_payload = (this->m_outbound_payload_length - this->m_outbound_payload_offset);
        uint32_t const chunk_capacity = (is_chunk_zero ? this->m_outbound_chunk_zero_capacity : this->m_outbound_continuation_capacity);
        uint32_t const slice_length = ((remaining_payload < chunk_capacity) ? remaining_payload : chunk_capacity);
        uint8_t const *const slice_pointer = ((slice_length > 0U) ? ((this->m_shared_buffer.data() + static_cast<std::size_t>(this->m_outbound_topic_length)) + static_cast<std::size_t>(this->m_outbound_payload_offset)) : nullptr);

        std::size_t const written_bytes = this->m_core.encode_data_chunk_into(topic_view, this->m_outbound_sequence_number, this->m_outbound_chunk_index, this->m_outbound_total_chunks, this->m_outbound_reliability_mode, this->m_outbound_timestamp_milliseconds, slice_pointer, static_cast<std::size_t>(slice_length), this->m_outbound_wire_buffer.data(), this->m_outbound_wire_buffer.size());
        if (written_bytes == 0U)
        {
            this->m_outbound_active = false;
            return ERROR_ENCODE_FAILED;
        }

        this->m_outbound_payload_offset += slice_length;
        ++this->m_outbound_chunk_index;
        if (this->m_outbound_chunk_index >= this->m_outbound_total_chunks)
            this->m_outbound_active = false;

        return static_cast<int32_t>(written_bytes);
    }

    void Bridge::purge_stream(uint32_t const stream_identifier) noexcept
    {
        if (stream_identifier == 0U)
            return;

        this->m_core.purge_stream(core::make_transport_handle(static_cast<uint64_t>(stream_identifier)));
    }
} // namespace sss::communication::embedded
