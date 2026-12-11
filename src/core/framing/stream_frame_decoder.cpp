#include "framing/stream_frame_decoder.hpp"

#include <algorithm>
#include <cstring>
#include <limits>

#include "framing/variable_length_integer_codec.hpp"

namespace sss::communication::core
{
    namespace
    {
        /**
         * @brief Result status returned by contiguous varint-framed byte span decoding.
         */
        enum class SpanDecodeStatus
        {
            /**
             * @brief Complete frames processed cleanly and cursor stopped before any trailing partial frame.
             */
            OK = 0,

            /**
             * @brief Malformed varint, zero length, or oversized length detected.
             */
            PROTOCOL_VIOLATION = 1,

            /**
             * @brief Host frame handler rejected a decoded frame.
             */
            HANDLER_REJECTED = 2
        };

        /**
         * @brief Decode consecutive varint-prefixed frames from a contiguous byte span until exhausted or incomplete.
         * @param data_pointer Pointer to start of contiguous byte span.
         * @param data_length Byte length of contiguous byte span.
         * @param maximum_allowed_frame_bytes Upper bound permitted for a single decoded frame payload.
         * @param frame_handler Host callback invoked once per complete decoded wire frame.
         * @param[out] consumed_offset_output Total consumed byte offset advanced through complete frames.
         * @returns SpanDecodeStatus indicating clean completion, protocol violation, or handler rejection.
         */
        [[nodiscard]] SpanDecodeStatus decode_contiguous_span(uint8_t const *const data_pointer, std::size_t const data_length, std::size_t const maximum_allowed_frame_bytes, StreamFrameDecoder::FrameHandler const &frame_handler, std::size_t &consumed_offset_output)
        {
            consumed_offset_output = 0U;
            while (consumed_offset_output < data_length)
            {
                uint8_t const *const current_pointer = (data_pointer + consumed_offset_output);
                std::size_t const remaining_bytes = (data_length - consumed_offset_output);

                uint32_t frame_length = 0U;
                std::size_t prefix_bytes_consumed = 0U;
                variable_length_integer_codec::VarintDecodeStatus const decode_status = variable_length_integer_codec::decode_uint32(current_pointer, remaining_bytes, frame_length, prefix_bytes_consumed);
                if (decode_status == variable_length_integer_codec::VarintDecodeStatus::INCOMPLETE)
                    return SpanDecodeStatus::OK;
                if ((decode_status != variable_length_integer_codec::VarintDecodeStatus::SUCCESS) || (frame_length == 0U) || (frame_length > maximum_allowed_frame_bytes))
                    return SpanDecodeStatus::PROTOCOL_VIOLATION;

                std::size_t const total_wire_chunk_length = (prefix_bytes_consumed + frame_length);
                if (remaining_bytes < total_wire_chunk_length)
                    return SpanDecodeStatus::OK;

                bool const frame_success = frame_handler((current_pointer + prefix_bytes_consumed), frame_length, current_pointer, total_wire_chunk_length, prefix_bytes_consumed);
                consumed_offset_output += total_wire_chunk_length;
                if (!frame_success)
                    return SpanDecodeStatus::HANDLER_REJECTED;
            }

            return SpanDecodeStatus::OK;
        }
    } // namespace

    StreamFrameDecoder::StreamFrameDecoder(std::size_t const stream_buffer_capacity, std::size_t const preallocated_buffer_bytes, bool const allow_dynamic_growth)
        : m_stream_buffer_capacity(std::max<std::size_t>(1U, stream_buffer_capacity)),
          m_preallocated_buffer_bytes(preallocated_buffer_bytes),
          m_allow_dynamic_growth(allow_dynamic_growth),
          m_stream_inbound_buffers(),
          m_recycled_buffers()
    {
        this->m_stream_inbound_buffers.reserve(this->m_stream_buffer_capacity);
        this->m_recycled_buffers.reserve(this->m_stream_buffer_capacity);

        if ((this->m_preallocated_buffer_bytes > 0U) || !this->m_allow_dynamic_growth)
        {
            for (std::size_t buffer_index = 0U; buffer_index < this->m_stream_buffer_capacity; ++buffer_index)
            {
                InboundStreamBuffer preallocated_buffer;
                preallocated_buffer.reserve(this->m_preallocated_buffer_bytes, this->m_allow_dynamic_growth);
                this->m_recycled_buffers.push_back(std::move(preallocated_buffer));
            }
        }
    }

    std::size_t StreamFrameDecoder::find_stream_entry_index(TransportHandle const stream_handle) const noexcept
    {
        for (std::size_t entry_index = 0; entry_index < this->m_stream_inbound_buffers.size(); ++entry_index)
            if (this->m_stream_inbound_buffers[entry_index].stream_handle == stream_handle)
                return entry_index;
        return this->m_stream_inbound_buffers.size();
    }

    InboundStreamBuffer *StreamFrameDecoder::acquire_stream_buffer(TransportHandle const stream_handle)
    {
        std::size_t const existing_index = this->find_stream_entry_index(stream_handle);
        if (existing_index < this->m_stream_inbound_buffers.size())
        {
            this->m_stream_inbound_buffers[existing_index].buffer.clear();
            return &this->m_stream_inbound_buffers[existing_index].buffer;
        }

        InboundStreamBuffer recycled_buffer;
        if (!this->m_recycled_buffers.empty())
        {
            recycled_buffer = std::move(this->m_recycled_buffers.back());
            this->m_recycled_buffers.pop_back();
            recycled_buffer.clear();
        }
        else if (!this->m_allow_dynamic_growth)
        {
            return nullptr;
        }
        else if (this->m_preallocated_buffer_bytes > 0U)
        {
            recycled_buffer.reserve(this->m_preallocated_buffer_bytes, true);
        }

        this->m_stream_inbound_buffers.push_back(StreamBufferEntry{stream_handle, std::move(recycled_buffer)});
        return &this->m_stream_inbound_buffers.back().buffer;
    }

    void StreamFrameDecoder::recycle_stream_buffer(InboundStreamBuffer &buffer) noexcept
    {
        buffer.clear();
        if (this->m_recycled_buffers.size() < this->m_stream_buffer_capacity)
            this->m_recycled_buffers.push_back(std::move(buffer));
    }

    void StreamFrameDecoder::release_stream_entry_at(std::size_t const entry_index) noexcept
    {
        if (entry_index >= this->m_stream_inbound_buffers.size())
            return;

        this->recycle_stream_buffer(this->m_stream_inbound_buffers[entry_index].buffer);

        std::size_t const last_index = (this->m_stream_inbound_buffers.size() - 1);
        if (entry_index != last_index)
            this->m_stream_inbound_buffers[entry_index] = std::move(this->m_stream_inbound_buffers[last_index]);
        this->m_stream_inbound_buffers.pop_back();
    }

    bool StreamFrameDecoder::decode_payload(TransportHandle const stream_handle, uint8_t const *inbound_data, std::size_t const payload_length, std::size_t const maximum_allowed_frame_bytes, FrameHandler const &frame_handler, ViolationHandler const &violation_handler)
    {
        if ((inbound_data == nullptr) && (payload_length > 0))
            return false;

        if (payload_length == 0)
            return true;

        if (frame_handler == nullptr)
            return false;

        // Stateless datagrams decode complete frames directly from inbound_data without retaining trailing partial bytes.
        if (stream_handle == TransportHandle::INVALID)
        {
            std::size_t consumed_offset = 0U;
            SpanDecodeStatus const status = decode_contiguous_span(inbound_data, payload_length, maximum_allowed_frame_bytes, frame_handler, consumed_offset);
            if (status == SpanDecodeStatus::PROTOCOL_VIOLATION)
            {
                if (violation_handler != nullptr)
                    violation_handler();
                return false;
            }
            return (status == SpanDecodeStatus::OK);
        }

        std::size_t const entry_index = this->find_stream_entry_index(stream_handle);
        bool const has_existing_buffer = ((entry_index < this->m_stream_inbound_buffers.size()) && !this->m_stream_inbound_buffers[entry_index].buffer.empty());

        if (!has_existing_buffer)
        {
            // Zero-copy fast path: decode whole frames directly from inbound_data without prior buffering.
            std::size_t stream_offset = 0U;
            SpanDecodeStatus const status = decode_contiguous_span(inbound_data, payload_length, maximum_allowed_frame_bytes, frame_handler, stream_offset);
            if (status != SpanDecodeStatus::OK)
            {
                this->erase_stream_buffer(stream_handle);
                if ((status == SpanDecodeStatus::PROTOCOL_VIOLATION) && (violation_handler != nullptr))
                    violation_handler();
                return false;
            }

            // Stage incomplete trailing varint or frame bytes so the next callback completes the frame.
            if (stream_offset < payload_length)
            {
                std::size_t const tail_bytes = (payload_length - stream_offset);
                if (tail_bytes > (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES))
                {
                    this->erase_stream_buffer(stream_handle);
                    if (violation_handler != nullptr)
                        violation_handler();
                    return false;
                }

                InboundStreamBuffer *const target_buffer = this->acquire_stream_buffer(stream_handle);
                if ((target_buffer == nullptr) || !target_buffer->append((inbound_data + stream_offset), tail_bytes, (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES)))
                {
                    this->erase_stream_buffer(stream_handle);
                    if (violation_handler != nullptr)
                        violation_handler();
                    return false;
                }
            }
            else
            {
                this->erase_stream_buffer(stream_handle);
            }
            return true;
        }

        // Detach the stream buffer onto the stack so re-entrant callbacks cannot invalidate references or indices.
        InboundStreamBuffer active_buffer = std::move(this->m_stream_inbound_buffers[entry_index].buffer);
        std::size_t const last_index = (this->m_stream_inbound_buffers.size() - 1);
        if (entry_index != last_index)
            this->m_stream_inbound_buffers[entry_index] = std::move(this->m_stream_inbound_buffers[last_index]);
        this->m_stream_inbound_buffers.pop_back();

        // Buffered path: append incoming bytes and consume complete frames from the accumulated stream buffer.
        std::size_t const maximum_allowed_stream_buffer_size = (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES);
        if ((payload_length > maximum_allowed_stream_buffer_size) || (active_buffer.size() > (maximum_allowed_stream_buffer_size - payload_length)))
        {
            this->recycle_stream_buffer(active_buffer);
            if (violation_handler != nullptr)
                violation_handler();
            return false;
        }

        if (!active_buffer.append(inbound_data, payload_length, maximum_allowed_stream_buffer_size))
        {
            this->recycle_stream_buffer(active_buffer);
            if (violation_handler != nullptr)
                violation_handler();
            return false;
        }

        std::size_t stream_offset = 0U;
        SpanDecodeStatus const status = decode_contiguous_span(active_buffer.data(), active_buffer.size(), maximum_allowed_frame_bytes, frame_handler, stream_offset);
        if (status != SpanDecodeStatus::OK)
        {
            this->recycle_stream_buffer(active_buffer);
            if ((status == SpanDecodeStatus::PROTOCOL_VIOLATION) && (violation_handler != nullptr))
                violation_handler();
            return false;
        }

        if (stream_offset > 0)
            active_buffer.consume(stream_offset);

        if (active_buffer.empty())
        {
            this->recycle_stream_buffer(active_buffer);
        }
        else
        {
            std::size_t const reinsert_index = this->find_stream_entry_index(stream_handle);
            if (reinsert_index < this->m_stream_inbound_buffers.size())
                this->m_stream_inbound_buffers[reinsert_index].buffer = std::move(active_buffer);
            else
                this->m_stream_inbound_buffers.push_back(StreamBufferEntry{stream_handle, std::move(active_buffer)});
        }
        return true;
    }

    void StreamFrameDecoder::erase_stream_buffer(TransportHandle const stream_handle)
    {
        if (stream_handle == TransportHandle::INVALID)
            return;

        std::size_t const entry_index = this->find_stream_entry_index(stream_handle);
        if (entry_index < this->m_stream_inbound_buffers.size())
            this->release_stream_entry_at(entry_index);
    }

    void StreamFrameDecoder::purge_buffers_matching(std::function<bool(TransportHandle)> const &predicate)
    {
        if (predicate == nullptr)
            return;

        std::size_t entry_index = 0;
        while (entry_index < this->m_stream_inbound_buffers.size())
            if (predicate(this->m_stream_inbound_buffers[entry_index].stream_handle))
                this->release_stream_entry_at(entry_index);
            else
                ++entry_index;
    }

    bool StreamFrameDecoder::has_accumulated_bytes(TransportHandle const stream_handle) const noexcept
    {
        if (stream_handle == TransportHandle::INVALID)
            return false;

        std::size_t const entry_index = this->find_stream_entry_index(stream_handle);
        return ((entry_index < this->m_stream_inbound_buffers.size()) && !this->m_stream_inbound_buffers[entry_index].buffer.empty());
    }

    std::size_t StreamFrameDecoder::active_stream_buffers_count() const noexcept
    {
        std::size_t active_count = 0;
        for (StreamBufferEntry const &entry : this->m_stream_inbound_buffers)
            if (!entry.buffer.empty())
                ++active_count;
        return active_count;
    }
} // namespace sss::communication::core
