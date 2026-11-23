#include "transport/stream_frame_decoder.hpp"

#include <algorithm>
#include <cstring>
#include <limits>

#include "utility/variable_length_integer_codec.hpp"

namespace sss::communication
{
    StreamFrameDecoder::StreamFrameDecoder()
        : m_stream_inbound_buffers()
    {
    }

    bool StreamFrameDecoder::decode_payload(struct lws *stream_websocket_instance, struct lws *session_websocket_instance, std::vector<uint8_t> &fallback_session_buffer, uint8_t const *inbound_data, std::size_t const payload_length, std::size_t const maximum_allowed_frame_bytes, FrameHandler const &frame_handler, ViolationHandler const &violation_handler)
    {
        if ((inbound_data == nullptr) && (payload_length > 0))
            return false;

        if (payload_length == 0)
            return true;

        if (!frame_handler)
            return false;

        // Dedicated child streams use isolated InboundStreamBuffer entries; unstreamed session frames use fallback_session_buffer.
        bool const is_dedicated_child_stream = ((stream_websocket_instance != nullptr) && (stream_websocket_instance != session_websocket_instance));

        if (is_dedicated_child_stream)
        {
            auto buffer_iterator = this->m_stream_inbound_buffers.find(stream_websocket_instance);
            bool const has_existing_buffer = ((buffer_iterator != this->m_stream_inbound_buffers.end()) && !buffer_iterator->second.empty());

            if (!has_existing_buffer)
            {
                // Zero-copy fast path: decode whole frames directly from inbound_data without prior buffering.
                std::size_t stream_offset = 0;
                while (stream_offset < payload_length)
                {
                    uint8_t const *data_pointer = (inbound_data + stream_offset);
                    std::size_t const remaining_bytes = (payload_length - stream_offset);

                    uint32_t frame_length = 0;
                    std::size_t bytes_consumed = 0;

                    variable_length_integer_codec::VarintDecodeStatus const decode_status = variable_length_integer_codec::decode_uint32(data_pointer, remaining_bytes, frame_length, bytes_consumed);
                    if (decode_status == variable_length_integer_codec::VarintDecodeStatus::INCOMPLETE)
                        break;
                    if ((decode_status != variable_length_integer_codec::VarintDecodeStatus::SUCCESS) || (frame_length == 0) || (frame_length > maximum_allowed_frame_bytes))
                    {
                        if (violation_handler)
                            violation_handler();
                        this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                        return false;
                    }

                    std::size_t const total_wire_chunk_length = (bytes_consumed + frame_length);
                    if (remaining_bytes < total_wire_chunk_length)
                        break;

                    bool const frame_success = frame_handler((data_pointer + bytes_consumed), frame_length, data_pointer, total_wire_chunk_length, bytes_consumed);

                    stream_offset += total_wire_chunk_length;

                    if (!frame_success)
                    {
                        this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                        return false;
                    }
                }

                // Stage incomplete trailing varint or frame bytes so the next callback completes the frame.
                if (stream_offset < payload_length)
                {
                    std::size_t const tail_bytes = (payload_length - stream_offset);
                    if (tail_bytes > (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES))
                    {
                        if (violation_handler)
                            violation_handler();
                        this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                        return false;
                    }

                    auto &target_buffer = this->m_stream_inbound_buffers[stream_websocket_instance];
                    target_buffer.clear();
                    if (!target_buffer.append((inbound_data + stream_offset), tail_bytes, (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES)))
                    {
                        if (violation_handler)
                            violation_handler();
                        this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                        return false;
                    }
                }
                else if (buffer_iterator != this->m_stream_inbound_buffers.end())
                {
                    this->m_stream_inbound_buffers.erase(buffer_iterator);
                }
                return true;
            }

            // Buffered path: append incoming bytes and consume complete frames from the accumulated stream buffer.
            auto &stream_buffer = buffer_iterator->second;
            std::size_t const maximum_allowed_stream_buffer_size = (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES);
            if ((payload_length > maximum_allowed_stream_buffer_size) || (stream_buffer.size() > (maximum_allowed_stream_buffer_size - payload_length)))
            {
                if (violation_handler)
                    violation_handler();
                this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                return false;
            }

            if (!stream_buffer.append(inbound_data, payload_length, maximum_allowed_stream_buffer_size))
            {
                if (violation_handler)
                    violation_handler();
                this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                return false;
            }

            std::size_t stream_offset = 0;
            while (stream_offset < stream_buffer.size())
            {
                uint8_t const *data_pointer = (stream_buffer.data() + stream_offset);
                std::size_t const remaining_bytes = (stream_buffer.size() - stream_offset);

                uint32_t frame_length = 0;
                std::size_t bytes_consumed = 0;

                variable_length_integer_codec::VarintDecodeStatus const decode_status = variable_length_integer_codec::decode_uint32(data_pointer, remaining_bytes, frame_length, bytes_consumed);
                if (decode_status == variable_length_integer_codec::VarintDecodeStatus::INCOMPLETE)
                    break;
                if ((decode_status != variable_length_integer_codec::VarintDecodeStatus::SUCCESS) || (frame_length == 0) || (frame_length > maximum_allowed_frame_bytes))
                {
                    if (violation_handler)
                        violation_handler();
                    this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                    return false;
                }

                std::size_t const total_wire_chunk_length = (bytes_consumed + frame_length);
                if (remaining_bytes < total_wire_chunk_length)
                    break;

                bool const frame_success = frame_handler((data_pointer + bytes_consumed), frame_length, data_pointer, total_wire_chunk_length, bytes_consumed);

                stream_offset += total_wire_chunk_length;

                if (!frame_success)
                {
                    this->m_stream_inbound_buffers.erase(stream_websocket_instance);
                    return false;
                }
            }

            if (stream_offset > 0)
            {
                stream_buffer.consume(stream_offset);
                if (stream_buffer.empty())
                    this->m_stream_inbound_buffers.erase(stream_websocket_instance);
            }
            return true;
        }
        else
        {
            if (fallback_session_buffer.empty())
            {
                // Zero-copy fast path for parent session frames without prior buffered tail bytes.
                std::size_t stream_offset = 0;
                while (stream_offset < payload_length)
                {
                    uint8_t const *data_pointer = (inbound_data + stream_offset);
                    std::size_t const remaining_bytes = (payload_length - stream_offset);

                    uint32_t frame_length = 0;
                    std::size_t bytes_consumed = 0;

                    variable_length_integer_codec::VarintDecodeStatus const decode_status = variable_length_integer_codec::decode_uint32(data_pointer, remaining_bytes, frame_length, bytes_consumed);
                    if (decode_status == variable_length_integer_codec::VarintDecodeStatus::INCOMPLETE)
                        break;
                    if ((decode_status != variable_length_integer_codec::VarintDecodeStatus::SUCCESS) || (frame_length == 0) || (frame_length > maximum_allowed_frame_bytes))
                    {
                        if (violation_handler)
                            violation_handler();
                        fallback_session_buffer.clear();
                        return false;
                    }

                    std::size_t const total_wire_chunk_length = (bytes_consumed + frame_length);
                    if (remaining_bytes < total_wire_chunk_length)
                        break;

                    bool const frame_success = frame_handler((data_pointer + bytes_consumed), frame_length, data_pointer, total_wire_chunk_length, bytes_consumed);

                    stream_offset += total_wire_chunk_length;

                    if (!frame_success)
                    {
                        fallback_session_buffer.clear();
                        return false;
                    }
                }

                if (stream_offset < payload_length)
                {
                    std::size_t const tail_bytes = (payload_length - stream_offset);
                    if (tail_bytes > (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES))
                    {
                        if (violation_handler)
                            violation_handler();
                        fallback_session_buffer.clear();
                        return false;
                    }

                    fallback_session_buffer.assign((inbound_data + stream_offset), (inbound_data + payload_length));
                }
                return true;
            }

            // Buffered fallback path: append to session-level buffer when prior partial bytes remain.
            std::size_t const maximum_allowed_session_buffer_size = (maximum_allowed_frame_bytes + DEFAULT_SAFETY_MARGIN_BYTES);
            if ((payload_length > maximum_allowed_session_buffer_size) || (fallback_session_buffer.size() > (maximum_allowed_session_buffer_size - payload_length)))
            {
                if (violation_handler)
                    violation_handler();
                fallback_session_buffer.clear();
                return false;
            }

            std::size_t const previous_size = fallback_session_buffer.size();
            fallback_session_buffer.resize(previous_size + payload_length);
            if ((payload_length > 0) && (inbound_data != nullptr))
                std::memcpy((fallback_session_buffer.data() + previous_size), inbound_data, payload_length);

            std::size_t stream_offset = 0;
            while (stream_offset < fallback_session_buffer.size())
            {
                uint8_t const *data_pointer = (fallback_session_buffer.data() + stream_offset);
                std::size_t const remaining_bytes = (fallback_session_buffer.size() - stream_offset);

                uint32_t frame_length = 0;
                std::size_t bytes_consumed = 0;

                variable_length_integer_codec::VarintDecodeStatus const decode_status = variable_length_integer_codec::decode_uint32(data_pointer, remaining_bytes, frame_length, bytes_consumed);
                if (decode_status == variable_length_integer_codec::VarintDecodeStatus::INCOMPLETE)
                    break;
                if ((decode_status != variable_length_integer_codec::VarintDecodeStatus::SUCCESS) || (frame_length == 0) || (frame_length > maximum_allowed_frame_bytes))
                {
                    if (violation_handler)
                        violation_handler();
                    fallback_session_buffer.clear();
                    return false;
                }

                std::size_t const total_wire_chunk_length = (bytes_consumed + frame_length);
                if (remaining_bytes < total_wire_chunk_length)
                    break;

                bool const frame_success = frame_handler((data_pointer + bytes_consumed), frame_length, data_pointer, total_wire_chunk_length, bytes_consumed);

                stream_offset += total_wire_chunk_length;

                if (!frame_success)
                {
                    fallback_session_buffer.clear();
                    return false;
                }
            }

            if (stream_offset > 0)
            {
                if (stream_offset >= fallback_session_buffer.size())
                    fallback_session_buffer.clear();
                else
                    fallback_session_buffer.erase(fallback_session_buffer.begin(), (fallback_session_buffer.begin() + stream_offset));
            }

            return true;
        }
    }

    void StreamFrameDecoder::erase_stream_buffer(struct lws *stream_websocket_instance)
    {
        if (stream_websocket_instance != nullptr)
            this->m_stream_inbound_buffers.erase(stream_websocket_instance);
    }

    void StreamFrameDecoder::purge_buffers_matching(std::function<bool(struct lws *)> const &predicate)
    {
        if (!predicate)
            return;

        for (auto buffer_iterator = this->m_stream_inbound_buffers.begin(); buffer_iterator != this->m_stream_inbound_buffers.end();)
            if (predicate(buffer_iterator->first))
                buffer_iterator = this->m_stream_inbound_buffers.erase(buffer_iterator);
            else
                ++buffer_iterator;
    }

    bool StreamFrameDecoder::has_accumulated_bytes(struct lws *stream_websocket_instance) const noexcept
    {
        if (stream_websocket_instance == nullptr)
            return false;

        auto const iterator = this->m_stream_inbound_buffers.find(stream_websocket_instance);
        return ((iterator != this->m_stream_inbound_buffers.end()) && !iterator->second.empty());
    }

    std::size_t StreamFrameDecoder::active_stream_buffers_count() const noexcept
    {
        std::size_t active_count = 0;
        for (auto const &[stream_websocket_instance, buffer] : this->m_stream_inbound_buffers)
            if (!buffer.empty())
                ++active_count;
        return active_count;
    }
} // namespace sss::communication
