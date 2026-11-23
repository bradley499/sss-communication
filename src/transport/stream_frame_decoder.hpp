#pragma once

#include "transport/inbound_stream_buffer.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <unordered_map>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Decodes length-prefixed protocol frames from raw streaming byte streams.
     *
     * Handles dynamic varint length prefix parsing, frame boundary slicing,
     * buffer defragmentation across partial TCP/WebSocket chunks, and frame size safety enforcement.
     */
    class StreamFrameDecoder
    {
    public:
        /**
         * @brief Default safety buffer margin added to the maximum allowed frame length.
         */
        static constexpr std::size_t DEFAULT_SAFETY_MARGIN_BYTES = 65536;

        /**
         * @brief Handler invoked when a complete wire frame is successfully extracted.
         * @param frame_payload_pointer Pointer to the decoded Protobuf frame payload bytes.
         * @param frame_payload_length Number of bytes in the Protobuf frame payload.
         * @param raw_wire_pointer Pointer to the beginning of the entire chunk including the varint prefix.
         * @param raw_wire_length Total number of bytes in the chunk (varint prefix plus payload).
         * @param prefix_bytes Number of bytes consumed by the variable-length integer prefix.
         * @returns True if frame was successfully handled; false if session was terminated or rejected.
         */
        using FrameHandler = std::function<bool(uint8_t const *frame_payload_pointer, std::size_t frame_payload_length, uint8_t const *raw_wire_pointer, std::size_t raw_wire_length, std::size_t prefix_bytes)>;

        /**
         * @brief Handler invoked when an unrecoverable protocol framing violation occurs.
         */
        using ViolationHandler = std::function<void()>;

        /**
         * @brief Construct a new StreamFrameDecoder instance.
         */
        explicit StreamFrameDecoder();

        /**
         * @brief Destructor.
         */
        ~StreamFrameDecoder() = default;

        StreamFrameDecoder(StreamFrameDecoder const &) = delete;
        StreamFrameDecoder &operator=(StreamFrameDecoder const &) = delete;

        /**
         * @brief Default move constructor.
         */
        StreamFrameDecoder(StreamFrameDecoder &&) noexcept = default;
        StreamFrameDecoder &operator=(StreamFrameDecoder &&) noexcept = default;

        /**
         * @brief Feed inbound stream bytes and dispatch all complete framed messages.
         * @param stream_websocket_instance WebSocket instance for dedicated stream or ingress connection.
         * @param session_websocket_instance Root peer session WebSocket instance.
         * @param fallback_session_buffer Inbound buffer owned by the root peer session.
         * @param inbound_data Pointer to the received raw bytes.
         * @param payload_length Number of received raw bytes.
         * @param maximum_allowed_frame_bytes Upper bound allowed for a single frame payload.
         * @param frame_handler Callback invoked for each fully received wire frame.
         * @param violation_handler Callback invoked on protocol frame boundary violations.
         * @returns True if all available frames were processed or deferred; false if session was terminated.
         */
        bool decode_payload(struct lws *stream_websocket_instance, struct lws *session_websocket_instance, std::vector<uint8_t> &fallback_session_buffer, uint8_t const *inbound_data, std::size_t payload_length, std::size_t maximum_allowed_frame_bytes, FrameHandler const &frame_handler, ViolationHandler const &violation_handler = nullptr);

        /**
         * @brief Remove and release accumulated stream buffer for a destroyed connection.
         * @param stream_websocket_instance Pointer to the closed WebSocket instance.
         */
        void erase_stream_buffer(struct lws *stream_websocket_instance);

        /**
         * @brief Purge all stream buffers satisfying a matching predicate.
         * @param predicate Predicate function returning true for stream instances to purge.
         */
        void purge_buffers_matching(std::function<bool(struct lws *)> const &predicate);

        /**
         * @brief Check whether a stream instance has accumulated partial bytes.
         * @param stream_websocket_instance Pointer to the WebSocket instance.
         * @returns True if buffer exists and is not empty.
         */
        [[nodiscard]] bool has_accumulated_bytes(struct lws *stream_websocket_instance) const noexcept;

        /**
         * @brief Get count of actively tracked stream inbound buffers.
         * @returns Number of active stream buffer entries.
         */
        [[nodiscard]] std::size_t active_stream_buffers_count() const noexcept;

    private:
        /**
         * @brief Internal stream inbound buffers indexed by dedicated stream WebSocket instance.
         */
        std::unordered_map<struct lws *, InboundStreamBuffer> m_stream_inbound_buffers;
    };
} // namespace sss::communication
