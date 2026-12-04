#pragma once

#include "framing/inbound_stream_buffer.hpp"
#include "public/core_types.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

namespace sss::communication::core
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
         * @param stream_buffer_capacity Configured slot count for preallocated and recycled stream buffers.
         * @param preallocated_buffer_bytes Initial reserved byte capacity per preallocated stream buffer (zero defers allocation).
         * @param allow_dynamic_growth True to permit runtime buffer and entry table growth, false to enforce preallocated caps.
         */
        explicit StreamFrameDecoder(std::size_t const stream_buffer_capacity = DEFAULT_INITIAL_STREAM_CAPACITY, std::size_t const preallocated_buffer_bytes = 0U, bool const allow_dynamic_growth = true);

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
         * @param stream_handle Transport handle for connection or child stream, or TransportHandle::INVALID for stateless datagrams.
         * @param inbound_data Pointer to the received raw bytes.
         * @param payload_length Number of received raw bytes.
         * @param maximum_allowed_frame_bytes Upper bound allowed for a single frame payload.
         * @param frame_handler Callback invoked for each fully received wire frame.
         * @param violation_handler Callback invoked on protocol frame boundary violations.
         * @returns True if all available frames were processed or deferred; false if session was terminated.
         */
        bool decode_payload(TransportHandle stream_handle, uint8_t const *inbound_data, std::size_t payload_length, std::size_t maximum_allowed_frame_bytes, FrameHandler const &frame_handler, ViolationHandler const &violation_handler = nullptr);

        /**
         * @brief Remove and release accumulated stream buffer for a closed connection handle.
         * @param stream_handle Closed stream transport handle.
         */
        void erase_stream_buffer(TransportHandle stream_handle);

        /**
         * @brief Purge all stream buffers satisfying a matching predicate.
         * @param predicate Predicate function returning true for stream handles to purge.
         */
        void purge_buffers_matching(std::function<bool(TransportHandle)> const &predicate);

        /**
         * @brief Check whether a stream handle has accumulated partial bytes.
         * @param stream_handle Transport handle to query.
         * @returns True if buffer exists and is not empty.
         */
        [[nodiscard]] bool has_accumulated_bytes(TransportHandle stream_handle) const noexcept;

        /**
         * @brief Get count of actively tracked stream inbound buffers.
         * @returns Number of active stream buffer entries.
         */
        [[nodiscard]] std::size_t active_stream_buffers_count() const noexcept;

    private:
        /**
         * @brief Initial preallocated slot count for active stream buffers and free list.
         */
        static constexpr std::size_t DEFAULT_INITIAL_STREAM_CAPACITY = 64;

        /**
         * @brief Entry pairing a dedicated stream handle with its active inbound buffer.
         */
        struct StreamBufferEntry
        {
            /**
             * @brief Associated stream transport handle key.
             */
            TransportHandle stream_handle{TransportHandle::INVALID};

            /**
             * @brief Accumulated byte buffer for incomplete trailing frames.
             */
            InboundStreamBuffer buffer{};
        };

        /**
         * @brief Configured capacity for active stream buffers and recycled free list entries.
         */
        std::size_t m_stream_buffer_capacity;

        /**
         * @brief Initial reserved byte capacity applied to each preallocated InboundStreamBuffer.
         */
        std::size_t m_preallocated_buffer_bytes;

        /**
         * @brief Flag indicating whether additional stream entries or storage bytes may allocate dynamically at runtime.
         */
        bool m_allow_dynamic_growth;

        /**
         * @brief Active stream inbound buffers stored contiguously without hash node allocations.
         */
        std::vector<StreamBufferEntry> m_stream_inbound_buffers;

        /**
         * @brief Recycled empty inbound buffers retaining heap capacity for zero-allocation reuse.
         */
        std::vector<InboundStreamBuffer> m_recycled_buffers;

        /**
         * @brief Locate active buffer entry index matching stream_handle.
         * @param stream_handle Target stream transport handle.
         * @returns Entry index, or m_stream_inbound_buffers.size() if not found.
         */
        [[nodiscard]] std::size_t find_stream_entry_index(TransportHandle stream_handle) const noexcept;

        /**
         * @brief Acquire or recycle a cleared InboundStreamBuffer bound to stream_handle.
         * @param stream_handle Target stream transport handle.
         * @returns Pointer to cleared InboundStreamBuffer ready for appending, or nullptr if fixed capacity is exhausted.
         */
        [[nodiscard]] InboundStreamBuffer *acquire_stream_buffer(TransportHandle stream_handle);

        /**
         * @brief Clear and move buffer into the recycled pool if capacity permits.
         * @param buffer Stream buffer instance to recycle.
         */
        void recycle_stream_buffer(InboundStreamBuffer &buffer) noexcept;

        /**
         * @brief Clear, recycle, and swap-erase the buffer entry at entry_index.
         * @param entry_index Active entry index to remove.
         */
        void release_stream_entry_at(std::size_t const entry_index) noexcept;
    };
} // namespace sss::communication::core
