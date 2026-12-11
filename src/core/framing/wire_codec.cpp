#include "framing/wire_codec.hpp"

#include "communication.pb.h"

#include <pb_decode.h>
#include <pb_encode.h>

#include <algorithm>
#include <limits>

namespace sss::communication::core::wire_codec
{
    namespace
    {
        /**
         * @brief Non-owning outbound byte slice bound to a nanopb encode callback.
         */
        struct OutboundByteSlice
        {
            /**
             * @brief True when the field must be emitted on the wire even if byte length is zero.
             */
            bool present{false};

            /**
             * @brief Non-owning pointer to caller-supplied source bytes.
             */
            uint8_t const *pointer{nullptr};

            /**
             * @brief Number of bytes referenced by pointer.
             */
            std::size_t length{0U};
        };

        /**
         * @brief Non-owning inbound byte slice populated during nanopb zero-copy decoding.
         */
        struct InboundByteSlice
        {
            /**
             * @brief True when the corresponding wire field appeared in the message stream.
             */
            bool present{false};

            /**
             * @brief Non-owning pointer into the decoded frame buffer for this field payload.
             */
            uint8_t const *pointer{nullptr};

            /**
             * @brief Byte length captured for this field payload.
             */
            std::size_t length{0U};
        };

        /**
         * @brief Aggregate capture state populated across nanopb callbacks during one decode pass.
         */
        struct DecodeCaptureContext
        {
            /**
             * @brief Captured outer MeshFrame source node identifier slice.
             */
            InboundByteSlice source_identifier{};

            /**
             * @brief Captured DataFrame chunk payload slice.
             */
            InboundByteSlice data_payload{};

            /**
             * @brief Captured DataFrame subject string slice.
             */
            InboundByteSlice data_subject{};
        };

        /**
         * @brief Encode an OutboundByteSlice as a length-delimited bytes or string protobuf field.
         * @param stream Active nanopb output stream.
         * @param field Field descriptor currently being encoded.
         * @param argument Address of pointer to an immutable OutboundByteSlice structure.
         * @returns True on encoding success, false on stream error or overflow.
         */
        bool encode_bytes_slice_callback(pb_ostream_t *const stream, pb_field_t const *const field, void *const *const argument) noexcept
        {
            auto const *const slice = static_cast<OutboundByteSlice const *>(*argument);
            if ((slice == nullptr) || !slice->present)
                return true;

            if ((slice->length > 0U) && (slice->pointer == nullptr))
                return false;

            if (!pb_encode_tag_for_field(stream, field))
                return false;

            static uint8_t const empty_byte_sentinel = 0U;
            uint8_t const *const safe_pointer = (((slice->length > 0U) && (slice->pointer != nullptr)) ? slice->pointer : &empty_byte_sentinel);
            return pb_encode_string(stream, safe_pointer, slice->length);
        }

        /**
         * @brief Capture a zero-copy byte slice directly from a buffer-backed nanopb input stream.
         * @param stream Active nanopb sub-stream bounded to the field length.
         * @param field Field descriptor being decoded (unused).
         * @param argument Address of pointer to a mutable InboundByteSlice destination.
         * @returns True on successful advance past the field bytes, false on invalid stream or state.
         */
        bool decode_bytes_slice_callback(pb_istream_t *const stream, pb_field_t const *const field, void **const argument) noexcept
        {
            (void)field;
            auto *const slice = static_cast<InboundByteSlice *>(*argument);
            if ((stream == nullptr) || (slice == nullptr))
                return false;

            std::size_t const remaining_bytes = stream->bytes_left;
            uint8_t const *const source_pointer = ((remaining_bytes > 0U) ? static_cast<uint8_t const *>(stream->state) : nullptr);
            if ((remaining_bytes > 0U) && (source_pointer == nullptr))
                return false;

            if (!pb_read(stream, nullptr, remaining_bytes))
                return false;

            slice->present = true;
            slice->pointer = source_pointer;
            slice->length = remaining_bytes;
            return true;
        }

        /**
         * @brief Convert core public ReliabilityMode into nanopb enum representation.
         * @param reliability_mode Public delivery reliability mode.
         * @returns Corresponding nanopb ReliabilityMode enumerator.
         */
        [[nodiscard]] constexpr sss_communication_proto_ReliabilityMode to_nanopb_reliability_mode(ReliabilityMode const reliability_mode) noexcept
        {
            return ((reliability_mode == ReliabilityMode::RELIABLE) ? sss_communication_proto_ReliabilityMode_RELIABLE : sss_communication_proto_ReliabilityMode_UNRELIABLE);
        }

        /**
         * @brief Populate a stack-allocated nanopb handshake MeshFrame structure and callback slices.
         * @param source_identifier Originating 16-byte node identifier.
         * @param listen_port Optional peer listening port number.
         * @param source_slice Caller-owned storage for the source identifier encode callback.
         * @returns Configured nanopb MeshFrame structure bound to the caller-owned slice storage.
         */
        [[nodiscard]] sss_communication_proto_MeshFrame make_handshake_frame(NodeIdentifier const &source_identifier, std::optional<uint16_t> const listen_port, OutboundByteSlice &source_slice) noexcept
        {
            source_slice.present = true;
            source_slice.pointer = source_identifier.data();
            source_slice.length = source_identifier.size();

            sss_communication_proto_MeshFrame frame = sss_communication_proto_MeshFrame_init_zero;
            frame.mode = sss_communication_proto_ReliabilityMode_RELIABLE;
            frame.source_universally_unique_identifier.funcs.encode = encode_bytes_slice_callback;
            frame.source_universally_unique_identifier.arg = &source_slice;
            frame.has_handshake = true;

            sss_communication_proto_HandshakeFrame &handshake = frame.handshake;
            handshake.protocol_version = sss_communication_proto_ProtocolVersion_PROTOCOL_VERSION_1;
            handshake.has_listen_port = listen_port.has_value();
            handshake.listen_port = (listen_port.has_value() ? static_cast<uint32_t>(listen_port.value()) : 0U);
            return frame;
        }

        /**
         * @brief Populate a stack-allocated nanopb data chunk MeshFrame structure and callback slices.
         * @param reliability_mode Delivery reliability mode for the chunk.
         * @param source_identifier Originating 16-byte node identifier.
         * @param sequence_number Logical message sequence number.
         * @param chunk_index Zero-based index of this chunk.
         * @param total_chunks Total chunk count for the logical message.
         * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
         * @param subject Optional message subject string (present only on chunk zero).
         * @param payload_pointer Pointer to raw payload slice bytes, or nullptr when empty.
         * @param payload_length Byte length of the chunk payload slice.
         * @param source_slice Caller-owned storage for the source identifier encode callback.
         * @param payload_slice Caller-owned storage for the chunk payload encode callback.
         * @param subject_slice Caller-owned storage for the optional subject encode callback.
         * @returns Configured nanopb MeshFrame structure bound to the caller-owned slice storage.
         */
        [[nodiscard]] sss_communication_proto_MeshFrame make_data_frame(ReliabilityMode const reliability_mode, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, int64_t const timestamp_milliseconds, std::optional<std::string_view> const subject, uint8_t const *payload_pointer, std::size_t const payload_length, OutboundByteSlice &source_slice, OutboundByteSlice &payload_slice, OutboundByteSlice &subject_slice) noexcept
        {
            source_slice.present = true;
            source_slice.pointer = source_identifier.data();
            source_slice.length = source_identifier.size();

            payload_slice.present = (payload_length > 0U);
            payload_slice.pointer = payload_pointer;
            payload_slice.length = payload_length;

            subject_slice.present = subject.has_value();
            subject_slice.pointer = ((subject.has_value() && !subject.value().empty()) ? reinterpret_cast<uint8_t const *>(subject.value().data()) : nullptr);
            subject_slice.length = (subject.has_value() ? subject.value().size() : 0U);

            sss_communication_proto_MeshFrame frame = sss_communication_proto_MeshFrame_init_zero;
            frame.mode = to_nanopb_reliability_mode(reliability_mode);
            frame.source_universally_unique_identifier.funcs.encode = encode_bytes_slice_callback;
            frame.source_universally_unique_identifier.arg = &source_slice;
            frame.has_data = true;

            sss_communication_proto_DataFrame &data_message = frame.data;
            data_message.sequence_number = sequence_number;
            data_message.chunk_index = chunk_index;
            data_message.total_chunks = total_chunks;
            data_message.payload.funcs.encode = encode_bytes_slice_callback;
            data_message.payload.arg = &payload_slice;
            data_message.timestamp_milliseconds = timestamp_milliseconds;
            data_message.subject.funcs.encode = encode_bytes_slice_callback;
            data_message.subject.arg = &subject_slice;
            return frame;
        }

        /**
         * @brief Serialize an already-prepared nanopb MeshFrame into a caller destination buffer.
         * @param frame Configured nanopb MeshFrame ready for serialization.
         * @param destination_buffer Target writable byte buffer.
         * @param destination_capacity Total byte capacity of destination_buffer.
         * @returns Bytes written to destination_buffer, or zero on invalid input or capacity overflow.
         */
        [[nodiscard]] std::size_t encode_prepared_mesh_frame(sss_communication_proto_MeshFrame const &frame, uint8_t *destination_buffer, std::size_t const destination_capacity) noexcept
        {
            if ((destination_buffer == nullptr) || (destination_capacity == 0U))
                return 0U;

            pb_ostream_t output_stream = pb_ostream_from_buffer(destination_buffer, destination_capacity);
            if (!pb_encode(&output_stream, sss_communication_proto_MeshFrame_fields, &frame))
                return 0U;

            return output_stream.bytes_written;
        }
    } // namespace

    bool decode_mesh_frame(uint8_t const *frame_bytes, std::size_t const frame_length, DecodedWireFrame &decoded_output) noexcept
    {
        decoded_output = DecodedWireFrame{};
        if ((frame_bytes == nullptr) || (frame_length == 0U))
            return false;

        DecodeCaptureContext capture_context{};
        sss_communication_proto_MeshFrame frame = sss_communication_proto_MeshFrame_init_zero;
        frame.source_universally_unique_identifier.funcs.decode = decode_bytes_slice_callback;
        frame.source_universally_unique_identifier.arg = &capture_context.source_identifier;
        frame.data.payload.funcs.decode = decode_bytes_slice_callback;
        frame.data.payload.arg = &capture_context.data_payload;
        frame.data.subject.funcs.decode = decode_bytes_slice_callback;
        frame.data.subject.arg = &capture_context.data_subject;

        pb_istream_t input_stream = pb_istream_from_buffer(frame_bytes, frame_length);
        if (!pb_decode(&input_stream, sss_communication_proto_MeshFrame_fields, &frame))
            return false;

        decoded_output.reliability_mode = ((frame.mode == sss_communication_proto_ReliabilityMode_RELIABLE) ? ReliabilityMode::RELIABLE : ReliabilityMode::UNRELIABLE);
        decoded_output.source_identifier_pointer = capture_context.source_identifier.pointer;
        decoded_output.source_identifier_length = capture_context.source_identifier.length;

        if (frame.has_handshake)
        {
            sss_communication_proto_HandshakeFrame const &handshake = frame.handshake;
            decoded_output.kind = WireFrameKind::HANDSHAKE;
            decoded_output.handshake.is_supported_protocol_version = (handshake.protocol_version == sss_communication_proto_ProtocolVersion_PROTOCOL_VERSION_1);
            decoded_output.handshake.has_listen_port = handshake.has_listen_port;
            decoded_output.handshake.listen_port = handshake.listen_port;
        }
        else if (frame.has_data)
        {
            sss_communication_proto_DataFrame const &data_message = frame.data;
            decoded_output.kind = WireFrameKind::DATA;
            decoded_output.data.sequence_number = data_message.sequence_number;
            decoded_output.data.chunk_index = data_message.chunk_index;
            decoded_output.data.total_chunks = data_message.total_chunks;
            decoded_output.data.timestamp_milliseconds = data_message.timestamp_milliseconds;
            decoded_output.data.has_subject = capture_context.data_subject.present;
            if ((capture_context.data_subject.length > 0U) && (capture_context.data_subject.pointer != nullptr))
                decoded_output.data.subject = std::string_view(reinterpret_cast<char const *>(capture_context.data_subject.pointer), capture_context.data_subject.length);
            decoded_output.data.payload_pointer = capture_context.data_payload.pointer;
            decoded_output.data.payload_length = capture_context.data_payload.length;
        }
        else
        {
            decoded_output.kind = WireFrameKind::UNKNOWN;
        }

        return true;
    }

    std::size_t measure_handshake_frame(NodeIdentifier const &source_identifier, std::optional<uint16_t> const listen_port) noexcept
    {
        OutboundByteSlice source_slice{};
        sss_communication_proto_MeshFrame const frame = make_handshake_frame(source_identifier, listen_port, source_slice);

        std::size_t encoded_size = 0U;
        if (!pb_get_encoded_size(&encoded_size, sss_communication_proto_MeshFrame_fields, &frame))
            return 0U;
        return encoded_size;
    }

    std::size_t encode_handshake_frame(uint8_t *destination_buffer, std::size_t const destination_capacity, NodeIdentifier const &source_identifier, std::optional<uint16_t> const listen_port) noexcept
    {
        OutboundByteSlice source_slice{};
        sss_communication_proto_MeshFrame const frame = make_handshake_frame(source_identifier, listen_port, source_slice);
        return encode_prepared_mesh_frame(frame, destination_buffer, destination_capacity);
    }

    std::size_t measure_data_frame(ReliabilityMode const reliability_mode, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, int64_t const timestamp_milliseconds, std::optional<std::string_view> const subject, uint8_t const *payload_pointer, std::size_t const payload_length) noexcept
    {
        OutboundByteSlice source_slice{};
        OutboundByteSlice payload_slice{};
        OutboundByteSlice subject_slice{};
        sss_communication_proto_MeshFrame const frame = make_data_frame(reliability_mode, source_identifier, sequence_number, chunk_index, total_chunks, timestamp_milliseconds, subject, payload_pointer, payload_length, source_slice, payload_slice, subject_slice);

        std::size_t encoded_size = 0U;
        if (!pb_get_encoded_size(&encoded_size, sss_communication_proto_MeshFrame_fields, &frame))
            return 0U;
        return encoded_size;
    }

    std::size_t encode_data_frame(uint8_t *destination_buffer, std::size_t const destination_capacity, ReliabilityMode const reliability_mode, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, int64_t const timestamp_milliseconds, std::optional<std::string_view> const subject, uint8_t const *payload_pointer, std::size_t const payload_length) noexcept
    {
        OutboundByteSlice source_slice{};
        OutboundByteSlice payload_slice{};
        OutboundByteSlice subject_slice{};
        sss_communication_proto_MeshFrame const frame = make_data_frame(reliability_mode, source_identifier, sequence_number, chunk_index, total_chunks, timestamp_milliseconds, subject, payload_pointer, payload_length, source_slice, payload_slice, subject_slice);
        return encode_prepared_mesh_frame(frame, destination_buffer, destination_capacity);
    }

    std::size_t calculate_chunk_payload_size(std::size_t const slot_size_bytes, ReliabilityMode const reliability_mode, std::size_t const wire_headroom_bytes) noexcept
    {
        // Unreliable messages transmit as datagrams bounded by the calculated network MTU and slot size.
        if (reliability_mode == ReliabilityMode::UNRELIABLE)
        {
            std::size_t const slot_wire_budget = ((slot_size_bytes > wire_headroom_bytes) ? (slot_size_bytes - wire_headroom_bytes) : 0U);
            std::size_t const effective_datagram_budget = std::min(SAFE_INITIAL_DATAGRAM_WIRE_BUDGET_BYTES, slot_wire_budget);
            if (effective_datagram_budget > PROTOBUF_BASE_OVERHEAD)
                return (effective_datagram_budget - PROTOBUF_BASE_OVERHEAD);
            return 1U;
        }

        // Reliable streams transmit over stream frames using memory arena slot capacity.
        if (slot_size_bytes > FRAME_OVERHEAD_ALLOWANCE)
            return (slot_size_bytes - FRAME_OVERHEAD_ALLOWANCE);

        if (slot_size_bytes > (wire_headroom_bytes + PROTOBUF_BASE_OVERHEAD))
            return (slot_size_bytes - (wire_headroom_bytes + PROTOBUF_BASE_OVERHEAD));

        return 1U;
    }

    std::size_t calculate_initial_chunk_payload_size(std::size_t const slot_size_bytes, std::string_view const subject, ReliabilityMode const reliability_mode, std::size_t const wire_headroom_bytes) noexcept
    {
        if (reliability_mode == ReliabilityMode::UNRELIABLE)
        {
            std::size_t const slot_wire_budget = ((slot_size_bytes > wire_headroom_bytes) ? (slot_size_bytes - wire_headroom_bytes) : 0U);
            std::size_t const effective_datagram_budget = std::min(SAFE_INITIAL_DATAGRAM_WIRE_BUDGET_BYTES, slot_wire_budget);
            std::size_t const initial_chunk_metadata = (PROTOBUF_BASE_OVERHEAD + subject.size());
            if (effective_datagram_budget > initial_chunk_metadata)
                return (effective_datagram_budget - initial_chunk_metadata);
            return 0U;
        }

        std::size_t const default_chunk_capacity = calculate_chunk_payload_size(slot_size_bytes, reliability_mode, wire_headroom_bytes);
        std::size_t const initial_slot_overhead = ((wire_headroom_bytes + PROTOBUF_BASE_OVERHEAD) + subject.size());
        std::size_t const maximum_slot_initial_payload = ((slot_size_bytes > initial_slot_overhead) ? (slot_size_bytes - initial_slot_overhead) : 0U);
        return std::min(default_chunk_capacity, maximum_slot_initial_payload);
    }

    uint32_t calculate_total_chunks(std::size_t const slot_size_bytes, std::string_view const subject, std::size_t const payload_size, ReliabilityMode const reliability_mode, std::size_t const wire_headroom_bytes) noexcept
    {
        std::size_t const default_chunk_capacity = calculate_chunk_payload_size(slot_size_bytes, reliability_mode, wire_headroom_bytes);
        std::size_t const initial_chunk_capacity = calculate_initial_chunk_payload_size(slot_size_bytes, subject, reliability_mode, wire_headroom_bytes);

        std::size_t total_chunks_count = 1U;
        if (payload_size > initial_chunk_capacity)
        {
            std::size_t const remaining_payload_size = (payload_size - initial_chunk_capacity);
            std::size_t const effective_continuation = ((default_chunk_capacity > 0U) ? default_chunk_capacity : 1U);
            total_chunks_count = ((1U + ((remaining_payload_size - 1U) / effective_continuation)) + 1U);
        }
        if (total_chunks_count > static_cast<std::size_t>(std::numeric_limits<uint32_t>::max()))
            return std::numeric_limits<uint32_t>::max();
        return static_cast<uint32_t>(total_chunks_count);
    }
} // namespace sss::communication::core::wire_codec
