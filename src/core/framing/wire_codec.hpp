#pragma once

#include <sss/communication/communication.hpp>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace sss::communication::core::wire_codec
{
    /**
     * @brief Default leading wire headroom bytes reserved ahead of each framed chunk (16 bytes).
     */
    constexpr std::size_t DEFAULT_WIRE_HEADROOM_BYTES = 16U;

    /**
     * @brief Standard IPv6 minimum Maximum Transmission Unit per RFC 8200 (1280 bytes).
     */
    constexpr std::size_t IPV6_MINIMUM_MAXIMUM_TRANSMISSION_UNIT = 1280U;

    /**
     * @brief Byte size of standard IPv6 fixed header per RFC 8200 (40 bytes).
     */
    constexpr std::size_t IPV6_HEADER_SIZE = 40U;

    /**
     * @brief Byte size of standard UDP datagram header per RFC 768 (8 bytes).
     */
    constexpr std::size_t UDP_HEADER_SIZE = 8U;

    /**
     * @brief Conservative byte overhead estimate for QUIC short header and AEAD authentication tag (32 bytes).
     */
    constexpr std::size_t QUIC_TRANSPORT_OVERHEAD = 32U;

    /**
     * @brief Target maximum datagram frame boundary ensuring UDP packets avoid IP fragmentation (1200 bytes).
     */
    constexpr std::size_t TARGET_DATAGRAM_MAXIMUM_TRANSMISSION_UNIT = (((IPV6_MINIMUM_MAXIMUM_TRANSMISSION_UNIT - IPV6_HEADER_SIZE) - UDP_HEADER_SIZE) - QUIC_TRANSPORT_OVERHEAD);

    /**
     * @brief Safe initial QUIC datagram wire budget in bytes fitting inside libwebsockets initial 1280-byte MTU before PMTUD completes (1160 bytes).
     */
    constexpr std::size_t SAFE_INITIAL_DATAGRAM_WIRE_BUDGET_BYTES = 1160U;

    /**
     * @brief Estimated base wire overhead for Protocol Buffers message framing (64 bytes).
     */
    constexpr std::size_t PROTOBUF_BASE_OVERHEAD = 64U;

    /**
     * @brief Maximum permitted unreliable datagram chunk payload size in bytes below the target MTU (1136 bytes).
     */
    constexpr std::size_t MAXIMUM_UNRELIABLE_CHUNK_PAYLOAD_BYTES = (TARGET_DATAGRAM_MAXIMUM_TRANSMISSION_UNIT - PROTOBUF_BASE_OVERHEAD);

    /**
     * @brief Conservative buffer allowance for variable length framing overheads (512 bytes).
     */
    constexpr std::size_t FRAME_OVERHEAD_ALLOWANCE = 512U;

    static_assert(MAXIMUM_UNRELIABLE_CHUNK_PAYLOAD_BYTES == MAXIMUM_SUBJECT_LENGTH, "Maximum unreliable chunk payload must match MAXIMUM_SUBJECT_LENGTH");

    /**
     * @brief Hard safety limit on total chunks allowed per logical message sequence (65,536 chunks).
     */
    constexpr uint32_t MAXIMUM_CHUNKS_PER_SEQUENCE = 65536U;

    /**
     * @brief Identifies the active payload variant decoded from a wire mesh frame.
     */
    enum class WireFrameKind : uint8_t
    {
        /**
         * @brief Frame contains no recognized payload variant.
         */
        UNKNOWN = 0U,

        /**
         * @brief Frame carries a peer handshake payload.
         */
        HANDSHAKE = 1U,

        /**
         * @brief Frame carries a logical broadcast data chunk.
         */
        DATA = 2U
    };

    /**
     * @brief Non-owning view of a decoded handshake payload extracted from wire format.
     */
    struct WireHandshakeView
    {
        /**
         * @brief True when the peer advertised the supported wire protocol version.
         */
        bool is_supported_protocol_version{false};

        /**
         * @brief True when the peer included a listening port field.
         */
        bool has_listen_port{false};

        /**
         * @brief TCP/QUIC listening port advertised by the remote peer.
         */
        uint32_t listen_port{0U};
    };

    /**
     * @brief Non-owning view of a decoded data chunk payload pointing into input wire bytes.
     */
    struct WireDataView
    {
        /**
         * @brief Logical sequence number assigned to the chunk.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Zero-based chunk index within the sequence.
         */
        uint32_t chunk_index{0U};

        /**
         * @brief Total chunk count expected for the sequence.
         */
        uint32_t total_chunks{0U};

        /**
         * @brief Sender-recorded Unix epoch timestamp in milliseconds.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief True when the decoded frame includes a subject field.
         */
        bool has_subject{false};

        /**
         * @brief Non-owning view of the subject string inside the input buffer.
         */
        std::string_view subject{};

        /**
         * @brief Non-owning pointer to chunk payload bytes inside the input buffer.
         */
        uint8_t const *payload_pointer{nullptr};

        /**
         * @brief Byte length of the decoded chunk payload.
         */
        std::size_t payload_length{0U};
    };

    /**
     * @brief Non-owning view of a decoded top-level mesh wire frame.
     */
    struct DecodedWireFrame
    {
        /**
         * @brief Payload variant carried inside the mesh frame.
         */
        WireFrameKind kind{WireFrameKind::UNKNOWN};

        /**
         * @brief Delivery reliability mode specified in the outer frame header.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Non-owning pointer to the originating source node identifier bytes.
         */
        uint8_t const *source_identifier_pointer{nullptr};

        /**
         * @brief Byte length of the originating source node identifier field.
         */
        std::size_t source_identifier_length{0U};

        /**
         * @brief Decoded handshake view valid when kind equals HANDSHAKE.
         */
        WireHandshakeView handshake{};

        /**
         * @brief Decoded data chunk view valid when kind equals DATA.
         */
        WireDataView data{};
    };

    /**
     * @brief Decode one serialized MeshFrame buffer into zero-copy non-owning views.
     * @param frame_bytes Pointer to serialized protobuf frame bytes without length prefix.
     * @param frame_length Byte length of the serialized protobuf frame.
     * @param decoded_output Output structure populated with pointers into frame_bytes.
     * @returns True when decoding succeeds cleanly, false on null input or malformed protobuf bytes.
     */
    [[nodiscard]] bool decode_mesh_frame(uint8_t const *frame_bytes, std::size_t const frame_length, DecodedWireFrame &decoded_output) noexcept;

    /**
     * @brief Calculate the exact serialized protobuf byte length of a handshake frame.
     * @param source_identifier Originating 16-byte node identifier.
     * @param listen_port Optional peer listening port number.
     * @returns Exact serialized protobuf byte count, or zero when measurement fails.
     */
    [[nodiscard]] std::size_t measure_handshake_frame(NodeIdentifier const &source_identifier, std::optional<uint16_t> const listen_port) noexcept;

    /**
     * @brief Serialize a handshake frame directly into a caller-supplied destination buffer.
     * @param destination_buffer Target writable byte buffer.
     * @param destination_capacity Total byte capacity of destination_buffer.
     * @param source_identifier Originating 16-byte node identifier.
     * @param listen_port Optional peer listening port number.
     * @returns Number of serialized protobuf bytes written, or zero on error or overflow.
     */
    [[nodiscard]] std::size_t encode_handshake_frame(uint8_t *destination_buffer, std::size_t const destination_capacity, NodeIdentifier const &source_identifier, std::optional<uint16_t> const listen_port) noexcept;

    /**
     * @brief Calculate the exact serialized protobuf byte length of a data chunk frame.
     * @param reliability_mode Delivery reliability mode for the chunk.
     * @param source_identifier Originating 16-byte node identifier.
     * @param sequence_number Logical message sequence number.
     * @param chunk_index Zero-based index of this chunk.
     * @param total_chunks Total chunk count for the logical message.
     * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
     * @param subject Optional message subject string (present only on chunk zero).
     * @param payload_pointer Pointer to raw payload slice bytes, or nullptr when empty.
     * @param payload_length Byte length of the chunk payload slice.
     * @returns Exact serialized protobuf byte count, or zero when measurement fails.
     */
    [[nodiscard]] std::size_t measure_data_frame(ReliabilityMode const reliability_mode, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, int64_t const timestamp_milliseconds, std::optional<std::string_view> const subject, uint8_t const *payload_pointer, std::size_t const payload_length) noexcept;

    /**
     * @brief Serialize a data chunk frame directly into a caller-supplied destination buffer.
     * @param destination_buffer Target writable byte buffer.
     * @param destination_capacity Total byte capacity of destination_buffer.
     * @param reliability_mode Delivery reliability mode for the chunk.
     * @param source_identifier Originating 16-byte node identifier.
     * @param sequence_number Logical message sequence number.
     * @param chunk_index Zero-based index of this chunk.
     * @param total_chunks Total chunk count for the logical message.
     * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
     * @param subject Optional message subject string (present only on chunk zero).
     * @param payload_pointer Pointer to raw payload slice bytes, or nullptr when empty.
     * @param payload_length Byte length of the chunk payload slice.
     * @returns Number of serialized protobuf bytes written, or zero on error or overflow.
     */
    [[nodiscard]] std::size_t encode_data_frame(uint8_t *destination_buffer, std::size_t const destination_capacity, ReliabilityMode const reliability_mode, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, int64_t const timestamp_milliseconds, std::optional<std::string_view> const subject, uint8_t const *payload_pointer, std::size_t const payload_length) noexcept;

    /**
     * @brief Calculate the chunk payload size from the reliability mode and arena slot size.
     * @param slot_size_bytes Fixed arena slot size in bytes.
     * @param reliability_mode Reliability mode.
     * @param wire_headroom_bytes Leading headroom bytes reserved ahead of each framed wire chunk.
     * @returns Chunk payload size in bytes.
     */
    [[nodiscard]] std::size_t calculate_chunk_payload_size(std::size_t const slot_size_bytes, ReliabilityMode const reliability_mode, std::size_t const wire_headroom_bytes = DEFAULT_WIRE_HEADROOM_BYTES) noexcept;

    /**
     * @brief Calculate the initial chunk (chunk zero) payload size accounting for subject metadata.
     * @param slot_size_bytes Fixed arena slot size in bytes.
     * @param subject Topic subject string view.
     * @param reliability_mode Reliability mode.
     * @param wire_headroom_bytes Leading headroom bytes reserved ahead of each framed wire chunk.
     * @returns Initial chunk payload size in bytes.
     */
    [[nodiscard]] std::size_t calculate_initial_chunk_payload_size(std::size_t const slot_size_bytes, std::string_view const subject, ReliabilityMode const reliability_mode, std::size_t const wire_headroom_bytes = DEFAULT_WIRE_HEADROOM_BYTES) noexcept;

    /**
     * @brief Calculate the total number of wire chunks required for a message payload.
     * @param slot_size_bytes Fixed arena slot size in bytes.
     * @param subject Topic subject string view.
     * @param payload_size Binary payload size in bytes.
     * @param reliability_mode Reliability mode.
     * @param wire_headroom_bytes Leading headroom bytes reserved ahead of each framed wire chunk.
     * @returns Total count of chunk frames.
     */
    [[nodiscard]] uint32_t calculate_total_chunks(std::size_t const slot_size_bytes, std::string_view const subject, std::size_t const payload_size, ReliabilityMode const reliability_mode, std::size_t const wire_headroom_bytes = DEFAULT_WIRE_HEADROOM_BYTES) noexcept;
} // namespace sss::communication::core::wire_codec
