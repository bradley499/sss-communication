#pragma once

#include <sss/communication/communication.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Strongly-typed opaque handle identifying a transport connection or stream without library pointer types.
     */
    enum class TransportHandle : uint64_t
    {
        /**
         * @brief Sentinel value representing an invalid or unassigned transport handle.
         */
        INVALID = 0
    };

    /**
     * @brief Strongly typed numeric endpoint identifier decoupling protocol state from network library pointers.
     */
    enum class EndpointIdentifier : uint32_t
    {
        /**
         * @brief Sentinel value representing an unassigned or invalid endpoint handle.
         */
        INVALID = 0,

        /**
         * @brief Reserved identifier representing the local node self-endpoint.
         */
        LOCAL_NODE = 1
    };

    /**
     * @brief Sentinel value representing an unassigned or invalid inbound buffer lease token.
     */
    constexpr uint64_t INVALID_BUFFER_TOKEN = 0ULL;

    /**
     * @brief Maximum permitted wire chunk count per logical message sequence.
     */
    constexpr uint32_t MESH_CORE_MAXIMUM_CHUNKS_PER_SEQUENCE = 65536U;

    /**
     * @brief Maximum permitted inline chunk storage capacity inside reassembly contexts.
     */
    constexpr std::size_t MESH_CORE_MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY = 64U;

    /**
     * @brief Check whether a binary node identifier contains only zero bytes.
     * @param identifier Binary node identifier to inspect.
     * @returns True if all bytes equal zero, false otherwise.
     */
    [[nodiscard]] inline bool is_node_identifier_empty(NodeIdentifier const &identifier) noexcept
    {
        for (uint8_t const byte_value : identifier)
            if (byte_value != 0U)
                return false;
        return true;
    }

    /**
     * @brief Construct a TransportHandle from an unsigned 64-bit integer value.
     * @param raw_value Unsigned 64-bit integer representation.
     * @returns Strongly-typed TransportHandle wrapping raw_value.
     */
    [[nodiscard]] constexpr TransportHandle make_transport_handle(uint64_t const raw_value) noexcept
    {
        return static_cast<TransportHandle>(raw_value);
    }

    /**
     * @brief Decoded handshake frame data extracted from wire format.
     */
    struct DecodedHandshakeFrame
    {
        /**
         * @brief Originating peer binary node identifier.
         */
        NodeIdentifier source_identifier{};

        /**
         * @brief Flag indicating whether the peer reported the supported protocol version.
         */
        bool is_supported_protocol_version{false};

        /**
         * @brief Flag indicating whether the listen port field was present on the wire.
         */
        bool has_listen_port{false};

        /**
         * @brief Peer advertised listening port number.
         */
        uint32_t listen_port{0U};

        /**
         * @brief Total length of the serialized wire frame including varint prefix.
         */
        std::size_t wire_bytes_length{0U};
    };

    /**
     * @brief Decoded inbound data chunk frame extracted from wire format.
     */
    struct DecodedDataFrame
    {
        /**
         * @brief Originating node binary identifier.
         */
        NodeIdentifier source_identifier{};

        /**
         * @brief Reliability mode of the frame.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Logical sequence number of the message.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Zero-based chunk index within the sequence.
         */
        uint32_t chunk_index{0U};

        /**
         * @brief Total chunks expected for the logical sequence.
         */
        uint32_t total_chunks{0U};

        /**
         * @brief Flag indicating whether a topic subject field was present on the wire.
         */
        bool has_subject{false};

        /**
         * @brief Topic subject string view backed by the parsed frame or resolved reassembly metadata.
         */
        std::string_view subject{};

        /**
         * @brief Origin creation timestamp in milliseconds.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief Pointer to decoded chunk binary payload bytes.
         */
        uint8_t const *payload_pointer{nullptr};

        /**
         * @brief Byte length of decoded chunk binary payload.
         */
        std::size_t payload_length{0U};

        /**
         * @brief Pointer to complete varint-prefixed wire bytes for relay forwarding.
         */
        uint8_t const *raw_wire_pointer{nullptr};

        /**
         * @brief Total length of varint-prefixed wire bytes.
         */
        std::size_t raw_wire_length{0U};

        /**
         * @brief Number of bytes consumed by the leading varint length prefix.
         */
        std::size_t wire_prefix_length{0U};
    };

    /**
     * @brief Decision returned by incoming subject filter evaluation.
     */
    enum class IncomingSubjectFilterAction
    {
        /**
         * @brief Subject is permitted for ingress processing and reassembly.
         */
        ALLOW = 0,

        /**
         * @brief Reject sequence across all peers and insert into the global drop cache.
         */
        DROP_GLOBAL = 1,

        /**
         * @brief Reject sequence for the current session only without inserting into the global drop cache.
         */
        DROP_SESSION_ONLY = 2,

        /**
         * @brief Discard the current frame silently without altering the global drop cache.
         */
        IGNORE = 3
    };

    /**
     * @brief Default safety margin bytes added beyond maximum frame length when accumulating stream bytes.
     */
    constexpr std::size_t MESH_CORE_DEFAULT_STREAM_SAFETY_MARGIN_BYTES = 1024U;

    /**
     * @brief Configuration parameters constructing an isolated MeshCore protocol instance and its private arena.
     */
    struct MeshCoreConfiguration
    {
        /**
         * @brief Total static memory arena capacity in bytes preallocated on initialization.
         */
        std::size_t arena_size_bytes{(32ULL * 1024ULL * 1024ULL)};

        /**
         * @brief Fixed byte size of each preallocated memory arena slot.
         */
        std::size_t arena_slot_size_bytes{65536U};

        /**
         * @brief Maximum permitted dynamic heap overflow budget in bytes when fixed slots are full or payload exceeds one slot.
         */
        std::size_t arena_maximum_heap_overflow_bytes{(64ULL * 1024ULL * 1024ULL)};

        /**
         * @brief Maximum permitted assembled message payload size in bytes.
         */
        std::size_t maximum_message_size_bytes{(32ULL * 1024ULL * 1024ULL)};

        /**
         * @brief Maximum permitted single wire frame payload size in bytes during stream defragmentation.
         */
        std::size_t maximum_frame_payload_bytes{65536U};

        /**
         * @brief Maximum entry capacity of the dropped sequence suppression cache.
         */
        std::size_t drop_cache_capacity{4096U};

        /**
         * @brief Maximum entry capacity of the inbound chunk deduplication cache.
         */
        std::size_t deduplication_cache_capacity{4096U};

        /**
         * @brief Maximum incomplete orphaned continuation chunks permitted per remote source peer.
         */
        uint32_t maximum_orphaned_packets_per_peer{64U};

        /**
         * @brief Expiration timeout in milliseconds for incomplete unreliable message reassemblies.
         */
        uint32_t unreliable_reassembly_timeout_milliseconds{1000U};

        /**
         * @brief Expiration timeout in milliseconds for incomplete reliable message reassemblies.
         */
        uint32_t reliable_reassembly_timeout_milliseconds{5000U};

        /**
         * @brief Inline chunk storage threshold inside each reassembly context.
         */
        uint32_t reassembly_inline_chunk_capacity{64U};

        /**
         * @brief Preallocated object pool capacity for reassembly contexts.
         */
        uint32_t reassembly_context_pool_capacity{256U};

        /**
         * @brief Flag enabling unreliable ingress dropping when arena saturation meets threshold.
         */
        bool enable_ingress_saturation_drop{false};

        /**
         * @brief Arena saturation ratio threshold triggering unreliable ingress dropping.
         */
        double ingress_saturation_drop_threshold{0.9};

        /**
         * @brief Leading wire headroom bytes reserved ahead of outbound framed chunks.
         */
        std::size_t wire_headroom_bytes{16U};

        /**
         * @brief Initial slot count preallocated in the generational inbound leased buffer table.
         */
        std::size_t leased_message_buffer_capacity{256U};

        /**
         * @brief Optional hard cap on concurrently tracked active reassembly contexts (zero uses per-peer orphan eviction only).
         */
        std::size_t maximum_active_reassembly_contexts{0U};

        /**
         * @brief Number of preallocated small chunk slots in ReassemblyChunkPool.
         */
        std::size_t reassembly_small_chunk_slot_count{4096U};

        /**
         * @brief Number of preallocated large chunk slots in ReassemblyChunkPool.
         */
        std::size_t reassembly_large_chunk_slot_count{128U};

        /**
         * @brief Explicit overflow chunk entry capacity preallocated per pooled ReassemblyContext (zero derives from maximum_message_size_bytes when overflow is disabled).
         */
        uint32_t reassembly_preallocated_chunk_capacity{0U};

        /**
         * @brief Preallocated slot count for active and recycled stream frame decoder buffers.
         */
        std::size_t stream_decoder_buffer_capacity{64U};
    };

    /**
     * @brief Chunking parameters returned when preparing a chunked outbound broadcast.
     */
    struct OutboundChunkPlan
    {
        /**
         * @brief Total number of wire chunks required to transmit the payload.
         */
        uint32_t total_chunks{0U};

        /**
         * @brief Maximum payload byte capacity fitting inside Chunk zero alongside the topic subject.
         */
        uint32_t chunk_zero_capacity{0U};

        /**
         * @brief Maximum payload byte capacity fitting inside each continuation chunk.
         */
        uint32_t continuation_capacity{0U};
    };

    /**
     * @brief Arena-backed or heap-overflow buffer lease tracked by a generational token in MeshCore.
     */
    struct LeasedBuffer
    {
        /**
         * @brief Writable pointer to the start of the leased buffer bytes, or nullptr when invalid.
         */
        uint8_t *data{nullptr};

        /**
         * @brief Usable byte capacity of the leased buffer storage.
         */
        std::size_t capacity{0U};

        /**
         * @brief Generational lease token passed to MeshCore::release_buffer upon drop (INVALID_BUFFER_TOKEN when unbacked).
         */
        uint64_t token{INVALID_BUFFER_TOKEN};

        /**
         * @brief Type-erased shared pin keeping underlying slab or overflow storage valid if MeshCore is destroyed first.
         */
        std::shared_ptr<void> storage_pin{};
    };

    /**
     * @brief Zero-copy reassembled inbound message leased directly from MeshCore's private memory arena.
     *
     * The subject string view is valid only for the duration of the synchronous observer or drain callback;
     * callers retaining the message beyond the callback must copy the subject string. Payload bytes remain
     * valid until released via MeshCore::release_buffer and remain memory-safe even if MeshCore
     * is destroyed while payload_buffer.storage_pin is held.
     */
    struct AssembledMessageBuffer
    {
        /**
         * @brief Topic subject view valid during the synchronous delivery callback.
         */
        std::string_view subject{};

        /**
         * @brief Originating peer binary node identifier.
         */
        NodeIdentifier source_node_identifier{};

        /**
         * @brief Origin creation timestamp in milliseconds.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief Assembled payload length in bytes.
         */
        std::size_t payload_size{0U};

        /**
         * @brief Leased buffer holding the assembled payload bytes and release metadata.
         */
        LeasedBuffer payload_buffer{};

        /**
         * @brief Logical sequence number of the completed message.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Delivery reliability mode of the completed message.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Ingress stream transport handle on which completion occurred (TransportHandle::INVALID for datagrams).
         */
        TransportHandle stream_handle{TransportHandle::INVALID};
    };

    /**
     * @brief Metadata describing a completed inbound message copied into a caller buffer via pop_completed_message.
     */
    struct CompletedMessageMetadata
    {
        /**
         * @brief Originating peer binary node identifier.
         */
        NodeIdentifier source_node_identifier{};

        /**
         * @brief Byte length of the leading topic subject written at offset zero of the destination buffer.
         */
        std::size_t subject_length{0U};

        /**
         * @brief Byte length of the binary payload immediately following the topic subject.
         */
        std::size_t payload_size{0U};

        /**
         * @brief Origin creation timestamp in milliseconds.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief Logical sequence number of the completed message.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Delivery reliability mode of the completed message.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Ingress stream transport handle on which completion occurred (TransportHandle::INVALID for datagrams).
         */
        TransportHandle stream_handle{TransportHandle::INVALID};
    };

    /**
     * @brief Host observer driven by MeshCore during inbound wire processing with default no-op policies.
     */
    class MeshCoreInboundObserver
    {
    public:
        /**
         * @brief Virtual destructor.
         */
        virtual ~MeshCoreInboundObserver() = default;

        /**
         * @brief Handle an unrecoverable stream or frame protocol violation.
         */
        virtual void on_protocol_violation()
        {
        }

        /**
         * @brief Check whether the ingress session remains live after processing a frame.
         * @returns True if ingress session remains valid.
         */
        [[nodiscard]] virtual bool is_session_valid() const noexcept
        {
            return true;
        }

        /**
         * @brief Check whether the ingress session has completed handshake negotiation.
         * @returns True if handshake is completed, false otherwise.
         */
        [[nodiscard]] virtual bool is_handshake_completed() const
        {
            return true;
        }

        /**
         * @brief Handle a decoded peer handshake control frame.
         * @param handshake_frame Decoded handshake metadata.
         * @returns True if handshake succeeded or session remains active, false if terminated.
         */
        [[nodiscard]] virtual bool on_handshake_frame(DecodedHandshakeFrame const &handshake_frame)
        {
            (void)handshake_frame;
            return true;
        }

        /**
         * @brief Check whether a sequence has already been marked dropped on the current peer session.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence counter.
         * @returns True if dropped on this session, false otherwise.
         */
        [[nodiscard]] virtual bool is_sequence_dropped_on_session(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const
        {
            (void)source_identifier;
            (void)sequence_number;
            return false;
        }

        /**
         * @brief Evaluate incoming subject admission filters for the current peer session.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence counter.
         * @param subject Resolved topic subject if known.
         * @param chunk_index Zero-based chunk index.
         * @returns Filter action indicating whether to allow, drop, or ignore the sequence.
         */
        [[nodiscard]] virtual IncomingSubjectFilterAction evaluate_incoming_subject_filter(NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::optional<std::string_view> const subject, uint32_t const chunk_index)
        {
            (void)source_identifier;
            (void)sequence_number;
            (void)subject;
            (void)chunk_index;
            return IncomingSubjectFilterAction::ALLOW;
        }

        /**
         * @brief Check whether strict passing filtering is active across connected peers.
         * @returns True if strict passing filtering is active.
         */
        [[nodiscard]] virtual bool is_strict_passing_active() const
        {
            return false;
        }

        /**
         * @brief Check whether any remote strict or restricted peer permits passing the specified subject.
         * @param source_identifier Originating node identifier.
         * @param subject Established topic subject from Chunk zero.
         * @param ingress_endpoint Endpoint identifier of the ingress peer session.
         * @returns True if at least one strict or restricted peer allows forwarding the subject.
         */
        [[nodiscard]] virtual bool is_strict_subject_allowed_on_any_peer(NodeIdentifier const &source_identifier, std::string_view const subject, EndpointIdentifier const ingress_endpoint) const
        {
            (void)source_identifier;
            (void)subject;
            (void)ingress_endpoint;
            return false;
        }

        /**
         * @brief Relay a validated wire data chunk to eligible downstream targets.
         * @param data_frame Decoded wire chunk metadata and raw wire slice.
         * @param ingress_endpoint Endpoint identifier where the chunk arrived.
         * @param ingress_handle Transport handle where the chunk arrived.
         * @param is_strict_buffered_release True when releasing previously buffered strict continuation chunks.
         * @param resolved_subject Resolved topic subject if known for routing decisions.
         * @returns True if any remote or local targets are selected by relay routing.
         */
        [[nodiscard]] virtual bool on_relay_data_frame(DecodedDataFrame const &data_frame, EndpointIdentifier const ingress_endpoint, TransportHandle const ingress_handle, bool const is_strict_buffered_release, std::string_view const resolved_subject)
        {
            (void)data_frame;
            (void)ingress_endpoint;
            (void)ingress_handle;
            (void)is_strict_buffered_release;
            (void)resolved_subject;
            return false;
        }

        /**
         * @brief Request transport backpressure pause for an ingress stream or session.
         * @param stream_handle Stream transport handle to pause.
         */
        virtual void on_backpressure_pause_requested(TransportHandle const stream_handle)
        {
            (void)stream_handle;
        }

        /**
         * @brief Query whether the host accepts immediate zero-copy arena assembly during ingest.
         * @returns True to assemble into LeasedBuffer immediately, false to enqueue the completed context for deferred draining or copying.
         */
        [[nodiscard]] virtual bool has_inbound_delivery_capacity() const
        {
            return true;
        }

        /**
         * @brief Deliver a zero-copy reassembled inbound message leased from MeshCore's private memory arena.
         * @param assembled_message Completed zero-copy message buffer carrying payload lease, sequence, mode, and stream handle.
         */
        virtual void on_message_assembled(AssembledMessageBuffer &&assembled_message)
        {
            (void)assembled_message;
        }
    };
} // namespace sss::communication::core
