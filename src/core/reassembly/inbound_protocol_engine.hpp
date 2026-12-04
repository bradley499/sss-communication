#pragma once

#include <sss/communication/communication.hpp>

#include "arena/memory_arena.hpp"
#include "framing/stream_frame_decoder.hpp"
#include "public/core_types.hpp"
#include "reassembly/reassembly_context.hpp"
#include "reassembly/reassembly_manager.hpp"
#include "reassembly/sequence_cache_table.hpp"
#include "reassembly/strict_sequence_buffer.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Callback converting an assembled exclusive slot message into a leased zero-copy AssembledMessageBuffer.
     */
    using SlotBufferLeaseCallback = std::function<AssembledMessageBuffer(AssembledSlotMessage &&)>;

    /**
     * @brief Configuration parameters governing InboundProtocolEngine capacities and bounds.
     */
    struct InboundProtocolConfiguration
    {
        /**
         * @brief Maximum entry capacity of the dropped sequence suppression cache.
         */
        std::size_t drop_cache_capacity{4096};

        /**
         * @brief Maximum entry capacity of the chunk deduplication cache.
         */
        std::size_t deduplication_cache_capacity{4096};

        /**
         * @brief Maximum incomplete orphaned packets permitted per remote source peer.
         */
        uint32_t maximum_orphaned_packets_per_peer{64};

        /**
         * @brief Reassembly expiration timeout for unreliable messages in milliseconds.
         */
        uint32_t unreliable_reassembly_timeout_milliseconds{1000};

        /**
         * @brief Reassembly expiration timeout for reliable messages in milliseconds.
         */
        uint32_t reliable_reassembly_timeout_milliseconds{5000};

        /**
         * @brief Threshold for inline chunk storage allocation within a reassembly context.
         */
        uint32_t reassembly_inline_chunk_capacity{64};

        /**
         * @brief Preallocated object pool capacity for reassembly contexts.
         */
        uint32_t reassembly_context_pool_capacity{256};

        /**
         * @brief Maximum permitted assembled payload size in bytes.
         */
        std::size_t maximum_message_size_bytes{DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES};

        /**
         * @brief Flag enabling unreliable ingress dropping when arena saturation exceeds threshold.
         */
        bool enable_ingress_saturation_drop{false};

        /**
         * @brief Arena saturation ratio threshold triggering unreliable ingress dropping.
         */
        double ingress_saturation_drop_threshold{0.9};

        /**
         * @brief Leading wire headroom bytes reserved ahead of strict buffered wire frames.
         */
        std::size_t wire_headroom_bytes{16};

        /**
         * @brief Optional hard cap on concurrently tracked active reassembly contexts (zero uses per-peer orphan eviction only).
         */
        std::size_t maximum_active_reassembly_contexts{0U};

        /**
         * @brief Maximum permitted serialized protobuf frame payload length in bytes.
         */
        std::size_t maximum_frame_payload_bytes{65536U};

        /**
         * @brief Number of preallocated small chunk slots in ReassemblyChunkPool.
         */
        std::size_t reassembly_small_chunk_slot_count{DEFAULT_SMALL_CHUNK_SLOT_COUNT};

        /**
         * @brief Number of preallocated large chunk slots in ReassemblyChunkPool.
         */
        std::size_t reassembly_large_chunk_slot_count{DEFAULT_LARGE_CHUNK_SLOT_COUNT};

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
     * @brief Single-threaded inbound wire protocol engine coordinating stream decoding, protobuf parsing,
     *        drop and deduplication caching, strict-order buffering, and fragment reassembly.
     */
    class InboundProtocolEngine
    {
    private:
        /**
         * @brief Reference to the backing memory arena.
         */
        MemoryArena &m_arena;

        /**
         * @brief Configuration bounds controlling cache capacities and reassembly behavior.
         */
        InboundProtocolConfiguration m_configuration;

        /**
         * @brief Varint-prefixed wire stream defragmenter.
         */
        StreamFrameDecoder m_stream_frame_decoder;

        /**
         * @brief Bounded cache recording dropped sequence numbers for global suppression.
         */
        SequenceCacheTable m_drop_sequence_cache;

        /**
         * @brief Bounded cache suppressing duplicate inbound chunk sequence pairs.
         */
        SequenceCacheTable m_deduplication_sequence_cache;

        /**
         * @brief Fragment reassembly and context pool manager.
         */
        ReassemblyManager m_reassembly_manager;

        /**
         * @brief Dedicated buffer holding continuation chunks awaiting chunk zero admission in strict passing mode.
         */
        StrictSequenceBuffer m_strict_buffer;

    public:
        /**
         * @brief Construct an InboundProtocolEngine with the given arena and protocol configuration.
         * @param arena Reference to memory arena for reassembly and strict buffering slots.
         * @param configuration Inbound protocol configuration parameters.
         */
        explicit InboundProtocolEngine(MemoryArena &arena, InboundProtocolConfiguration const &configuration = InboundProtocolConfiguration{});

        /**
         * @brief Destroy engine and clean up internal reassembly state.
         */
        ~InboundProtocolEngine() = default;

        InboundProtocolEngine(InboundProtocolEngine const &) = delete;
        InboundProtocolEngine &operator=(InboundProtocolEngine const &) = delete;
        InboundProtocolEngine(InboundProtocolEngine &&) = delete;
        InboundProtocolEngine &operator=(InboundProtocolEngine &&) = delete;

        /**
         * @brief Reset decoder, caches, strict buffers, and reassembly contexts to clean initial state.
         */
        void reset() noexcept;

        /**
         * @brief Pop and copy one completed message into caller-supplied contiguous buffer storage.
         * @param destination_buffer Caller destination byte buffer.
         * @param destination_capacity Maximum byte capacity of destination_buffer.
         * @param[out] metadata_output Populated origin, subject length, payload size, and timestamp metadata.
         * @returns True if one completed message was assembled and copied, false otherwise.
         */
        [[nodiscard]] bool pop_completed_message_into(uint8_t *destination_buffer, std::size_t destination_capacity, CompletedMessageMetadata &metadata_output) noexcept;

        /**
         * @brief Feed raw stream bytes through framing, decoding, filtering, and reassembly.
         * @param stream_handle Transport handle for connection or child stream, or TransportHandle::INVALID for stateless datagrams.
         * @param inbound_data Pointer to received raw stream bytes.
         * @param payload_length Byte length of received raw stream bytes.
         * @param maximum_allowed_frame_bytes Maximum permitted frame length in bytes.
         * @param ingress_endpoint Endpoint identifier of the ingress session.
         * @param current_time Current monotonic clock timestamp.
         * @param observer MeshCore observer receiving policy callbacks and optional assembled message leases.
         * @param lease_callback Callback converting exclusive slot results into generational leased buffers.
         * @returns True if stream bytes were processed cleanly, false on framing or protocol violation.
         */
        bool ingest_stream_bytes(TransportHandle stream_handle, uint8_t const *inbound_data, std::size_t payload_length, std::size_t maximum_allowed_frame_bytes, EndpointIdentifier ingress_endpoint, std::chrono::steady_clock::time_point current_time, MeshCoreInboundObserver &observer, SlotBufferLeaseCallback const &lease_callback);

        /**
         * @brief Decode and process a single protobuf frame payload, delivering any assembled message via lease callback.
         * @param stream_handle Transport handle for connection or child stream, or TransportHandle::INVALID for datagrams.
         * @param ingress_endpoint Endpoint identifier of the ingress session.
         * @param raw_frame_bytes Pointer to serialized protobuf frame payload bytes.
         * @param frame_length Byte length of serialized protobuf frame payload.
         * @param raw_wire_bytes Pointer to complete varint-prefixed wire buffer for relay forwarding.
         * @param wire_bytes_length Total length of varint-prefixed wire buffer.
         * @param wire_prefix_length Byte length of leading varint prefix.
         * @param current_time Current monotonic clock timestamp.
         * @param observer MeshCore observer receiving leased zero-copy assembled buffers.
         * @param lease_callback Callback converting exclusive slot results into generational leased buffers.
         * @returns True if frame succeeded or was safely ignored, false on protocol violation.
         */
        bool process_raw_frame(TransportHandle stream_handle, EndpointIdentifier ingress_endpoint, uint8_t const *raw_frame_bytes, std::size_t frame_length, uint8_t const *raw_wire_bytes, std::size_t wire_bytes_length, std::size_t wire_prefix_length, std::chrono::steady_clock::time_point current_time, MeshCoreInboundObserver &observer, SlotBufferLeaseCallback const &lease_callback);

        /**
         * @brief Retrieve a zero-copy view of the topic subject recorded for an active inbound sequence.
         * @param source_identifier Source node binary identifier.
         * @param sequence_number Logical sequence counter.
         * @returns Optional topic subject string view if Chunk zero has arrived.
         */
        [[nodiscard]] std::optional<std::string_view> get_subject(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept;

        /**
         * @brief Record a sequence identifier in the global drop suppression cache.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter to suppress.
         */
        void record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t sequence_number);

        /**
         * @brief Check whether a sequence identifier is currently recorded in the global drop suppression cache.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter to query.
         * @returns True if present in the drop cache, false otherwise.
         */
        [[nodiscard]] bool is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept;

        /**
         * @brief Check the deduplication cache for a chunk key and insert it if absent.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter to check.
         * @param chunk_index Zero-based chunk index within the sequence.
         * @returns True if already present in the deduplication cache, false if newly inserted.
         */
        [[nodiscard]] bool check_and_mark_deduplication(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index = 0);

        /**
         * @brief Evict stale reassembly contexts, strict chunks, and stream decoder buffers for expired streams.
         * @param current_time Current monotonic clock timestamp.
         * @param[out] expired_streams Optional vector receiving stream handles that timed out under reliable mode, or nullptr.
         */
        void evict_expired(std::chrono::steady_clock::time_point current_time, std::vector<TransportHandle> *expired_streams = nullptr);

        /**
         * @brief Check whether any completed reliable contexts are waiting for memory or capacity.
         * @returns True if pending deferred assemblies remain.
         */
        [[nodiscard]] bool has_pending_assemblies() const noexcept;

        /**
         * @brief Purge reassembly contexts and stream decoder buffers associated with a closed stream handle.
         * @param stream_handle Closed stream transport handle.
         */
        void purge_stream(TransportHandle stream_handle) noexcept;

        /**
         * @brief Purge strict pending chunks and stream decoder buffers matching a connection handle predicate.
         * @param matcher Predicate returning true for transport handles to purge.
         */
        void purge_strict_by_ingress_handle(std::function<bool(TransportHandle)> const &matcher);

        /**
         * @brief Query current count of distinct active sequences held in the strict continuation buffer.
         * @returns Active strict pending sequence count.
         */
        [[nodiscard]] std::size_t strict_pending_sequence_count() const noexcept;

        /**
         * @brief Query active stream frame decoder buffer count.
         * @returns Count of streams holding buffered wire fragments.
         */
        [[nodiscard]] std::size_t active_stream_buffers_count() const noexcept;

        /**
         * @brief Access internal reassembly manager for white-box verification.
         * @returns Reference to internal reassembly manager.
         */
        [[nodiscard]] ReassemblyManager &reassembly_manager() noexcept;

        /**
         * @brief Access internal reassembly manager for white-box verification (const overload).
         * @returns Const reference to internal reassembly manager.
         */
        [[nodiscard]] ReassemblyManager const &reassembly_manager() const noexcept;

        /**
         * @brief Access internal global drop sequence cache for white-box verification.
         * @returns Reference to drop sequence cache table.
         */
        [[nodiscard]] SequenceCacheTable &drop_sequence_cache() noexcept;

        /**
         * @brief Access internal deduplication sequence cache for white-box verification.
         * @returns Reference to deduplication sequence cache table.
         */
        [[nodiscard]] SequenceCacheTable &deduplication_sequence_cache() noexcept;

        /**
         * @brief Access internal stream frame decoder for white-box verification.
         * @returns Reference to stream frame decoder.
         */
        [[nodiscard]] StreamFrameDecoder &stream_frame_decoder() noexcept;
    };
} // namespace sss::communication::core
