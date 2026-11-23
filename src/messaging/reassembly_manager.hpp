#pragma once

#include <sss/communication/communication.hpp>

#include "memory/memory_arena.hpp"
#include "memory/slot_descriptor.hpp"
#include "messaging/reassembly_chunk_pool.hpp"
#include "messaging/reassembly_context.hpp"
#include "messaging/reassembly_context_pool.hpp"
#include "messaging/sequence_cache_table.hpp"
#include "messaging/strict_sequence_buffer.hpp"
#include "utility/concurrency.hpp"
#include "utility/inline_node_identifier.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Callback function type for accepting completed reassembled messages.
     *
     * The callback returns true if the message was accepted, or false if rejected due to backpressure.
     */
    using MessageDeliveryConsumer = std::function<bool(Message &&)>;

    /**
     * @brief Callback function type invoked when a deferred reassembly context completes assembly.
     */
    using ReassemblyCompletionHook = std::function<void(Message const &, uint64_t, ReliabilityMode, struct lws *)>;

    /**
     * @brief Maximum allowable chunks per logical message sequence (65536).
     */
    constexpr uint32_t MAXIMUM_CHUNKS_PER_SEQUENCE = 65536;

    /**
     * @brief Key identifying a frame sequence during reassembly by source node identifier and sequence number.
     */
    struct ReassemblyKey
    {
        /**
         * @brief Inline source node identifier.
         */
        InlineNodeIdentifier source_identifier{};

        /**
         * @brief Frame sequence counter.
         */
        uint64_t sequence_number{0};
    };

    /**
     * @brief Less-than comparison operator for ReassemblyKey.
     * @param left Left-hand key.
     * @param right Right-hand key.
     * @returns True if left is strictly less than right.
     */
    bool operator<(ReassemblyKey const &left, ReassemblyKey const &right) noexcept;

    /**
     * @brief Equality comparison operator for ReassemblyKey.
     * @param left Left-hand key.
     * @param right Right-hand key.
     * @returns True if sequence and source identifier match.
     */
    bool operator==(ReassemblyKey const &left, ReassemblyKey const &right) noexcept;

    /**
     * @brief Manager coordinating frame reassembly, bounds validation, and timeout evictions.
     */
    class ReassemblyManager
    {
    private:
        /**
         * @brief Reference to the memory arena allocator.
         */
        MemoryArena &m_arena;

        /**
         * @brief Maximum permitted orphaned continuation chunks per peer.
         */
        uint32_t m_maximum_orphaned_chunks_per_peer;

        /**
         * @brief Timeout in milliseconds before incomplete unreliable frames expire.
         */
        uint32_t m_unreliable_reassembly_timeout_milliseconds;

        /**
         * @brief Timeout in milliseconds before incomplete reliable frames expire.
         */
        uint32_t m_reliable_reassembly_timeout_milliseconds;

        /**
         * @brief Threshold for inline chunk allocation in reassembly contexts.
         */
        uint32_t m_inline_chunk_threshold;

        /**
         * @brief Maximum allowed cumulative message payload size in bytes.
         */
        std::size_t m_maximum_message_size_bytes;

        /**
         * @brief Optional pointer to the drop sequence cache for recording evicted sequences.
         */
        SequenceCacheTable *m_drop_sequence_cache;

        /**
         * @brief Mutex protecting concurrent access to reassembly map and contexts.
         */
        mutable concurrency::Mutex m_mutex;

        /**
         * @brief Preallocated pool managing frame chunk memory buffers.
         */
        ReassemblyChunkPool m_chunk_pool;

        /**
         * @brief Preallocated pool managing ReassemblyContext object lifecycles.
         */
        ReassemblyContextPool m_context_pool;

        /**
         * @brief Map storing active reassembly contexts ordered by source node identifier and sequence number.
         */
        std::map<ReassemblyKey, ReassemblyContext *> m_reassembly_map;

        /**
         * @brief Staged assembled message awaiting consumer acceptance when downstream backpressure occurs.
         */
        std::optional<Message> m_pending_drained_message;

        /**
         * @brief Optional hook invoked when a deferred reassembly context is assembled.
         */
        ReassemblyCompletionHook m_completion_hook;

        /**
         * @brief Dedicated buffer holding continuation chunks awaiting chunk zero admission in strict passing mode.
         */
        StrictSequenceBuffer m_strict_buffer;

        /**
         * @brief Evict the oldest incomplete context for a specified source node.
         * @param source_identifier Binary identifier of the source node.
         */
        void evict_oldest_for_peer(NodeIdentifier const &source_identifier);

        /**
         * @brief Count orphaned continuation chunks without locking mutex.
         * @param source_identifier Binary identifier of the source node.
         * @returns Count of orphaned chunks.
         */
        [[nodiscard]] std::size_t count_orphaned_chunks_locked(NodeIdentifier const &source_identifier) const noexcept;

    public:
        /**
         * @brief Construct a ReassemblyManager with configured limits.
         * @param arena Memory arena reference.
         * @param maximum_orphaned_packets Maximum orphaned packets limit.
         * @param unreliable_timeout_milliseconds Unreliable reassembly timeout in milliseconds.
         * @param reliable_timeout_milliseconds Reliable reassembly timeout in milliseconds.
         * @param inline_chunk_threshold Threshold for inline chunk allocation.
         * @param context_pool_capacity Preallocated context pool capacity.
         * @param maximum_message_size_bytes Maximum allowed cumulative payload size in bytes.
         * @param drop_table Optional drop table pointer to record evicted sequences.
         */
        explicit ReassemblyManager(MemoryArena &arena, uint32_t maximum_orphaned_packets, uint32_t unreliable_timeout_milliseconds, uint32_t reliable_timeout_milliseconds, uint32_t inline_chunk_threshold = MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, uint32_t context_pool_capacity = DEFAULT_REASSEMBLY_CONTEXT_POOL_CAPACITY, std::size_t maximum_message_size_bytes = DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES, SequenceCacheTable *drop_table = nullptr);

        /**
         * @brief Destroy the reassembly manager.
         */
        ~ReassemblyManager();

        /**
         * @brief Deleted copy constructor.
         */
        ReassemblyManager(ReassemblyManager const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        ReassemblyManager &operator=(ReassemblyManager const &) = delete;

        /**
         * @brief Ingest and process an incoming data frame chunk from payload bytes.
         * @param source_identifier Source node binary identifier.
         * @param sequence_number Frame sequence number.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total expected chunks.
         * @param payload_data Pointer to binary payload bytes.
         * @param payload_size Byte length of binary payload.
         * @param subject Subject string (Chunk zero).
         * @param reliability_mode Reliability mode.
         * @param timestamp_milliseconds Timestamp in milliseconds.
         * @param stream_websocket_instance Associated stream instance pointer.
         * @param[out] accepted True if chunk was valid and accepted.
         * @param current_time Monotonic clock timestamp for context creation.
         * @param can_accept_completed True if completed message can be assembled and accepted.
         * @returns Optional completed Message if all chunks arrived, or nullopt.
         */
        std::optional<Message> process_chunk(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, uint8_t const *payload_data, std::size_t payload_size, std::optional<std::string> const &subject, ReliabilityMode reliability_mode, int64_t timestamp_milliseconds, struct lws *stream_websocket_instance, bool &accepted, std::chrono::steady_clock::time_point current_time = std::chrono::steady_clock::now(), bool can_accept_completed = true);

        /**
         * @brief Check and evict expired incomplete reassembly contexts using monotonic clock.
         * @param[out] expired_streams List of stream pointers that timed out under reliable mode.
         * @param current_time Current monotonic clock timestamp.
         */
        void evict_expired(std::vector<struct lws *> &expired_streams, std::chrono::steady_clock::time_point current_time = std::chrono::steady_clock::now());

        /**
         * @brief Retry assembling completed reliable contexts and deliver them to a consumer callback.
         * @param consumer Callback invoked for each assembled message. Returns false when backpressure occurs.
         * @param maximum_assemblies Maximum count of completed messages to assemble and drain.
         */
        void drain_completed_assemblies(MessageDeliveryConsumer const &consumer, std::size_t const maximum_assemblies = std::numeric_limits<std::size_t>::max());

        /**
         * @brief Check whether any completed reliable contexts are waiting for memory arena slots to assemble.
         * @returns True if at least one context is waiting for assembly.
         */
        [[nodiscard]] bool has_pending_assemblies() const noexcept;

        /**
         * @brief Purge all reassembly contexts associated with a destroyed stream.
         * @param stream_websocket_instance Destroyed stream pointer.
         */
        void purge_stream(struct lws *stream_websocket_instance) noexcept;

        /**
         * @brief Get count of active incomplete reassembly contexts.
         * @returns Active context count.
         */
        [[nodiscard]] std::size_t active_context_count() const noexcept;

        /**
         * @brief Count total un-associated continuation chunks for a source peer.
         * @param source_identifier Source peer binary identifier.
         * @returns Un-associated continuation chunks count.
         */
        [[nodiscard]] std::size_t count_orphaned_chunks(NodeIdentifier const &source_identifier) const noexcept;

        /**
         * @brief Check whether a specific sequence context currently exists.
         * @param source_identifier Source peer binary identifier.
         * @param sequence_number Sequence number.
         * @returns True if context is registered.
         */
        [[nodiscard]] bool has_context(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept;

        /**
         * @brief Retrieve the subject for a sequence if Chunk zero has been recorded.
         * @param source_identifier Source peer binary identifier.
         * @param sequence_number Sequence number.
         * @returns Optional subject string if Chunk zero was received.
         */
        [[nodiscard]] std::optional<std::string> get_subject(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept;

        /**
         * @brief Evict a specific sequence context and release any held slots.
         * @param source_identifier Source peer binary identifier.
         * @param sequence_number Sequence number to evict.
         */
        void evict_sequence(NodeIdentifier const &source_identifier, uint64_t sequence_number) noexcept;

        /**
         * @brief Clear all reassembly contexts and release held memory slots.
         */
        void clear() noexcept;

        /**
         * @brief Buffer an incoming continuation chunk awaiting chunk zero topic admission.
         * @param source_identifier Source node identifier of the chunk.
         * @param sequence_number Sequence counter of the chunk.
         * @param chunk Chunk data and wire slot to buffer.
         * @returns Result code indicating buffering status.
         */
        [[nodiscard]] StrictBufferResult buffer_strict_chunk(NodeIdentifier const &source_identifier, uint64_t const sequence_number, StrictPendingChunk chunk);

        /**
         * @brief Purge all buffered strict pending chunks for a sequence.
         * @param source_identifier Source node identifier of the sequence.
         * @param sequence_number Sequence counter to remove.
         */
        void purge_strict_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept;

        /**
         * @brief Extract and remove all buffered strict pending chunks for a sequence.
         * @param source_identifier Source node identifier of the sequence.
         * @param sequence_number Sequence counter to extract.
         * @returns Vector of buffered chunks, or empty vector if not present.
         */
        [[nodiscard]] std::vector<StrictPendingChunk> take_strict_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number);

        /**
         * @brief Purge buffered strict pending chunks matching an ingress WebSocket predicate.
         * @param matcher Predicate returning true for WebSocket instances to purge.
         */
        void purge_strict_by_ingress_websocket(std::function<bool(struct lws *)> const &matcher) noexcept;

        /**
         * @brief Validate that an incoming chunk satisfies sequence consistency and size bounds before relaying.
         * @param source_identifier Source node binary identifier.
         * @param sequence_number Frame sequence number.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total expected chunks.
         * @param payload_size Byte length of binary payload.
         * @param reliability_mode Reliability mode.
         * @returns True if chunk metadata and size are consistent with any existing sequence state.
         */
        [[nodiscard]] bool validate_chunk_consistency(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, std::size_t const payload_size, ReliabilityMode const reliability_mode) noexcept;

        /**
         * @brief Get the count of distinct active sequences currently buffered in strict pending storage.
         * @returns Count of active strict pending sequences.
         */
        [[nodiscard]] std::size_t strict_pending_sequence_count() const noexcept;

        /**
         * @brief Set or update the completion hook for deferred assemblies.
         * @param completion_hook Callback function invoked when a deferred assembly completes.
         */
        void set_completion_hook(ReassemblyCompletionHook completion_hook) noexcept;
    };
} // namespace sss::communication
