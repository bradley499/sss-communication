#pragma once

#include "memory/slot_descriptor.hpp"
#include "messaging/sequence_cache_table.hpp"
#include "transport/endpoint_identifier.hpp"
#include "utility/concurrency.hpp"
#include "utility/inline_node_identifier.hpp"
#include <sss/communication/communication.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <unordered_map>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Maximum allowable chunks per logical message sequence (65536).
     */
    constexpr uint32_t MAXIMUM_STRICT_CHUNKS_PER_SEQUENCE = 65536;

    /**
     * @brief Result code from strict buffer insertion.
     */
    enum class StrictBufferResult
    {
        /**
         * @brief The chunk was buffered successfully.
         */
        BUFFERED,

        /**
         * @brief The reliable chunk was buffered in fallback storage while the arena was saturated.
         */
        BUFFERED_WITH_BACKPRESSURE,

        /**
         * @brief Sequence capacity or per-sequence chunk threshold was exceeded.
         */
        CAPACITY_EXCEEDED,

        /**
         * @brief Chunk declares inconsistent total chunks count compared to existing buffered chunks.
         */
        INCONSISTENT_SEQUENCE
    };

    /**
     * @brief Structure holding buffered continuation chunks in strict passing mode.
     */
    struct StrictPendingChunk
    {
        /**
         * @brief Zero-based index of this chunk.
         */
        uint32_t chunk_index{0};

        /**
         * @brief Total number of chunks in the parent message.
         */
        uint32_t total_chunks{0};

        /**
         * @brief Number of bytes consumed by the variable-length integer prefix.
         */
        std::size_t bytes_consumed{0};

        /**
         * @brief Serialized Protobuf frame length in bytes.
         */
        std::size_t frame_length{0};

        /**
         * @brief Wire transmission reliability mode.
         */
        ReliabilityMode chunk_mode{ReliabilityMode::UNRELIABLE};

        /**
         * @brief Local monotonic arrival timestamp point.
         */
        std::chrono::steady_clock::time_point arrival_time{};

        /**
         * @brief Ingress WebSocket connection or stream instance pointer.
         */
        struct lws *ingress_websocket_instance{nullptr};

        /**
         * @brief Strongly-typed endpoint identifier representing the ingress session.
         */
        EndpointIdentifier ingress_endpoint{EndpointIdentifier::INVALID};

        /**
         * @brief Arena memory slot holding the length-prefixed wire chunk.
         */
        SlotDescriptor wire_slot{};

        /**
         * @brief Fallback byte storage for reliable chunks when arena slots are exhausted.
         */
        std::vector<uint8_t> fallback_wire_storage{};

        /**
         * @brief Wire data buffer length in bytes.
         */
        std::size_t raw_wire_length{0};
    };

    /**
     * @brief Buffer holding continuation chunks awaiting chunk zero topic admission in strict mode.
     */
    class StrictSequenceBuffer
    {
    private:
        /**
         * @brief Internal compound key for tracking sequences by source node and sequence counter.
         */
        struct SequenceKey
        {
            /**
             * @brief Originating node identifier.
             */
            InlineNodeIdentifier source_identifier{};

            /**
             * @brief Logical sequence counter.
             */
            uint64_t sequence_number{0};
        };

        /**
         * @brief Equality functor for SequenceKey.
         */
        class SequenceKeyEqual
        {
        public:
            /**
             * @brief Compare two SequenceKey instances for equality.
             * @param left First sequence key.
             * @param right Second sequence key.
             * @returns True if both keys have identical source identifiers and sequence numbers.
             */
            [[nodiscard]] bool operator()(SequenceKey const &left, SequenceKey const &right) const noexcept
            {
                return ((left.source_identifier == right.source_identifier) && (left.sequence_number == right.sequence_number));
            }
        };

        /**
         * @brief Hash functor for SequenceKey.
         */
        class SequenceKeyHash
        {
        public:
            /**
             * @brief Compute hash code for a SequenceKey instance.
             * @param key Sequence key to hash.
             * @returns Computed hash value.
             */
            [[nodiscard]] std::size_t operator()(SequenceKey const &key) const noexcept
            {
                std::size_t hash_value{17};
                for (uint8_t const byte_value : key.source_identifier.storage())
                    hash_value = ((hash_value * 31) + byte_value);
                hash_value = ((hash_value * 31) + std::hash<uint64_t>{}(key.sequence_number));
                return hash_value;
            }
        };

        /**
         * @brief Mutex protecting concurrent access to buffered sequences.
         */
        mutable concurrency::Mutex m_mutex;

        /**
         * @brief Map storing strict pending sequences awaiting chunk zero admission.
         */
        std::unordered_map<SequenceKey, std::vector<StrictPendingChunk>, SequenceKeyHash, SequenceKeyEqual> m_sequences;

        /**
         * @brief Maximum capacity limit of concurrent strict pending sequences.
         */
        std::size_t m_capacity_limit;

        /**
         * @brief Optional reference to sequence cache table for drop recording.
         */
        SequenceCacheTable *m_drop_sequence_cache;

    public:
        /**
         * @brief Construct a strict sequence buffer with configured capacity limit.
         * @param capacity_limit Maximum concurrent pending sequences.
         */
        explicit StrictSequenceBuffer(std::size_t const capacity_limit = 1024);

        /**
         * @brief Destructor.
         */
        ~StrictSequenceBuffer() = default;

        StrictSequenceBuffer(StrictSequenceBuffer const &) = delete;
        StrictSequenceBuffer &operator=(StrictSequenceBuffer const &) = delete;
        StrictSequenceBuffer(StrictSequenceBuffer &&) = delete;
        StrictSequenceBuffer &operator=(StrictSequenceBuffer &&) = delete;

        /**
         * @brief Set drop sequence cache table for recording evicted sequences.
         * @param cache Pointer to sequence cache table.
         */
        void set_drop_sequence_cache(SequenceCacheTable *cache) noexcept;

        /**
         * @brief Buffer an incoming continuation chunk awaiting chunk zero topic admission.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Sequence counter.
         * @param chunk Chunk data and wire slot to buffer.
         * @returns Result code indicating buffering status.
         */
        [[nodiscard]] StrictBufferResult buffer_chunk(NodeIdentifier const &source_identifier, uint64_t const sequence_number, StrictPendingChunk chunk);

        /**
         * @brief Purge all buffered continuation chunks for a sequence.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Sequence counter to remove.
         */
        void purge_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept;

        /**
         * @brief Extract and remove all buffered continuation chunks for a sequence.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Sequence counter to extract.
         * @returns Vector of buffered chunks, or empty if not found.
         */
        [[nodiscard]] std::vector<StrictPendingChunk> take_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number);

        /**
         * @brief Purge buffered chunks matching an ingress WebSocket predicate.
         * @param matcher Predicate returning true for WebSocket instances to purge.
         */
        void purge_by_ingress_websocket(std::function<bool(struct lws *)> const &matcher) noexcept;

        /**
         * @brief Purge all buffered chunks originating from a source node identifier.
         * @param source_identifier Originating node identifier.
         */
        void purge_by_source_identifier(NodeIdentifier const &source_identifier) noexcept;

        /**
         * @brief Evict expired strict pending sequences exceeding timeouts.
         * @param current_time Monotonic reference timestamp.
         * @param reliable_timeout_milliseconds Timeout for reliable mode in milliseconds.
         * @param unreliable_timeout_milliseconds Timeout for unreliable mode in milliseconds.
         * @param on_expired_sequence Optional callback invoked for each evicted sequence.
         */
        void evict_expired(std::chrono::steady_clock::time_point const current_time, uint32_t const reliable_timeout_milliseconds, uint32_t const unreliable_timeout_milliseconds, std::function<void(NodeIdentifier const &, uint64_t)> const &on_expired_sequence = nullptr) noexcept;

        /**
         * @brief Get count of distinct active sequences currently buffered.
         * @returns Count of active buffered sequences.
         */
        [[nodiscard]] std::size_t sequence_count() const noexcept;

        /**
         * @brief Clear all buffered sequences and release resources.
         */
        void clear() noexcept;
    };
} // namespace sss::communication
