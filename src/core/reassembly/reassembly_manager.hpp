#pragma once

#include <sss/communication/communication.hpp>

#include "arena/memory_arena.hpp"
#include "arena/object_pool.hpp"
#include "arena/slot_descriptor.hpp"
#include "framing/wire_codec.hpp"
#include "public/core_types.hpp"
#include "reassembly/reassembly_chunk_pool.hpp"
#include "reassembly/reassembly_context.hpp"
#include "reassembly/sequence_cache_table.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Completed reassembled message holding an exclusive slot descriptor prior to lease or shared wrapping.
     */
    struct AssembledSlotMessage
    {
        /**
         * @brief Fixed inline storage holding the topic subject extracted from Chunk zero.
         */
        std::array<char, MAXIMUM_SUBJECT_LENGTH> subject_storage{};

        /**
         * @brief Valid byte length of the stored topic subject inside subject_storage.
         */
        std::size_t subject_length{0U};

        /**
         * @brief Return a zero-copy string view referencing the stored topic subject.
         * @returns String view over subject_storage.
         */
        [[nodiscard]] std::string_view subject_view() const noexcept
        {
            return std::string_view(this->subject_storage.data(), this->subject_length);
        }

        /**
         * @brief Originating peer binary node identifier.
         */
        NodeIdentifier source_node_identifier{};

        /**
         * @brief Origin creation timestamp in milliseconds.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief Exclusive slot descriptor owning the assembled payload bytes.
         */
        SlotDescriptor payload_slot{};

        /**
         * @brief Assembled payload size in bytes.
         */
        std::size_t payload_size{0};
    };

    /**
     * @brief Default preallocated context capacity.
     */
    constexpr std::size_t DEFAULT_REASSEMBLY_CONTEXT_POOL_CAPACITY = 256;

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
         * @brief Source node binary identifier.
         */
        NodeIdentifier source_identifier{};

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
         * @brief Reference to the backing memory arena.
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
         * @brief Preallocated pool managing frame chunk memory buffers.
         */
        ReassemblyChunkPool m_chunk_pool;

        /**
         * @brief Preallocated object pool managing ReassemblyContext lifecycles.
         */
        ObjectPool<ReassemblyContext> m_context_pool;

        /**
         * @brief Active sequence entry pairing a sequence key with its pooled reassembly context.
         */
        struct ActiveReassemblyEntry
        {
            /**
             * @brief Composite key identifying source node and sequence counter.
             */
            ReassemblyKey key{};

            /**
             * @brief Pointer to the pooled ReassemblyContext instance.
             */
            ReassemblyContext *context{nullptr};
        };

        /**
         * @brief Optional hard cap on concurrently tracked active reassembly contexts (zero uses per-peer orphan eviction only).
         */
        std::size_t m_maximum_active_contexts;

        /**
         * @brief Flat pre-reserved array storing incomplete reassembly contexts indexed linearly without node allocations.
         */
        std::vector<ActiveReassemblyEntry> m_active_contexts;

        /**
         * @brief Completed reassembly context awaiting zero-copy slot assembly or copy extraction in FIFO order.
         */
        struct CompletedContextEntry
        {
            /**
             * @brief Pointer to the completed pooled ReassemblyContext instance.
             */
            ReassemblyContext *context{nullptr};

            /**
             * @brief Originating peer binary node identifier.
             */
            NodeIdentifier source_identifier{};

            /**
             * @brief Logical sequence counter of the completed message.
             */
            uint64_t sequence_number{0ULL};
        };

        /**
         * @brief Preallocated circular FIFO ring storing completed contexts awaiting draining or copying.
         */
        std::vector<CompletedContextEntry> m_completed_contexts;

        /**
         * @brief Read index into m_completed_contexts.
         */
        std::size_t m_completed_head;

        /**
         * @brief Write index into m_completed_contexts.
         */
        std::size_t m_completed_tail;

        /**
         * @brief Number of completed contexts currently queued in m_completed_contexts.
         */
        std::size_t m_completed_count;

        /**
         * @brief Find the active entry index matching a sequence key while mutex is locked.
         * @param target_key Sequence key to search for.
         * @returns Matching entry index, or m_active_contexts.size() if not found.
         */
        [[nodiscard]] std::size_t find_context_index_locked(ReassemblyKey const &target_key) const noexcept;

        /**
         * @brief Remove the entry at entry_index by swapping with the tail entry while mutex is locked.
         * @param entry_index Index of entry to remove.
         */
        void erase_context_at_locked(std::size_t const entry_index) noexcept;

        /**
         * @brief Evict the oldest incomplete context for a specified source node.
         * @param source_identifier Binary identifier of the source node.
         */
        void evict_oldest_for_peer(NodeIdentifier const &source_identifier);

        /**
         * @brief Evict the oldest active reassembly context regardless of source peer.
         */
        void evict_oldest_active_context() noexcept;

        /**
         * @brief Count orphaned continuation chunks without locking mutex.
         * @param source_identifier Binary identifier of the source node.
         * @returns Count of orphaned chunks.
         */
        [[nodiscard]] std::size_t count_orphaned_chunks_locked(NodeIdentifier const &source_identifier) const noexcept;

        /**
         * @brief Validate, allocate or locate, and insert one chunk into the active reassembly table.
         * @param source_identifier Source node binary identifier.
         * @param sequence_number Frame sequence number.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total expected chunks.
         * @param payload_data Pointer to binary payload bytes.
         * @param payload_size Byte length of binary payload.
         * @param subject Subject string view (Chunk zero).
         * @param reliability_mode Reliability mode.
         * @param timestamp_milliseconds Timestamp in milliseconds.
         * @param stream_handle Associated stream transport handle.
         * @param[out] accepted True if chunk was valid and accepted.
         * @param current_time Monotonic clock timestamp for context creation.
         * @returns Index into m_active_contexts on acceptance, or m_active_contexts.size() on rejection.
         */
        [[nodiscard]] std::size_t ingest_chunk_into_active_table(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, uint8_t const *payload_data, std::size_t payload_size, std::optional<std::string_view> subject, ReliabilityMode reliability_mode, int64_t timestamp_milliseconds, TransportHandle stream_handle, bool &accepted, std::chrono::steady_clock::time_point current_time) noexcept;

        /**
         * @brief Push a completed ReassemblyContext onto the preallocated FIFO completed ring.
         * @param context Completed ReassemblyContext pointer detached from m_active_contexts.
         * @param source_identifier Originating peer binary identifier.
         * @param sequence_number Logical sequence counter.
         * @returns True if queued, false if the ring is full or context is null.
         */
        [[nodiscard]] bool push_completed_context(ReassemblyContext *context, NodeIdentifier const &source_identifier, uint64_t sequence_number) noexcept;

        /**
         * @brief Release every queued completed context back to the context pool.
         */
        void release_completed_contexts() noexcept;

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
         * @param small_chunk_slot_count Number of preallocated small chunk pool slots.
         * @param large_chunk_slot_count Number of preallocated large chunk pool slots.
         * @param preallocated_chunk_capacity Explicit overflow chunk capacity reserved per pooled context (zero derives from payload limit when dynamic growth is disabled).
         * @param wire_headroom_bytes Leading wire headroom bytes used when deriving worst-case reliable chunk counts.
         * @param maximum_active_contexts Optional cap on concurrent active contexts (zero uses per-peer orphan eviction).
         */
        explicit ReassemblyManager(MemoryArena &arena, uint32_t maximum_orphaned_packets, uint32_t unreliable_timeout_milliseconds, uint32_t reliable_timeout_milliseconds, uint32_t inline_chunk_threshold = MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, uint32_t context_pool_capacity = DEFAULT_REASSEMBLY_CONTEXT_POOL_CAPACITY, std::size_t maximum_message_size_bytes = DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES, SequenceCacheTable *drop_table = nullptr, std::size_t small_chunk_slot_count = DEFAULT_SMALL_CHUNK_SLOT_COUNT, std::size_t large_chunk_slot_count = DEFAULT_LARGE_CHUNK_SLOT_COUNT, uint32_t preallocated_chunk_capacity = 0U, std::size_t wire_headroom_bytes = wire_codec::DEFAULT_WIRE_HEADROOM_BYTES, std::size_t maximum_active_contexts = 0U);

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
         * @brief Ingest and process an incoming data frame chunk into an exclusive slot-backed message.
         * @param source_identifier Source node binary identifier.
         * @param sequence_number Frame sequence number.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total expected chunks.
         * @param payload_data Pointer to binary payload bytes.
         * @param payload_size Byte length of binary payload.
         * @param subject Subject string view (Chunk zero).
         * @param reliability_mode Reliability mode.
         * @param timestamp_milliseconds Timestamp in milliseconds.
         * @param stream_handle Associated stream transport handle.
         * @param[out] accepted True if chunk was valid and accepted.
         * @param current_time Monotonic clock timestamp for context creation.
         * @param can_accept_completed True if completed message can be assembled and accepted.
         * @returns Optional completed AssembledSlotMessage if all chunks arrived, or nullopt.
         */
        std::optional<AssembledSlotMessage> process_chunk_into_slot(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, uint8_t const *payload_data, std::size_t payload_size, std::optional<std::string_view> subject, ReliabilityMode reliability_mode, int64_t timestamp_milliseconds, TransportHandle stream_handle, bool &accepted, std::chrono::steady_clock::time_point current_time = std::chrono::steady_clock::now(), bool can_accept_completed = true);

        /**
         * @brief Ingest and process an incoming data frame chunk from payload bytes.
         * @param source_identifier Source node binary identifier.
         * @param sequence_number Frame sequence number.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total expected chunks.
         * @param payload_data Pointer to binary payload bytes.
         * @param payload_size Byte length of binary payload.
         * @param subject Subject string view (Chunk zero).
         * @param reliability_mode Reliability mode.
         * @param timestamp_milliseconds Timestamp in milliseconds.
         * @param stream_handle Associated stream transport handle.
         * @param[out] accepted True if chunk was valid and accepted.
         * @param current_time Monotonic clock timestamp for context creation.
         * @param can_accept_completed True if completed message can be assembled and accepted.
         * @returns Optional completed Message if all chunks arrived, or nullopt.
         */
        std::optional<Message> process_chunk(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, uint8_t const *payload_data, std::size_t payload_size, std::optional<std::string_view> subject, ReliabilityMode reliability_mode, int64_t timestamp_milliseconds, TransportHandle stream_handle, bool &accepted, std::chrono::steady_clock::time_point current_time = std::chrono::steady_clock::now(), bool can_accept_completed = true);

        /**
         * @brief Check and evict expired incomplete reassembly contexts using monotonic clock.
         * @param current_time Current monotonic clock timestamp.
         * @param[out] expired_streams Optional vector receiving stream handles that timed out under reliable mode, or nullptr.
         */
        void evict_expired(std::chrono::steady_clock::time_point current_time = std::chrono::steady_clock::now(), std::vector<TransportHandle> *expired_streams = nullptr) noexcept;

        /**
         * @brief Pop and assemble the next queued completed context into an exclusive arena slot in FIFO order.
         * @param[out] slot_message_output Populated exclusive slot-backed assembled message on success.
         * @param[out] sequence_number_output Logical sequence number of the completed message.
         * @param[out] reliability_mode_output Delivery reliability mode of the completed message.
         * @param[out] stream_handle_output Ingress stream transport handle of the completed message.
         * @returns True if a completed message was popped and assembled, false if empty or a reliable context awaits arena space.
         */
        [[nodiscard]] bool pop_completed_slot_message(AssembledSlotMessage &slot_message_output, uint64_t &sequence_number_output, ReliabilityMode &reliability_mode_output, TransportHandle &stream_handle_output) noexcept;

        /**
         * @brief Pop and copy the next queued completed context into a caller-provided destination buffer in FIFO order.
         * @param destination_buffer Caller destination byte buffer receiving concatenated topic subject and payload.
         * @param destination_capacity Maximum byte capacity of destination_buffer.
         * @param[out] metadata_output Populated origin, subject length, payload size, timestamp, sequence, mode, and stream metadata.
         * @returns True if a completed message was copied into destination_buffer, false otherwise.
         */
        [[nodiscard]] bool pop_completed_message_into(uint8_t *destination_buffer, std::size_t destination_capacity, CompletedMessageMetadata &metadata_output) noexcept;

        /**
         * @brief Acquire and initialize a pooled ReassemblyContext bound to this manager's chunk pool.
         * @param sequence_number Logical sequence counter.
         * @param total_chunks Total expected chunk count.
         * @param reliability_mode Reliability mode.
         * @param stream_handle Associated stream transport handle.
         * @param inline_chunk_threshold Configured threshold for inline storage.
         * @param maximum_message_size_bytes Maximum allowed cumulative payload size in bytes.
         * @param creation_time Monotonic clock creation timestamp.
         * @returns Pointer to an initialized ReassemblyContext, or nullptr if pool and overflow budget are exhausted.
         */
        [[nodiscard]] ReassemblyContext *acquire_context(uint64_t const sequence_number, uint32_t const total_chunks, ReliabilityMode const reliability_mode, TransportHandle const stream_handle, uint32_t const inline_chunk_threshold, std::size_t const maximum_message_size_bytes, std::chrono::steady_clock::time_point const creation_time);

        /**
         * @brief Release all held chunk slots and return a ReassemblyContext back to the pool.
         * @param context Pointer to context being returned, or nullptr.
         */
        void release_context(ReassemblyContext *context) noexcept;

        /**
         * @brief Access internal preallocated chunk buffer pool.
         * @returns Reference to chunk pool.
         */
        [[nodiscard]] ReassemblyChunkPool &chunk_pool() noexcept;

        /**
         * @brief Access internal preallocated reassembly context object pool.
         * @returns Reference to ReassemblyContext object pool.
         */
        [[nodiscard]] ObjectPool<ReassemblyContext> &context_pool() noexcept;

        /**
         * @brief Check whether any completed reliable contexts are waiting for memory arena slots to assemble.
         * @returns True if at least one context is waiting for assembly.
         */
        [[nodiscard]] bool has_pending_assemblies() const noexcept;

        /**
         * @brief Purge all incomplete reassembly contexts associated with a closed stream handle.
         * @param stream_handle Closed stream transport handle (or TransportHandle::INVALID for datagrams).
         */
        void purge_stream(TransportHandle stream_handle) noexcept;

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
         * @brief Retrieve a zero-copy view of the subject for a sequence if Chunk zero has been recorded.
         * @param source_identifier Source peer binary identifier.
         * @param sequence_number Sequence number.
         * @returns Optional subject string view if Chunk zero was received.
         */
        [[nodiscard]] std::optional<std::string_view> get_subject(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept;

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
    };
} // namespace sss::communication::core
