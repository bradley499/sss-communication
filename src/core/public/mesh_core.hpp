#pragma once

#include "arena/memory_arena.hpp"
#include "public/core_types.hpp"
#include "reassembly/inbound_protocol_engine.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication::core
{
    class MeshCoreTestAccess;

    /**
     * @brief Single-interface, Sans-I/O protocol core owning its private memory arena, identity state,
     *        framing codecs, sequence caches, and reassembly pipelines without threads or network handles.
     */
    class MeshCore
    {
        friend class MeshCoreTestAccess;

    public:
        /**
         * @brief Construct a MeshCore instance preallocating its private arena and protocol state.
         * @param configuration Sizing, timeout, and framing configuration parameters.
         */
        explicit MeshCore(MeshCoreConfiguration const &configuration = MeshCoreConfiguration{});

        /**
         * @brief Destroy MeshCore cleanly, returning internal reassembly slots before releasing backing storage.
         */
        ~MeshCore();

        /**
         * @brief Deleted copy constructor.
         */
        MeshCore(MeshCore const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        MeshCore &operator=(MeshCore const &) = delete;

        /**
         * @brief Deleted move constructor.
         */
        MeshCore(MeshCore &&) = delete;

        /**
         * @brief Deleted move assignment operator.
         */
        MeshCore &operator=(MeshCore &&) = delete;

        /**
         * @brief Reset active protocol state, caches, streams, and leased buffers cleanly without heap reallocations.
         */
        void reset() noexcept;

        /**
         * @brief Store the permanent binary identifier of the local peer node inside MeshCore.
         * @param node_identifier Binary 16-byte local node identifier.
         */
        void set_local_node_identifier(NodeIdentifier const &node_identifier) noexcept;

        /**
         * @brief Retrieve the configured local peer node identifier.
         * @returns Const reference to the stored local node identifier.
         */
        [[nodiscard]] NodeIdentifier const &local_node_identifier() const noexcept;

        /**
         * @brief Acquire an unformatted arena slot or heap-overflow buffer tracked by a generational lease token.
         * @param required_bytes Minimum required usable capacity in bytes.
         * @returns Populated LeasedBuffer, or empty buffer on exhaustion or failure.
         */
        [[nodiscard]] LeasedBuffer acquire_buffer(std::size_t const required_bytes);

        /**
         * @brief Release a leased buffer back to MeshCore's private arena using its lease token.
         * @param buffer_token Generational buffer token previously emitted in LeasedBuffer.
         * @returns True if the token matched an active lease and was released, false if invalid or already released.
         */
        bool release_buffer(uint64_t const buffer_token) noexcept;

        /**
         * @brief Query current saturation ratio of MeshCore's private memory arena.
         * @returns Saturation ratio in the range zero to one (or above one under heap overflow).
         */
        [[nodiscard]] double arena_saturation_ratio() const noexcept;

        /**
         * @brief Allocate the next monotonically increasing non-zero logical sequence number.
         * @returns Assigned positive sequence number.
         */
        [[nodiscard]] uint64_t allocate_sequence_number() noexcept;

        /**
         * @brief Validate message bounds and compute wire chunking capacities without allocating sequence numbers.
         * @param subject Topic subject string view.
         * @param total_payload_size Total binary payload length in bytes.
         * @param reliability_mode Target reliability mode.
         * @returns Populated OutboundChunkPlan, or std::nullopt if parameters exceed bounds.
         */
        [[nodiscard]] std::optional<OutboundChunkPlan> calculate_outbound_plan(std::string_view const subject, std::size_t const total_payload_size, ReliabilityMode const reliability_mode) const noexcept;

        /**
         * @brief Measure or serialize a varint-prefixed handshake frame into a caller-provided destination buffer without heap allocations.
         * @param destination_buffer Destination wire output byte buffer, or nullptr to measure required wire bytes.
         * @param destination_capacity Byte capacity of destination_buffer (ignored when destination_buffer is nullptr).
         * @param listen_port Optional listening port to advertise in the handshake frame.
         * @param[out] prefix_length_output Optional output receiving leading varint byte length on success.
         * @returns Total serialized wire byte count (varint prefix plus frame), or zero on invalid state or insufficient capacity.
         */
        [[nodiscard]] std::size_t encode_handshake_into(uint8_t *destination_buffer, std::size_t const destination_capacity, std::optional<uint16_t> const listen_port = std::nullopt, std::size_t *prefix_length_output = nullptr) const noexcept;

        /**
         * @brief Measure or serialize one varint-prefixed outbound data chunk into a caller-provided buffer.
         * @param subject Topic subject string view (serialized only on Chunk zero).
         * @param sequence_number Logical sequence number assigned to this message.
         * @param chunk_index Zero-based index of this chunk within total_chunks.
         * @param total_chunks Total chunk count in the logical message sequence.
         * @param reliability_mode Target reliability mode.
         * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
         * @param chunk_payload_pointer Pointer to this chunk's payload slice bytes.
         * @param chunk_payload_length Byte length of this chunk's payload slice.
         * @param destination_buffer Destination wire output byte buffer, or nullptr to measure required wire bytes.
         * @param destination_capacity Byte capacity of destination_buffer (ignored when destination_buffer is nullptr).
         * @param source_identifier_override Optional source node identifier overriding stored local_node_identifier.
         * @param[out] prefix_length_output Optional output receiving leading varint byte length on success.
         * @returns Total serialized wire byte count (varint prefix plus frame), or zero on error.
         */
        [[nodiscard]] std::size_t encode_data_chunk_into(std::string_view const subject, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, uint8_t const *chunk_payload_pointer, std::size_t const chunk_payload_length, uint8_t *destination_buffer, std::size_t const destination_capacity, std::optional<NodeIdentifier> const &source_identifier_override = std::nullopt, std::size_t *prefix_length_output = nullptr) const noexcept;

        /**
         * @brief Feed raw stream bytes through framing, decoding, filtering, relaying, and reassembly.
         * @param stream_handle Stream or connection transport handle, or TransportHandle::INVALID for stateless datagrams.
         * @param inbound_data Pointer to received raw stream bytes.
         * @param payload_length Byte length of received raw stream bytes.
         * @param ingress_endpoint Endpoint identifier of the ingress session.
         * @param current_time Current monotonic clock timestamp.
         * @param observer Host observer handling handshake, filters, relay routing, delivery policy, and optional assembled delivery.
         * @returns True if processed cleanly, false on framing or protocol violation.
         */
        bool ingest_stream_bytes(TransportHandle const stream_handle, uint8_t const *inbound_data, std::size_t const payload_length, EndpointIdentifier const ingress_endpoint, std::chrono::steady_clock::time_point const current_time, MeshCoreInboundObserver &observer);

        /**
         * @brief Pop and assemble the next queued completed context as a zero-copy arena lease in FIFO order.
         * @param[out] message_output Populated zero-copy assembled buffer referencing subject_output.
         * @param[out] subject_output Owned string populated with the completed topic subject.
         * @returns True if a completed message was popped and leased, false if empty or awaiting arena capacity.
         */
        [[nodiscard]] bool pop_completed_message(AssembledMessageBuffer &message_output, std::string &subject_output);

        /**
         * @brief Pop and copy the next queued completed message into a caller-provided destination buffer in FIFO order.
         * @param destination_buffer Caller buffer receiving concatenated topic subject and binary payload.
         * @param destination_capacity Byte capacity of destination_buffer.
         * @param[out] metadata_output Metadata describing origin, subject length, payload size, timestamp, sequence, mode, and stream.
         * @returns True if a message was assembled into destination_buffer, false if queue is empty or copy failed.
         */
        [[nodiscard]] bool pop_completed_message(uint8_t *destination_buffer, std::size_t const destination_capacity, CompletedMessageMetadata &metadata_output) noexcept;

        /**
         * @brief Check whether any completed reassembly contexts await draining or copying.
         * @returns True if at least one completed assembly is queued.
         */
        [[nodiscard]] bool has_pending_assemblies() const noexcept;

        /**
         * @brief Evict stale reassembly contexts, strict pending chunks, and expired stream decoder buffers.
         * @param current_time Current monotonic clock timestamp.
         * @param expired_streams Optional list receiving stream handles that timed out under reliable mode, or nullptr to skip collecting handles.
         */
        void evict_expired(std::chrono::steady_clock::time_point const current_time, std::vector<TransportHandle> *expired_streams = nullptr);

        /**
         * @brief Purge incomplete reassembly contexts and stream decoder buffers associated with a closed stream handle.
         * @param stream_handle Closed stream transport handle (or TransportHandle::INVALID for datagram contexts).
         */
        void purge_stream(TransportHandle const stream_handle) noexcept;

        /**
         * @brief Purge strict pending chunks and stream decoder buffers matching a transport handle predicate.
         * @param matcher Predicate returning true for transport handles to purge.
         */
        void purge_strict_by_ingress_handle(std::function<bool(TransportHandle)> const &matcher);

        /**
         * @brief Retrieve a zero-copy view of the topic subject recorded for an active inbound sequence if Chunk zero has arrived.
         * @param source_identifier Source peer binary identifier.
         * @param sequence_number Logical sequence counter.
         * @returns Optional topic subject string view if known.
         */
        [[nodiscard]] std::optional<std::string_view> get_active_sequence_subject(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept;

        /**
         * @brief Record a sequence identifier in the global drop suppression cache.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter to suppress.
         */
        void record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number);

        /**
         * @brief Check whether a sequence identifier is recorded in the global drop suppression cache.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter to query.
         * @returns True if suppressed in the drop cache, false otherwise.
         */
        [[nodiscard]] bool is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept;

        /**
         * @brief Check the deduplication cache for a sequence chunk key and insert it if absent.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter to check.
         * @param chunk_index Zero-based chunk index within the sequence.
         * @returns True if already present in deduplication cache, false if newly inserted.
         */
        [[nodiscard]] bool check_and_mark_deduplication(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index = 0U);

    private:
        /**
         * @brief Initial non-zero generation number assigned to every preallocated lease slot entry.
         */
        static constexpr uint32_t INITIAL_LEASE_GENERATION = 1U;

        /**
         * @brief Generational lease table entry tracking an inbound arena slab or heap-overflow message buffer.
         */
        struct LeasedMessageBufferEntry
        {
            /**
             * @brief Monotonically incrementing generation tag preventing stale-token double releases.
             */
            uint32_t generation{INITIAL_LEASE_GENERATION};

            /**
             * @brief Flag indicating whether this entry currently represents an active buffer lease.
             */
            bool occupied{false};

            /**
             * @brief Flag indicating whether the leased memory came from dynamic heap fallback rather than an arena slab.
             */
            bool is_heap_fallback{false};

            /**
             * @brief Fixed slot index inside m_arena when is_heap_fallback is false.
             */
            std::size_t slot_index{0U};

            /**
             * @brief Total allocated byte count accounted against m_arena or its heap overflow budget.
             */
            std::size_t allocation_size{0U};

            /**
             * @brief Raw base pointer of an arena slab slot while leased (null for heap fallback entries).
             */
            uint8_t *slab_pointer{nullptr};

            /**
             * @brief Type-erased shared ownership handle keeping dynamic heap overflow buffers valid across MeshCore destruction.
             */
            std::shared_ptr<void> heap_pin{};
        };

        /**
         * @brief Snapshot of current memory arena occupancy and heap overflow accounting exposed for white-box tests.
         */
        struct ArenaStatistics
        {
            /**
             * @brief Number of currently free fixed-size slots inside the private arena.
             */
            std::size_t available_slots{0U};

            /**
             * @brief Total number of fixed-size slots preallocated in the private arena.
             */
            std::size_t total_slots{0U};

            /**
             * @brief Fixed byte size of each arena slot.
             */
            std::size_t slot_size_bytes{0U};

            /**
             * @brief Currently active dynamic heap overflow bytes leased outside fixed slots.
             */
            std::size_t current_heap_overflow_bytes{0U};

            /**
             * @brief Configured maximum dynamic heap overflow budget in bytes.
             */
            std::size_t maximum_heap_overflow_bytes{0U};

            /**
             * @brief Arena saturation ratio in the range zero to one (or above one under heap overflow).
             */
            double saturation_ratio{0.0};
        };

        /**
         * @brief Query snapshot of private arena statistics for test inspection.
         * @returns Populated ArenaStatistics snapshot.
         */
        [[nodiscard]] ArenaStatistics arena_statistics() const noexcept;

        /**
         * @brief Query count of active leased buffers currently tracked by MeshCore.
         * @returns Active leased buffer count.
         */
        [[nodiscard]] std::size_t active_leased_message_buffers() const noexcept;

        /**
         * @brief Query whether a non-empty local node identifier is configured.
         * @returns True if stored local node identifier is non-zero.
         */
        [[nodiscard]] bool has_local_node_identifier() const noexcept;

        /**
         * @brief Check whether an incomplete reassembly context exists for a sequence.
         * @param source_identifier Originating peer binary identifier.
         * @param sequence_number Logical sequence counter.
         * @returns True if an active context exists.
         */
        [[nodiscard]] bool has_active_reassembly_context(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept;

        /**
         * @brief Query count of incomplete reassembly contexts currently tracked.
         * @returns Active context count.
         */
        [[nodiscard]] std::size_t active_reassembly_context_count() const noexcept;

        /**
         * @brief Query count of distinct sequences currently held in the strict continuation buffer.
         * @returns Pending strict sequence count.
         */
        [[nodiscard]] std::size_t strict_pending_sequence_count() const noexcept;

        /**
         * @brief Query count of child stream buffers holding unconsumed partial wire bytes.
         * @returns Active stream buffer count.
         */
        [[nodiscard]] std::size_t active_stream_buffers_count() const noexcept;

        /**
         * @brief Inject one decoded chunk directly into reassembly for white-box test verification.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter.
         * @param chunk_index Zero-based chunk index within the sequence.
         * @param total_chunks Total expected chunk count.
         * @param payload_data Pointer to chunk payload bytes.
         * @param payload_size Byte length of chunk payload.
         * @param subject Optional Chunk zero topic subject string view.
         * @param reliability_mode Transmission reliability mode.
         * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
         * @param stream_handle Associated stream transport handle.
         * @param[out] accepted True if chunk passed validation and was accepted into reassembly.
         * @param current_time Current monotonic clock timestamp.
         * @param[out] assembled_subject_output Owned string populated with Chunk zero subject so returned AssembledMessageBuffer::subject stays valid.
         * @param can_accept_completed True if a completed reliable message may assemble immediately.
         * @returns Optional leased AssembledMessageBuffer upon completion, or std::nullopt.
         */
        [[nodiscard]] std::optional<AssembledMessageBuffer> process_chunk_direct(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, uint8_t const *payload_data, std::size_t const payload_size, std::optional<std::string_view> const subject, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, TransportHandle const stream_handle, bool &accepted, std::chrono::steady_clock::time_point const current_time, std::string &assembled_subject_output, bool const can_accept_completed = true);

        /**
         * @brief Release one occupied lease entry back to the private arena, advance its generation, and recycle its index.
         * @param entry_index Zero-based entry index inside m_leased_message_buffers.
         */
        void release_lease_entry_at(std::size_t const entry_index) noexcept;

        /**
         * @brief Release every occupied leased buffer entry back to the private arena and advance generations.
         */
        void release_all_leased_buffers() noexcept;

        /**
         * @brief Transfer an exclusive SlotDescriptor into the generational lease table.
         * @param slot Exclusive SlotDescriptor to transfer into lease ownership.
         * @param[out] backing_pin_output Output shared pointer pinning underlying slab or overflow storage.
         * @param[out] buffer_token_output Output non-zero generational lease token.
         * @param[out] buffer_capacity_output Output usable allocation capacity in bytes.
         * @returns Raw writable pointer to leased storage, or nullptr if slot is invalid or lease table capacity is full.
         */
        [[nodiscard]] uint8_t *acquire_lease_entry(SlotDescriptor &slot, std::shared_ptr<void> &backing_pin_output, uint64_t &buffer_token_output, std::size_t &buffer_capacity_output);

        /**
         * @brief Convert an AssembledSlotMessage into a zero-copy AssembledMessageBuffer tracked in the lease table.
         * @param assembled_slot Exclusive slot message produced by ReassemblyManager.
         * @param subject_view View referencing retained subject string storage for the duration of callback delivery.
         * @returns AssembledMessageBuffer carrying LeasedBuffer payload storage and metadata.
         */
        [[nodiscard]] AssembledMessageBuffer lease_assembled_slot(AssembledSlotMessage &assembled_slot, std::string_view const subject_view);

        /**
         * @brief Build a lease callback translating AssembledSlotMessages into generational AssembledMessageBuffers.
         * @returns SlotBufferLeaseCallback bound to this MeshCore instance.
         */
        [[nodiscard]] SlotBufferLeaseCallback make_slot_lease_callback() noexcept;

        /**
         * @brief Immutable configuration copy governing arena capacities and protocol bounds.
         */
        MeshCoreConfiguration m_configuration;

        /**
         * @brief Private memory arena preallocated and exclusively owned by MeshCore (declared before m_protocol_engine so it destructs last).
         */
        MemoryArena m_arena;

        /**
         * @brief Single-threaded inbound wire protocol engine managing stream framing, caches, and reassembly.
         */
        InboundProtocolEngine m_protocol_engine;

        /**
         * @brief Configured permanent 16-byte binary identifier of the local peer node.
         */
        NodeIdentifier m_local_node_identifier;

        /**
         * @brief Flag indicating whether a valid non-zero local node identifier is configured.
         */
        bool m_has_local_node_identifier;

        /**
         * @brief Next monotonically increasing outbound sequence counter starting at initial non-zero sequence.
         */
        uint64_t m_next_outbound_sequence_number;

        /**
         * @brief Generational lease table mapping emitted buffer tokens to held arena slab or overflow allocations.
         */
        std::vector<LeasedMessageBufferEntry> m_leased_message_buffers;

        /**
         * @brief Stack of free slot indices inside m_leased_message_buffers.
         */
        std::vector<uint32_t> m_free_lease_indices;

        /**
         * @brief Count of currently occupied lease entries in m_leased_message_buffers.
         */
        std::size_t m_active_leased_buffers_count;
    };
} // namespace sss::communication::core
