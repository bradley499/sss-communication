#pragma once

#include "common/circular_fifo_queue.hpp"
#include "common/message_descriptor.hpp"
#include "common/peer_limit.hpp"
#include "common/shared_memory_signal_packet.hpp"
#include "core_types.hpp"
#include "network/peer_sequence_drop_observer.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace sss::communication
{
    class NetworkReactor;

    /**
     * @brief Partial write progress cursor tracking an in-flight chunk pointer and transmitted byte offset.
     */
    struct StreamWriteCursor
    {
        /**
         * @brief Non-owning pointer to the active descriptor currently transmitting on this stream.
         */
        MessageDescriptor const *active_chunk_pointer;

        /**
         * @brief Number of serialized bytes already written for the active chunk.
         */
        std::size_t bytes_sent;
    };

    /**
     * @brief Persistent outbound unidirectional stream lane state bound to a peer session.
     */
    struct ReliableStreamLane
    {
        /**
         * @brief Underlying unidirectional child stream transport handle.
         */
        core::TransportHandle stream_handle;

        /**
         * @brief Sequence number currently transmitting on this lane, or zero when idle.
         */
        uint64_t active_sequence_number;

        /**
         * @brief Binary source node identifier for the active sequence on this lane.
         */
        NodeIdentifier active_source_identifier;

        /**
         * @brief True when the active sequence on this lane exceeds the bulk reliable chunk threshold.
         */
        bool active_sequence_is_bulk;

        /**
         * @brief Partial wire write cursor for the active chunk transmitting on this lane.
         */
        StreamWriteCursor write_cursor;
    };

    /**
     * @brief Record identifying a dropped sequence by source node identifier and monotonic sequence number.
     */
    struct DroppedReliableSequence
    {
        /**
         * @brief Binary originating source node identifier.
         */
        NodeIdentifier source_identifier;

        /**
         * @brief Logical sequence number dropped by the session.
         */
        uint64_t sequence_number;
    };

    /**
     * @brief Self-contained per-peer transport session, outbound descriptor queue, stream lanes, and drop history.
     */
    class PeerSession
    {
    public:
        /**
         * @brief Default maximum capacity for bounded dropped sequence history.
         */
        static constexpr std::size_t DEFAULT_DROPPED_SEQUENCE_HISTORY_LIMIT = 64;

        /**
         * @brief Upper bound on lazily queued shared memory retry datagrams per peer.
         */
        static constexpr std::size_t MAXIMUM_PENDING_SHARED_MEMORY_SIGNALS = 64;

    private:
        /**
         * @brief Underlying monotonic transport handle for this peer session.
         */
        core::TransportHandle m_transport_handle;

        /**
         * @brief Strongly-typed endpoint identifier assigned by PeerTable.
         */
        core::EndpointIdentifier m_endpoint_identifier;

        /**
         * @brief Non-owning reactor pointer used for write readiness, pause/resume, and stream close operations.
         */
        NetworkReactor *m_reactor;

        /**
         * @brief Non-owning atomic counter tracking completed peer handshakes in PeerTable.
         */
        std::atomic<std::size_t> *m_connected_peers_counter;

        /**
         * @brief Non-owning observer notified when a sequence is dropped or evicted on this session.
         */
        PeerSequenceDropObserver *m_drop_observer;

        /**
         * @brief Persistent unidirectional reliable stream lanes allocated for this peer session.
         */
        std::vector<ReliableStreamLane> m_reliable_stream_lanes;

        /**
         * @brief Partial write progress cursor for control and unreliable frames on the main session handle.
         */
        StreamWriteCursor m_control_write_cursor;

        /**
         * @brief Circular FIFO queue holding outgoing message chunk descriptors for this peer.
         */
        CircularFifoQueue<std::shared_ptr<MessageDescriptor>> m_outbound_queue;

        /**
         * @brief Lazily allocated retry queue holding shared memory signal datagrams blocked by EAGAIN/WOULD_BLOCK.
         */
        std::optional<CircularFifoQueue<SharedMemorySignalPacket>> m_pending_shared_memory_signals;

        /**
         * @brief Maximum number of pending message chunks allowed in m_outbound_queue before backpressure drops apply.
         */
        std::size_t m_maximum_pending_frames;

        /**
         * @brief Bounded FIFO history of dropped sequence identifiers used to drop stale continuation chunks.
         */
        std::vector<DroppedReliableSequence> m_dropped_sequences;

        /**
         * @brief Binary identifier of the remote peer.
         */
        NodeIdentifier m_remote_identifier;

        /**
         * @brief Peer network address string (host:port).
         */
        std::string m_peer_address;

        /**
         * @brief Flag indicating if handshake verification has succeeded.
         */
        bool m_is_handshake_completed;

        /**
         * @brief Timestamp of the most recent handshake transmission.
         */
        std::chrono::steady_clock::time_point m_last_handshake_sent_time;

        /**
         * @brief Flag indicating if this session was initiated outbound.
         */
        bool m_is_outbound;

        /**
         * @brief Flag indicating whether this peer session supports local shared memory transport.
         */
        bool m_is_local_shared_memory;

        /**
         * @brief Directional subject limits configured for this peer.
         */
        PeerLimit m_limit;

        /**
         * @brief Disconnect and clear active stream lanes matching a dropped sequence number.
         * @param sequence_number Logical sequence number to abort.
         * @param source_identifier Originating node binary identifier.
         */
        void abort_active_sequence_lanes(uint64_t const sequence_number, NodeIdentifier const &source_identifier) noexcept;

        /**
         * @brief Remove all queued chunks belonging to a specific aborted sequence and reset matching cursors.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Sequence number to purge.
         */
        void purge_aborted_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept;

        /**
         * @brief Reset control write cursor if it currently points to chunk_pointer.
         * @param chunk_pointer Descriptor pointer to match.
         */
        void reset_control_cursor_if_matching(MessageDescriptor const *const chunk_pointer) noexcept;

        /**
         * @brief Resolve mutable StreamWriteCursor for control channel (std::nullopt) or a valid reliable lane.
         * @param lane_index Optional reliable lane index.
         * @returns Pointer to matching StreamWriteCursor, or nullptr if lane_index is invalid.
         */
        [[nodiscard]] StreamWriteCursor *resolve_write_cursor(std::optional<std::size_t> const lane_index) noexcept;

        /**
         * @brief Resolve constant StreamWriteCursor for control channel (std::nullopt) or a valid reliable lane.
         * @param lane_index Optional reliable lane index.
         * @returns Constant pointer to matching StreamWriteCursor, or nullptr if lane_index is invalid.
         */
        [[nodiscard]] StreamWriteCursor const *resolve_write_cursor(std::optional<std::size_t> const lane_index) const noexcept;

    public:
        /**
         * @brief Construct an active peer session.
         * @param transport_handle Underlying transport handle for this session.
         * @param peer_address Peer address string.
         * @param is_outbound True if connection was initiated as client.
         * @param maximum_pending_frames Outbound queue saturation ceiling.
         * @param limit Directional subject limit configuration.
         * @param reliable_stream_pool_size Number of persistent reliable stream lanes configured for this session.
         * @param reactor Optional non-owning reactor pointer for transport actions.
         * @param connected_peers_counter Optional atomic counter incremented while handshake is completed.
         * @param drop_observer Optional observer notified when sequences are dropped or evicted.
         */
        explicit PeerSession(core::TransportHandle const transport_handle, std::string const &peer_address, bool const is_outbound, std::size_t const maximum_pending_frames, PeerLimit const &limit = PeerLimit{}, std::size_t const reliable_stream_pool_size = 1, NetworkReactor *const reactor = nullptr, std::atomic<std::size_t> *const connected_peers_counter = nullptr, PeerSequenceDropObserver *const drop_observer = nullptr);

        /**
         * @brief Destroy the peer session, updating connected counter and closing active child streams.
         */
        ~PeerSession();

        /**
         * @brief Deleted copy constructor.
         */
        PeerSession(PeerSession const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        PeerSession &operator=(PeerSession const &) = delete;

        /**
         * @brief Move constructor.
         * @param other Source peer session to move from.
         */
        PeerSession(PeerSession &&other) noexcept;

        /**
         * @brief Move assignment operator.
         * @param other Source peer session to move from.
         * @returns Reference to this peer session.
         */
        PeerSession &operator=(PeerSession &&other) noexcept;

        /**
         * @brief Bind reactor pointer and shared handshake counter (typically invoked by PeerTable::insert).
         * @param reactor Non-owning reactor pointer.
         * @param connected_peers_counter Non-owning atomic handshake completion counter.
         */
        void bind_transport_services(NetworkReactor *const reactor, std::atomic<std::size_t> *const connected_peers_counter) noexcept;

        /**
         * @brief Set or clear the observer notified on sequence drops and evictions.
         * @param observer Non-owning pointer to sequence drop observer.
         */
        void set_drop_observer(PeerSequenceDropObserver *const observer) noexcept;

        /**
         * @brief Evict stagnant unreliable frames from the outbound queue and record dropped sequences.
         * @param stagnation_timeout_milliseconds Stagnation timeout threshold in milliseconds.
         * @param current_time Reference timestamp for stagnation timeout calculation.
         */
        void evict_stagnant_unreliable_chunks(uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Check whether the outbound queue already contains a specific descriptor instance.
         * @param chunk Shared pointer to the chunk descriptor.
         * @returns True if the descriptor is already queued in this session.
         */
        [[nodiscard]] bool contains_chunk(std::shared_ptr<MessageDescriptor> const &chunk) const noexcept;

        /**
         * @brief Enqueue a single message chunk descriptor to the peer queue with stagnation eviction and saturation checks.
         * @param chunk Shared pointer to the chunk descriptor.
         * @param drop_stagnant_enabled True to evict stagnant unreliable frames when saturated.
         * @param stagnation_timeout_milliseconds Stagnation timeout threshold in milliseconds.
         * @param current_time Reference timestamp for stagnation timeout calculation.
         * @returns True if queued, false if dropped or rejected.
         */
        bool enqueue_chunk(std::shared_ptr<MessageDescriptor> const &chunk, bool const drop_stagnant_enabled, uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time = std::chrono::steady_clock::now());

        /**
         * @brief Atomically enqueue all chunks of a multi-chunk sequence or fail cleanly with zero partial remnants.
         * @param chunks Ordered list of sequence chunks to enqueue together.
         * @param drop_stagnant_enabled True to evict stagnant unreliable frames when saturated.
         * @param stagnation_timeout_milliseconds Stagnation timeout threshold in milliseconds.
         * @param current_time Reference timestamp for stagnation timeout calculation.
         * @returns True if all chunks were enqueued, false if saturation forced atomic rejection and cleanup.
         */
        bool enqueue_sequence_atomic(std::vector<std::shared_ptr<MessageDescriptor>> const &chunks, bool const drop_stagnant_enabled, uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time = std::chrono::steady_clock::now());

        /**
         * @brief Extract and pop the next pending chunk descriptor.
         * @returns Shared pointer to the popped chunk, or nullptr if empty.
         */
        std::shared_ptr<MessageDescriptor> pop_next_chunk();

        /**
         * @brief Inspect the next pending chunk without popping.
         * @returns Shared pointer to the front chunk, or nullptr if empty.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> peek_next_chunk() const;

        /**
         * @brief Inspect the next pending chunk matching a sequence number and source identifier without popping.
         * @param sequence_number Sequence number to search.
         * @param source_identifier Source node identifier to match.
         * @returns Shared pointer to matching chunk, or nullptr if not found.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> peek_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier) const;

        /**
         * @brief Extract and pop the next pending chunk matching a sequence number and source identifier.
         * @param sequence_number Sequence number to search and pop.
         * @param source_identifier Source node identifier to match.
         * @returns Shared pointer to popped chunk, or nullptr if not found.
         */
        std::shared_ptr<MessageDescriptor> pop_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier);

        /**
         * @brief Visit all queued outbound chunks in FIFO order without removing them.
         * @tparam Visitor Callable accepting std::shared_ptr<MessageDescriptor> const &.
         * @param visitor Visitor callback invoked for each queued chunk.
         */
        template <typename Visitor> void for_each_queued_chunk(Visitor const &visitor) const
        {
            this->m_outbound_queue.for_each(visitor);
        }

        /**
         * @brief Inspect the first queued outbound chunk satisfying a predicate without removing it.
         * @tparam Predicate Callable accepting std::shared_ptr<MessageDescriptor> const & and returning bool.
         * @param predicate Predicate function returning true for target chunk.
         * @returns Shared pointer to matching chunk, or nullptr if not found.
         */
        template <typename Predicate> [[nodiscard]] std::shared_ptr<MessageDescriptor> peek_first_matching(Predicate const &predicate) const
        {
            return this->m_outbound_queue.find_first_if(predicate).value_or(nullptr);
        }

        /**
         * @brief Extract and pop the first queued outbound chunk satisfying a predicate.
         * @tparam Predicate Callable accepting std::shared_ptr<MessageDescriptor> const & and returning bool.
         * @param predicate Predicate function returning true for target chunk.
         * @returns Shared pointer to popped chunk, or nullptr if not found.
         */
        template <typename Predicate> std::shared_ptr<MessageDescriptor> pop_first_matching(Predicate const &predicate)
        {
            std::optional<std::shared_ptr<MessageDescriptor>> optional_chunk = this->m_outbound_queue.pop_first_if(predicate);
            if (optional_chunk.has_value())
                this->reset_control_cursor_if_matching(optional_chunk.value().get());
            return optional_chunk.value_or(nullptr);
        }

        /**
         * @brief Queue a shared memory notification datagram for deferred retry after WOULD_BLOCK.
         * @param packet Pre-built fixed-size notification packet.
         * @returns True if buffered in the lazy retry queue, false if the retry queue is full.
         */
        bool enqueue_pending_shared_memory_signal(SharedMemorySignalPacket const &packet);

        /**
         * @brief Check whether deferred shared memory retry packets are queued on this session.
         * @returns True if at least one shared memory retry packet awaits flushing.
         */
        [[nodiscard]] bool has_pending_shared_memory_signals() const noexcept;

        /**
         * @brief Attempt to flush buffered shared memory notification packets using the provided sender callable.
         * @tparam SendCallable Callable accepting SharedMemorySignalPacket const & and returning SharedMemorySignalSendResult.
         * @param send_function Non-blocking datagram send function.
         * @returns Count of packets transmitted or discarded as unreachable during this flush pass.
         */
        template <typename SendCallable> std::size_t drain_pending_shared_memory_signals(SendCallable &&send_function) noexcept
        {
            if (!this->m_pending_shared_memory_signals.has_value() || this->m_pending_shared_memory_signals.value().empty())
                return 0;

            std::size_t drained_count = 0;
            while (!this->m_pending_shared_memory_signals.value().empty())
            {
                SharedMemorySignalSendResult const result = send_function(this->m_pending_shared_memory_signals.value().front());
                if (result == SharedMemorySignalSendResult::WOULD_BLOCK)
                    break;

                SharedMemorySignalPacket discarded{};
                (void)this->m_pending_shared_memory_signals.value().try_pop(discarded);
                ++drained_count;
            }
            return drained_count;
        }

        /**
         * @brief Get the count of pending wire frames in the outbound queue.
         * @returns Pending frames count.
         */
        [[nodiscard]] std::size_t pending_count() const noexcept;

        /**
         * @brief Check whether the outbound queue currently contains a pending handshake frame.
         * @returns True if a handshake frame is queued, false otherwise.
         */
        [[nodiscard]] bool has_pending_handshake() const noexcept;

        /**
         * @brief Check whether the outbound queue is empty.
         * @returns True if empty, false otherwise.
         */
        [[nodiscard]] bool empty() const noexcept;

        /**
         * @brief Get the maximum queue capacity of outbound frames for this peer.
         * @returns Maximum pending frame count limit.
         */
        [[nodiscard]] std::size_t maximum_pending_frames() const noexcept;

        /**
         * @brief Get the underlying transport handle for this session.
         * @returns Underlying transport handle.
         */
        [[nodiscard]] core::TransportHandle transport_handle() const noexcept;

        /**
         * @brief Get the strongly-typed endpoint identifier representing this session.
         * @returns Endpoint identifier.
         */
        [[nodiscard]] core::EndpointIdentifier endpoint_identifier() const noexcept;

        /**
         * @brief Set the strongly-typed endpoint identifier for this session.
         * @param endpoint_identifier New endpoint identifier to assign.
         */
        void set_endpoint_identifier(core::EndpointIdentifier const endpoint_identifier) noexcept;

        /**
         * @brief Get the number of reliable stream lanes configured for this peer session.
         * @returns Reliable stream lane count (at least one).
         */
        [[nodiscard]] std::size_t reliable_stream_pool_size() const noexcept;

        /**
         * @brief Get read-only state of a specific reliable stream lane.
         * @param lane_index Zero-based lane index.
         * @returns Const reference to the lane state descriptor.
         */
        [[nodiscard]] ReliableStreamLane const &reliable_stream_lane(std::size_t const lane_index) const noexcept;

        /**
         * @brief Find the lane index owning a specific child stream handle.
         * @param stream_handle Child stream handle to search.
         * @returns Zero-based lane index if found, or std::nullopt otherwise.
         */
        [[nodiscard]] std::optional<std::size_t> find_lane_index_by_stream(core::TransportHandle const stream_handle) const noexcept;

        /**
         * @brief Find the lane index currently bound to an active reliable sequence and source node.
         * @param sequence_number Logical message sequence number.
         * @param source_identifier Originating node binary identifier.
         * @returns Zero-based lane index if found, or std::nullopt otherwise.
         */
        [[nodiscard]] std::optional<std::size_t> find_lane_index_by_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier) const noexcept;

        /**
         * @brief Determine the target reliable stream lane index for a message chunk descriptor.
         * @param chunk Message chunk descriptor to route.
         * @returns Zero-based lane index within the configured pool size.
         */
        [[nodiscard]] std::size_t resolve_lane_index(MessageDescriptor const &chunk) const noexcept;

        /**
         * @brief Check whether any reliable stream lane in this session owns the given child stream handle.
         * @param stream_handle Child stream handle to check.
         * @returns True if the handle belongs to a lane of this session.
         */
        [[nodiscard]] bool owns_stream(core::TransportHandle const stream_handle) const noexcept;

        /**
         * @brief Collect all non-null child stream handles currently open across all reliable lanes.
         * @returns Vector of open child stream handles.
         */
        [[nodiscard]] std::vector<core::TransportHandle> active_stream_handles() const;

        /**
         * @brief Attach a newly created child stream handle to a reliable stream lane.
         * @param lane_index Zero-based target lane index.
         * @param stream_handle Open unidirectional child stream handle.
         */
        void attach_lane_stream(std::size_t const lane_index, core::TransportHandle const stream_handle) noexcept;

        /**
         * @brief Check whether any reliable stream lane in this session is actively transmitting a bulk sequence.
         * @returns True if at least one lane holds an active bulk sequence, false otherwise.
         */
        [[nodiscard]] bool has_active_bulk_lane() const noexcept;

        /**
         * @brief Bind an in-flight sequence number and source identifier to a reliable stream lane.
         * @param lane_index Zero-based target lane index.
         * @param sequence_number Active reliable sequence number.
         * @param source_identifier Originating node binary identifier.
         * @param is_bulk True if the sequence exceeds the bulk reliable chunk threshold.
         */
        void bind_lane_sequence(std::size_t const lane_index, uint64_t const sequence_number, NodeIdentifier const &source_identifier, bool const is_bulk = false) noexcept;

        /**
         * @brief Clear the active sequence binding on a lane after terminal completion while keeping its stream open.
         * @param lane_index Zero-based target lane index.
         */
        void release_lane_sequence(std::size_t const lane_index) noexcept;

        /**
         * @brief Clear both the child stream handle and active sequence state on a specific lane.
         * @param lane_index Zero-based target lane index.
         */
        void clear_lane_stream(std::size_t const lane_index) noexcept;

        /**
         * @brief Bind active chunk pointer on control channel (std::nullopt) or a specific reliable lane, resetting offset on change.
         * @param chunk_pointer Pointer to active MessageDescriptor being written.
         * @param lane_index Optional reliable stream lane index.
         */
        void bind_active_chunk(MessageDescriptor const *const chunk_pointer, std::optional<std::size_t> const lane_index = std::nullopt) noexcept;

        /**
         * @brief Get transmitted byte count for the active chunk on control channel (std::nullopt) or a reliable lane.
         * @param lane_index Optional reliable stream lane index.
         * @returns Number of bytes already sent.
         */
        [[nodiscard]] std::size_t active_chunk_bytes_sent(std::optional<std::size_t> const lane_index = std::nullopt) const noexcept;

        /**
         * @brief Advance transmitted byte count for the active chunk on control channel or a reliable lane.
         * @param byte_count Number of additional bytes written.
         * @param lane_index Optional reliable stream lane index.
         */
        void advance_active_chunk_bytes_sent(std::size_t const byte_count, std::optional<std::size_t> const lane_index = std::nullopt) noexcept;

        /**
         * @brief Reset active chunk pointer and transmitted byte count on control channel or a reliable lane.
         * @param lane_index Optional reliable stream lane index.
         */
        void reset_active_chunk_bytes_sent(std::optional<std::size_t> const lane_index = std::nullopt) noexcept;

        /**
         * @brief Get the binary identifier of the remote peer.
         * @returns Binary identifier reference.
         */
        [[nodiscard]] NodeIdentifier const &remote_identifier() const noexcept;

        /**
         * @brief Set the remote peer identifier after handshake.
         * @param identifier Binary node identifier.
         */
        void set_remote_identifier(NodeIdentifier const &identifier);

        /**
         * @brief Get the peer address string.
         * @returns Address string.
         */
        [[nodiscard]] std::string const &peer_address() const noexcept;

        /**
         * @brief Set the peer address string.
         * @param address Peer address string.
         */
        void set_peer_address(std::string const &address);

        /**
         * @brief Check whether handshake has completed.
         * @returns True if handshake verified.
         */
        [[nodiscard]] bool is_handshake_completed() const noexcept;

        /**
         * @brief Set handshake completion status and update the attached connected-peers counter on transitions.
         * @param completed Handshake completion state.
         */
        void set_handshake_completed(bool const completed) noexcept;

        /**
         * @brief Get the timestamp when the most recent handshake was sent.
         * @returns Timestamp of the most recent handshake transmission.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point last_handshake_sent_time() const noexcept;

        /**
         * @brief Set the timestamp when the most recent handshake was sent.
         * @param sent_time Timestamp of the handshake transmission.
         */
        void set_last_handshake_sent_time(std::chrono::steady_clock::time_point const sent_time) noexcept;

        /**
         * @brief Apply receive-window flow control pause or resume across session and active child streams.
         * @param paused True to pause ingress, false to resume.
         */
        void set_ingress_paused(bool const paused);

        /**
         * @brief Request write readiness notification for this session and all active child streams.
         */
        void request_write() noexcept;

        /**
         * @brief Check whether this session is an outbound client connection.
         * @returns True if outbound.
         */
        [[nodiscard]] bool is_outbound() const noexcept;

        /**
         * @brief Check whether this peer supports shared memory IPC.
         * @returns True if peer supports shared memory IPC.
         */
        [[nodiscard]] bool is_local_shared_memory() const noexcept;

        /**
         * @brief Set whether this peer supports shared memory IPC.
         * @param is_local True if peer supports shared memory IPC.
         */
        void set_is_local_shared_memory(bool const is_local) noexcept;

        /**
         * @brief Clear references to a destroyed child stream handle and drop/purge any aborted active sequence.
         * @param stream_handle Destroyed stream handle.
         */
        void nullify_stream_references(core::TransportHandle const stream_handle) noexcept;

        /**
         * @brief Get the directional subject limits for this peer.
         * @returns Const reference to PeerLimit.
         */
        [[nodiscard]] PeerLimit const &limit() const noexcept;

        /**
         * @brief Set the directional subject limits for this peer.
         * @param limit Directional subject limits.
         */
        void set_limit(PeerLimit const &limit) noexcept;

        /**
         * @brief Record a dropped message sequence to reject subsequent continuation chunks and notify observer.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence number dropped.
         */
        void record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept;

        /**
         * @brief Check whether a sequence has been recorded as dropped on this session.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence number to check.
         * @returns True if dropped, false otherwise.
         */
        [[nodiscard]] bool is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept;
    };
} // namespace sss::communication
