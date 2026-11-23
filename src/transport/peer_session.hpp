#pragma once

#include "communication/peer_limit.hpp"
#include "messaging/message_descriptor.hpp"
#include "transport/dropped_sequence_tracker.hpp"
#include "transport/endpoint_identifier.hpp"
#include "transport/peer_transmission_queue.hpp"
#include "transport/stream_frame_decoder.hpp"

#include "memory/circular_fifo_queue.hpp"
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Persistent outbound stream lane state bound to a peer session.
     */
    struct ReliableStreamLane
    {
        /**
         * @brief Underlying unidirectional child stream instance pointer.
         */
        struct lws *stream_websocket_instance;

        /**
         * @brief Sequence number currently transmitting on this lane, or zero when idle.
         */
        uint64_t active_sequence_number;

        /**
         * @brief Binary source node identifier for the active sequence on this lane.
         */
        NodeIdentifier active_source_identifier;

        /**
         * @brief Pointer to the descriptor currently undergoing partial transmission on this lane.
         */
        MessageDescriptor const *active_chunk_pointer;

        /**
         * @brief Number of bytes already sent for the active chunk on this lane.
         */
        std::size_t active_chunk_bytes_sent;
    };

    /**
     * @brief Session representation for an active connected mesh peer.
     */
    class PeerSession
    {
    private:
        /**
         * @brief Underlying libwebsockets connection instance pointer.
         */
        struct lws *m_websocket_instance;

        /**
         * @brief Strongly-typed endpoint identifier representing this session.
         */
        EndpointIdentifier m_endpoint_identifier;

        /**
         * @brief Persistent unidirectional reliable stream lanes allocated for this peer session.
         */
        std::vector<ReliableStreamLane> m_reliable_stream_lanes;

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
         * @brief Flag indicating whether this peer session uses local shared memory transport.
         */
        bool m_is_local_shared_memory;

        /**
         * @brief Dedicated outbound transmission queue managing queued descriptors and offsets.
         */
        PeerTransmissionQueue m_transmission_queue;

        /**
         * @brief Inbound stream accumulation buffer for partial frame reassembly.
         */
        std::vector<uint8_t> m_inbound_buffer;

        /**
         * @brief Directional subject limits for the peer.
         */
        PeerLimit m_limit;

        /**
         * @brief Optional callback invoked whenever session routing attributes change.
         */
        std::function<void()> m_on_mutation_callback;

        /**
         * @brief Tracker managing history of dropped reliable sequence numbers.
         */
        DroppedSequenceTracker m_dropped_sequence_tracker;

        /**
         * @brief Optional callback invoked to request write readiness notifications on network reactor.
         */
        std::function<void(struct lws *)> m_write_notifier;

        /**
         * @brief Optional callback invoked to pause or resume ingress data streams on network reactor.
         */
        std::function<void(struct lws *, bool)> m_stream_pause_controller;

        /**
         * @brief Optional callback invoked to disconnect or reset data streams on network reactor.
         */
        std::function<void(struct lws *)> m_stream_disconnect_controller;

    public:
        /**
         * @brief Construct an active peer session.
         * @param websocket_instance Connection instance pointer.
         * @param peer_address Peer address string.
         * @param is_outbound True if connection was initiated as client.
         * @param maximum_pending_frames Queue limit.
         * @param limit Directional subject limit configuration.
         * @param reliable_stream_pool_size Number of persistent reliable stream lanes configured for this session.
         */
        explicit PeerSession(struct lws *websocket_instance, std::string const &peer_address, bool is_outbound, std::size_t maximum_pending_frames, PeerLimit const &limit = PeerLimit{}, std::size_t reliable_stream_pool_size = 1);

        /**
         * @brief Destroy the peer session.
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
         * @brief Enqueue a message chunk descriptor to the peer queue.
         * @param chunk Shared pointer to the chunk descriptor.
         * @param drop_stagnant_enabled True to evict stagnant unreliable frames.
         * @param stagnation_timeout_milliseconds Stagnation timeout threshold in milliseconds.
         * @param current_time Reference timestamp for stagnation timeout calculation.
         * @returns True if successfully queued, false if dropped or rejected.
         */
        bool enqueue_chunk(std::shared_ptr<MessageDescriptor> const &chunk, bool drop_stagnant_enabled, uint32_t stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point current_time = std::chrono::steady_clock::now());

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
            this->m_transmission_queue.for_each_chunk(visitor);
        }

        /**
         * @brief Inspect the first queued outbound chunk satisfying a predicate without removing it.
         * @tparam Predicate Callable accepting std::shared_ptr<MessageDescriptor> const & and returning bool.
         * @param predicate Predicate function returning true for target chunk.
         * @returns Shared pointer to matching chunk, or nullptr if not found.
         */
        template <typename Predicate> [[nodiscard]] std::shared_ptr<MessageDescriptor> peek_first_matching(Predicate const &predicate) const
        {
            return this->m_transmission_queue.peek_first_matching(predicate);
        }

        /**
         * @brief Extract and pop the first queued outbound chunk satisfying a predicate.
         * @tparam Predicate Callable accepting std::shared_ptr<MessageDescriptor> const & and returning bool.
         * @param predicate Predicate function returning true for target chunk.
         * @returns Shared pointer to popped chunk, or nullptr if not found.
         */
        template <typename Predicate> std::shared_ptr<MessageDescriptor> pop_first_matching(Predicate const &predicate)
        {
            return this->m_transmission_queue.pop_first_matching(predicate);
        }

        /**
         * @brief Get the count of pending frames in the queue.
         * @returns Pending frames count.
         */
        [[nodiscard]] std::size_t pending_count() const noexcept;

        /**
         * @brief Access shared atomic pending frame counter.
         * @returns Const reference to shared atomic counter.
         */
        [[nodiscard]] std::shared_ptr<std::atomic<uint32_t>> const &pending_count_tracker() const noexcept;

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
         * @brief Get the connection instance pointer.
         * @returns Connection instance pointer.
         */
        [[nodiscard]] struct lws *websocket_instance() const noexcept;

        /**
         * @brief Get the strongly-typed endpoint identifier representing this session.
         * @returns Endpoint identifier.
         */
        [[nodiscard]] EndpointIdentifier endpoint_identifier() const noexcept;

        /**
         * @brief Set the strongly-typed endpoint identifier for this session.
         * @param endpoint_identifier New endpoint identifier to assign.
         */
        void set_endpoint_identifier(EndpointIdentifier const endpoint_identifier) noexcept;

        /**
         * @brief Get the active child stream instance pointer.
         * @returns Stream instance pointer.
         */
        [[nodiscard]] struct lws *active_stream_websocket_instance() const noexcept;

        /**
         * @brief Get the sequence number associated with the active child stream.
         * @returns Active stream sequence number, or zero if no stream is active.
         */
        [[nodiscard]] uint64_t active_stream_sequence_number() const noexcept;

        /**
         * @brief Get the source node identifier associated with the active child stream.
         * @returns Active stream source node identifier reference.
         */
        [[nodiscard]] NodeIdentifier const &active_stream_source_identifier() const noexcept;

        /**
         * @brief Attach an active child stream and bind its in-flight sequence number and source identifier.
         * @param stream_websocket_instance Stream instance pointer.
         * @param sequence_number Sequence number in flight on stream.
         * @param source_identifier Source node identifier of the sequence.
         */
        void attach_active_stream(struct lws *stream_websocket_instance, uint64_t sequence_number, NodeIdentifier const &source_identifier) noexcept;

        /**
         * @brief Clear active child stream binding on lane zero and reset partial transmission counters.
         */
        void clear_active_stream() noexcept;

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
         * @param stream_websocket_instance Child stream handle pointer to search.
         * @returns Zero-based lane index if found, or std::nullopt otherwise.
         */
        [[nodiscard]] std::optional<std::size_t> find_lane_index_by_stream(struct lws *stream_websocket_instance) const noexcept;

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
         * @param stream_websocket_instance Child stream handle pointer to check.
         * @returns True if the handle belongs to a lane of this session.
         */
        [[nodiscard]] bool owns_stream(struct lws *stream_websocket_instance) const noexcept;

        /**
         * @brief Collect all non-null child stream handles currently open across all reliable lanes.
         * @returns Vector of open child stream pointers.
         */
        [[nodiscard]] std::vector<struct lws *> active_stream_handles() const;

        /**
         * @brief Attach a newly created child stream handle to a reliable stream lane.
         * @param lane_index Zero-based target lane index.
         * @param stream_websocket_instance Open unidirectional child stream handle.
         */
        void attach_lane_stream(std::size_t const lane_index, struct lws *stream_websocket_instance) noexcept;

        /**
         * @brief Bind an in-flight sequence number and source identifier to a reliable stream lane.
         * @param lane_index Zero-based target lane index.
         * @param sequence_number Active reliable sequence number.
         * @param source_identifier Originating node binary identifier.
         */
        void bind_lane_sequence(std::size_t const lane_index, uint64_t const sequence_number, NodeIdentifier const &source_identifier) noexcept;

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
         * @brief Bind the active chunk pointer for partial write tracking on a specific reliable lane.
         * @param lane_index Zero-based target lane index.
         * @param chunk_pointer Pointer to the active MessageDescriptor being written on that lane.
         */
        void bind_lane_chunk(std::size_t const lane_index, MessageDescriptor const *chunk_pointer) noexcept;

        /**
         * @brief Get the number of bytes already sent for the active chunk on a specific reliable lane.
         * @param lane_index Zero-based target lane index.
         * @returns Number of bytes sent.
         */
        [[nodiscard]] std::size_t lane_chunk_bytes_sent(std::size_t const lane_index) const noexcept;

        /**
         * @brief Increment the number of bytes sent for the active chunk on a specific reliable lane.
         * @param lane_index Zero-based target lane index.
         * @param byte_count Number of bytes transmitted.
         */
        void advance_lane_chunk_bytes_sent(std::size_t const lane_index, std::size_t const byte_count) noexcept;

        /**
         * @brief Reset the transmitted byte counter for the active chunk on a specific reliable lane to zero.
         * @param lane_index Zero-based target lane index.
         */
        void reset_lane_chunk_bytes_sent(std::size_t const lane_index) noexcept;

        /**
         * @brief Bind the active chunk pointer for partial write tracking, resetting byte offset if switched.
         * @param chunk_pointer Pointer to the active MessageDescriptor being written.
         */
        void bind_active_chunk(MessageDescriptor const *chunk_pointer) noexcept;

        /**
         * @brief Get the number of bytes of the current chunk already transmitted.
         * @returns Number of bytes sent.
         */
        [[nodiscard]] std::size_t active_chunk_bytes_sent() const noexcept;

        /**
         * @brief Increment the number of bytes sent for the active chunk.
         * @param byte_count Number of bytes transmitted.
         */
        void advance_active_chunk_bytes_sent(std::size_t const byte_count) noexcept;

        /**
         * @brief Reset the transmitted byte counter for the active chunk to zero.
         */
        void reset_active_chunk_bytes_sent() noexcept;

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
         * @brief Set handshake completion status.
         * @param completed Handshake status.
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
         * @brief Flow control throttle for ingress streams associated with this channel.
         * @param paused True to pause ingress, false to resume.
         */
        void set_ingress_paused(bool paused);

        /**
         * @brief Set callback for requesting write readiness notifications.
         * @param notifier Callback accepting WebSocket instance pointer.
         */
        void set_write_notifier(std::function<void(struct lws *)> notifier) noexcept;

        /**
         * @brief Set callback for controlling ingress stream pause state.
         * @param controller Callback accepting WebSocket instance pointer and paused state flag.
         */
        void set_stream_pause_controller(std::function<void(struct lws *, bool)> controller) noexcept;

        /**
         * @brief Set callback for disconnecting or resetting child data streams.
         * @param disconnect_controller Callback accepting WebSocket instance pointer.
         */
        void set_stream_disconnect_controller(std::function<void(struct lws *)> disconnect_controller) noexcept;

        /**
         * @brief Request write readiness notification for this session and active child stream.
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
         * @brief Nullify references to a destroyed stream instance.
         * @param stream_websocket_instance Destroyed stream pointer.
         */
        void nullify_stream_references(struct lws *stream_websocket_instance) noexcept;

        /**
         * @brief Decode inbound stream payload chunk using session internal accumulation buffer.
         * @param decoder Reference to stream frame decoder engine.
         * @param websocket_instance Stream or connection WebSocket instance pointer.
         * @param session_websocket_instance Root peer connection instance pointer.
         * @param inbound_data Inbound raw packet bytes pointer.
         * @param payload_length Inbound packet byte length.
         * @param maximum_allowed_frame_bytes Maximum acceptable mesh frame size in bytes.
         * @param frame_handler Callback invoked for each fully reassembled frame.
         * @param violation_handler Callback invoked on protocol frame boundary violations.
         * @returns True if payload was processed successfully, false on violation.
         */
        bool decode_inbound_stream(StreamFrameDecoder &decoder, struct lws *websocket_instance, struct lws *session_websocket_instance, uint8_t const *inbound_data, std::size_t const payload_length, std::size_t const maximum_allowed_frame_bytes, StreamFrameDecoder::FrameHandler const &frame_handler, StreamFrameDecoder::ViolationHandler const &violation_handler = nullptr);

        /**
         * @brief Get the inbound stream accumulation buffer byte length.
         * @returns Inbound buffer size in bytes.
         */
        [[nodiscard]] std::size_t inbound_buffer_size() const noexcept;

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
         * @brief Set callback invoked whenever a sequence is dropped or evicted on this peer session.
         * @param callback Callback accepting originating source identifier and sequence number.
         */
        void set_sequence_drop_callback(std::function<void(NodeIdentifier const &, uint64_t const)> callback) noexcept;

        /**
         * @brief Set callback invoked whenever session routing attributes change.
         * @param callback Callback without parameters.
         */
        void set_on_mutation_callback(std::function<void()> callback) noexcept;

        /**
         * @brief Record a dropped message sequence to reject subsequent continuation chunks.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence number dropped.
         */
        void record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept;

        /**
         * @brief Check whether a sequence has been recorded as dropped.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence number to check.
         * @returns True if dropped, false otherwise.
         */
        [[nodiscard]] bool is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept;
    };
} // namespace sss::communication
