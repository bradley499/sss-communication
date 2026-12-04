#pragma once

#include <sss/communication/communication.hpp>

#include "common/message_descriptor.hpp"
#include "common/peer_limit.hpp"
#include "context/transport_services.hpp"
#include "core_types.hpp"
#include "mesh/active_sequence_store.hpp"
#include "mesh/inbound_message_receiver.hpp"
#include "mesh/mesh_connection_host.hpp"
#include "mesh/peer_transmitter.hpp"
#include "network/peer_session.hpp"
#include "network/peer_table.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Routing evaluation decision listing eligible local shared memory peers and remote wire endpoints.
     */
    struct MeshRoutingDecision
    {
        /**
         * @brief Resolved topic subject used during filtering.
         */
        std::string resolved_subject;

        /**
         * @brief True if this node has shared memory IPC enabled and active.
         */
        bool can_support_shared_memory;

        /**
         * @brief True if at least one local shared memory peer matched routing rules.
         */
        bool has_local_shared_memory_peers;

        /**
         * @brief Deduplicated node identifiers of eligible local shared memory peers.
         */
        std::vector<NodeIdentifier> target_shared_memory_peers;

        /**
         * @brief True if at least one remote wire peer matched routing rules.
         */
        bool has_remote_peers;

        /**
         * @brief Endpoint identifiers of eligible remote wire peers.
         */
        std::vector<core::EndpointIdentifier> target_remote_endpoints;
    };

    /**
     * @brief Deferred reliable relay state preserved across peer queue or shared memory saturation.
     */
    struct MeshPendingReliableRelay
    {
        /**
         * @brief Source transport stream handle paused while downstream peers drain.
         */
        core::TransportHandle source_websocket_instance{core::TransportHandle::INVALID};

        /**
         * @brief Originating source node binary identifier.
         */
        NodeIdentifier source_identifier{};

        /**
         * @brief Logical sequence number associated with this relay.
         */
        uint64_t sequence_number{0};

        /**
         * @brief Topic subject evaluated against downstream peer filters.
         */
        std::string subject;

        /**
         * @brief Origin message timestamp in milliseconds since Unix epoch.
         */
        int64_t origin_timestamp_milliseconds{0};

        /**
         * @brief Wire chunk descriptors retained for deferred enqueue attempts.
         */
        std::vector<std::shared_ptr<MessageDescriptor>> chunk_descriptors;

        /**
         * @brief Transport handles of remote peers awaiting enqueue completion.
         */
        std::vector<core::TransportHandle> pending_peers;

        /**
         * @brief True if local shared memory arena write must be retried when space opens.
         */
        bool needs_shared_memory_write{false};

        /**
         * @brief Retained raw payload bytes used to lazily write shared memory or slice wire frames.
         */
        std::shared_ptr<std::vector<uint8_t>> deferred_payload_storage;

        /**
         * @brief Target local shared memory peer identifiers awaiting deferred arena write.
         */
        std::vector<NodeIdentifier> deferred_shared_memory_target_peers;

        /**
         * @brief Monotonic timestamp recording when the relay entered the pending table.
         */
        std::chrono::steady_clock::time_point creation_time;

        /**
         * @brief Upstream shared memory peer awaiting acknowledgment after all downstream relays drain.
         */
        core::TransportHandle deferred_acknowledgment_peer{core::TransportHandle::INVALID};
    };

    /**
     * @brief Outbound publisher, split-horizon relay router, and deferred reliable backpressure manager.
     */
    class MeshRouter
    {
        friend class CommunicationTestAccess;

    public:
        /**
         * @brief Construct the mesh router.
         * @param context Non-owning runtime service bundle.
         * @param session_store Non-owning peer session table.
         * @param active_sequences Non-owning active reliable sequence replay cache.
         * @param transmitter Non-owning peer wire/shared-memory transmitter.
         * @param inbound_receiver Observer receiving locally delivered shared memory messages.
         * @param connection_host Host notified when protocol violations require transport teardown.
         */
        explicit MeshRouter(TransportServices &context, PeerTable &session_store, ActiveSequenceStore &active_sequences, PeerTransmitter &transmitter, InboundMessageReceiver *const inbound_receiver, MeshConnectionHost *const connection_host);

        /**
         * @brief Default destructor.
         */
        ~MeshRouter() = default;

        MeshRouter(MeshRouter const &) = delete;
        MeshRouter &operator=(MeshRouter const &) = delete;
        MeshRouter(MeshRouter &&) = delete;
        MeshRouter &operator=(MeshRouter &&) = delete;

        /**
         * @brief Broadcast a local message directly to all permitted local shared memory and remote wire peers.
         * @param subject Topic subject string.
         * @param payload_data Pointer to raw payload bytes (may be nullptr when payload_size is zero).
         * @param payload_size Payload byte length.
         * @param reliability_mode Requested reliability guarantee.
         * @returns True if accepted and dispatched/queued to at least one matching peer, false otherwise.
         */
        bool broadcast(std::string const &subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode);

        /**
         * @brief Retry deferred reliable relays across all active peer queues.
         */
        void drain_pending_reliable_relays();

        /**
         * @brief Evict expired pending reliable relays and resume unreferenced ingress streams.
         * @param current_time Reference monotonic timestamp.
         */
        void evict_stale_relays(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Resume ingress streams previously paused when arena saturation subsides.
         */
        void resume_flow_controlled_streams();

        /**
         * @brief Evaluate local shared memory and remote wire relay destinations for a message.
         * @param ingress_endpoint Ingress peer endpoint identifier (LOCAL_NODE for local broadcasts).
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence number.
         * @param subject Topic subject string.
         * @returns Reference to internal routing decision buffer valid until next evaluation.
         */
        [[nodiscard]] MeshRoutingDecision const &evaluate_relay_targets(core::EndpointIdentifier const ingress_endpoint, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject);

        /**
         * @brief Evaluate relay destinations resolving the ingress endpoint from a transport handle.
         * @param ingress_websocket_instance Ingress connection or child stream transport handle.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence number.
         * @param subject Topic subject string.
         * @returns Reference to internal routing decision buffer valid until next evaluation.
         */
        [[nodiscard]] MeshRoutingDecision const &evaluate_relay_targets(core::TransportHandle const ingress_websocket_instance, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject);

        /**
         * @brief Handle an incoming shared memory notification by delivering locally and relaying downstream.
         * @param websocket_instance Primary transport handle of the upstream peer.
         * @param session Pointer to resolved upstream peer session.
         * @param shared_memory_frame Validated incoming notification metadata.
         * @param stream_websocket_instance Transport handle associated with ingress stream if applicable.
         * @param relay_decision Pre-evaluated split-horizon downstream routing decision.
         * @returns True if processed cleanly, false on protocol violation or oversized message teardown.
         */
        bool handle_shared_memory_frame(core::TransportHandle const websocket_instance, PeerSession *const session, SharedMemoryNotification const &shared_memory_frame, core::TransportHandle const stream_websocket_instance, MeshRoutingDecision const &relay_decision);

        /**
         * @brief Zero-copy relay an incoming wire chunk frame directly to downstream remote peer queues.
         * @param ingress_websocket_instance Ingress connection or child stream transport handle.
         * @param data_frame Decoded incoming wire chunk frame.
         * @param relay_decision Pre-evaluated downstream routing decision.
         * @returns True if relayed or deferred cleanly, false on arena exhaustion requiring ingress pause.
         */
        bool relay_wire_frame(core::TransportHandle const ingress_websocket_instance, core::DecodedDataFrame const &data_frame, MeshRoutingDecision const &relay_decision);

        /**
         * @brief Relay a reassembled remote message into local shared memory for permitted local IPC peers.
         * @param reassembled_message Fully reassembled message with payload storage.
         * @param relay_decision Pre-evaluated downstream routing decision.
         * @param sequence_number Logical sequence number of the original message.
         * @param reliability_mode Delivery reliability mode.
         */
        void relay_reassembled_shared_memory_message(Message const &reassembled_message, MeshRoutingDecision const &relay_decision, uint64_t const sequence_number, ReliabilityMode const reliability_mode);

        /**
         * @brief Record a pending reliable chunk and target peer for deferred retry.
         * @param chunk_descriptor Wire chunk descriptor awaiting delivery.
         * @param connection_websocket_instance Target peer transport handle.
         * @param creation_time Timestamp when deferral occurred.
         */
        void record_or_update_pending_chunk(std::shared_ptr<MessageDescriptor> const &chunk_descriptor, core::TransportHandle const connection_websocket_instance, std::chrono::steady_clock::time_point const creation_time);

        /**
         * @brief Insert or merge a pending reliable relay entry.
         * @param relay Deferred relay entry to track.
         */
        void add_pending_relay(MeshPendingReliableRelay relay);

        /**
         * @brief Remove all pending relay references to a disconnected transport handle or peer identifier.
         * @param websocket_instance Disconnected primary or stream handle.
         * @param active_stream_handles Child stream handles owned by the disconnected peer.
         * @param disconnected_identifier Disconnected remote node identifier.
         */
        void purge_peer_references(core::TransportHandle const websocket_instance, std::vector<core::TransportHandle> const &active_stream_handles, NodeIdentifier const &disconnected_identifier);

        /**
         * @brief Remove a single peer handle from a pending reliable relay after that peer drops the sequence.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Dropped sequence number.
         * @param websocket_instance Peer session transport handle that dropped the sequence.
         */
        void prune_dropped_sequence_peer(NodeIdentifier const &source_identifier, uint64_t const sequence_number, core::TransportHandle const websocket_instance);

        /**
         * @brief Query whether pending reliable relays contain any entry matching a source stream or session.
         * @param stream_handle Transport handle to check.
         * @param session Optional peer session owning child streams.
         * @returns True if at least one pending relay depends on stream_handle or session.
         */
        [[nodiscard]] bool has_pending_relay_for_stream(core::TransportHandle const stream_handle, PeerSession const *const session) const noexcept;

        /**
         * @brief Access mutable list of pending reliable relays.
         * @returns Mutable reference to pending relays vector.
         */
        [[nodiscard]] std::vector<MeshPendingReliableRelay> &pending_reliable_relays() noexcept;

        /**
         * @brief Access read-only list of pending reliable relays.
         * @returns Const reference to pending relays vector.
         */
        [[nodiscard]] std::vector<MeshPendingReliableRelay> const &pending_reliable_relays() const noexcept;

        /**
         * @brief Query cumulative count of messages delivered over shared memory IPC.
         * @returns Total shared memory messages received.
         */
        [[nodiscard]] uint64_t total_shared_memory_messages_received() const noexcept;

        /**
         * @brief Check whether a topic subject is permitted by a peer's outgoing or passing filter rules.
         * @param peer_session Target peer session.
         * @param subject Topic subject string view (may be empty for continuation chunks).
         * @param is_local_origin True for local origin (checks outgoing filter), false for transit (checks passing filter).
         * @returns True if allowed.
         */
        [[nodiscard]] static bool is_subject_allowed_for_peer(PeerSession const &peer_session, std::string_view const subject, bool const is_local_origin) noexcept;

        /**
         * @brief Compute effective per-peer queue limit bounded by configuration and session capacity.
         * @param peer_session Target peer session.
         * @param configuration Active runtime configuration.
         * @returns Effective maximum pending frame count.
         */
        [[nodiscard]] static std::size_t effective_peer_queue_limit(PeerSession const &peer_session, Configuration const &configuration) noexcept;

    private:
        /**
         * @brief Non-owning runtime service bundle.
         */
        TransportServices &m_context;

        /**
         * @brief Non-owning peer session table.
         */
        PeerTable &m_session_store;

        /**
         * @brief Non-owning active reliable sequence cache for replay registration and rollback.
         */
        ActiveSequenceStore &m_active_sequences;

        /**
         * @brief Non-owning transmitter handling shared memory signal dispatch and acknowledgments.
         */
        PeerTransmitter &m_transmitter;

        /**
         * @brief Observer receiving completed inbound shared memory messages.
         */
        InboundMessageReceiver *m_inbound_receiver;

        /**
         * @brief Host notified when oversized frame violations close a socket.
         */
        MeshConnectionHost *m_connection_host;

        /**
         * @brief Deferred reliable relays awaiting downstream queue or shared memory arena capacity.
         */
        std::vector<MeshPendingReliableRelay> m_pending_relays;

        /**
         * @brief Monotonic sequence generator for local broadcasts.
         */
        std::atomic<uint64_t> m_next_sequence_number;

        /**
         * @brief Cumulative shared memory received message counter.
         */
        std::atomic<uint64_t> m_total_shared_memory_messages_received;

        /**
         * @brief Reusable scratch struct populated by evaluate_relay_targets.
         */
        MeshRoutingDecision m_routing_decision_scratch;

        /**
         * @brief Reusable scratch buffer collecting saturated peer handles.
         */
        std::vector<core::TransportHandle> m_saturated_peers_scratch;

        /**
         * @brief Reusable scratch buffer collecting local shared memory peer identifiers.
         */
        std::vector<NodeIdentifier> m_target_shared_memory_peers_scratch;

        /**
         * @brief Evaluate a single peer session against split-horizon routing rules into decision.
         * @param peer_session Candidate session to inspect.
         * @param ingress_endpoint Originating endpoint identifier.
         * @param source_node_identifier Originating binary node identifier.
         * @param effective_subject Topic subject string view.
         * @param decision Routing decision accumulator to update.
         */
        static void evaluate_peer_routing(PeerSession const &peer_session, core::EndpointIdentifier const ingress_endpoint, NodeIdentifier const &source_node_identifier, std::string_view const effective_subject, MeshRoutingDecision &decision) noexcept;

        /**
         * @brief Filter candidate shared memory peer identifiers against live session state, drop history, and filters.
         * @param candidates Candidate node identifiers.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Sequence number.
         * @param subject Topic subject string view.
         * @param is_local_origin True for local broadcast, false for transit relay.
         * @returns Deduplicated list of currently eligible local shared memory peer identifiers.
         */
        [[nodiscard]] std::vector<NodeIdentifier> filter_shared_memory_targets(std::vector<NodeIdentifier> const &candidates, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string_view const subject, bool const is_local_origin) const;

        /**
         * @brief Retry deferred shared memory write for one pending reliable relay entry.
         * @param relay Pending relay entry to service.
         */
        void process_deferred_shared_memory_relay(MeshPendingReliableRelay &relay);

        /**
         * @brief Resume an ingress stream if no remaining pending reliable relays reference it or its parent session.
         * @param source_stream_instance Stream handle to evaluate for resumption.
         */
        void resume_stream_if_unreferenced(core::TransportHandle const source_stream_instance);

        /**
         * @brief Locate an active pending relay entry by source identifier and sequence number.
         * @param source_identifier Originating binary node identifier.
         * @param sequence_number Logical sequence number.
         * @returns Pointer to matching relay entry, or nullptr if not found.
         */
        [[nodiscard]] MeshPendingReliableRelay *find_pending_relay(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept;

        /**
         * @brief Roll back active sequence cache and optional shared memory payload on broadcast failure.
         * @param sequence_number Sequence number to roll back.
         * @param rollback_shared_memory True if a local shared memory payload write must also be rolled back.
         */
        void rollback_broadcast_sequence(uint64_t const sequence_number, bool const rollback_shared_memory) noexcept;

        /**
         * @brief Acknowledge any local shared memory lease held for a peer that rejected, filtered, or dropped a sequence.
         * @param peer_session Target peer session.
         * @param origin_identifier Originating binary node identifier.
         * @param sequence_number Sequence number to acknowledge.
         */
        void release_peer_shared_memory_lease_if_active(PeerSession const &peer_session, NodeIdentifier const &origin_identifier, uint64_t const sequence_number) const noexcept;
    };
} // namespace sss::communication
