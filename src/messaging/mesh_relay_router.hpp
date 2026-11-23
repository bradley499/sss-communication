#pragma once

#include "communication/peer_endpoint.hpp"
#include "communication/shared_transport_context.hpp"
#include "memory/multi_producer_multi_consumer_queue.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/reassembly_manager.hpp"
#include "messaging/relay_acknowledgment_coordinator.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/endpoint_identifier.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"

#include "communication.pb.h"

#include <atomic>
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
     * @brief Evaluated relay target decision.
     */
    struct MeshRelayDecision
    {
        /**
         * @brief Resolved topic subject string.
         */
        std::string relay_subject{};

        /**
         * @brief Whether shared memory transport is supported on this node.
         */
        bool can_support_shared_memory{false};

        /**
         * @brief Whether any co-located local shared memory peers are targeted.
         */
        bool has_local_shared_memory_peers{false};

        /**
         * @brief Destination node identifiers for co-located shared memory peers.
         */
        std::vector<NodeIdentifier> target_local_shared_memory_peers{};

        /**
         * @brief Whether any remote network peers are targeted.
         */
        bool has_remote_peers{false};

        /**
         * @brief Destination endpoint identifiers for remote network peers.
         */
        std::vector<EndpointIdentifier> remote_endpoint_targets{};
    };

    /**
     * @brief Mesh relay router managing multi-hop forwarding, zero-copy shared memory shortcuts,
     *        acknowledgments, and reliable retransmissions.
     */
    class MeshRelayRouter
    {
    public:
        /**
         * @brief Callback invoked when a fully assembled inbound message is ready.
         */
        using InboundMessageSink = std::function<void(Message, struct lws *)>;

        /**
         * @brief Callback invoked to service the shared outbound queue.
         */
        using OutboundServiceCallback = std::function<void()>;

        /**
         * @brief Callback invoked to notify that a network connection was destroyed or terminated.
         */
        using ConnectionDestroyCallback = std::function<void(struct lws *)>;

        /**
         * @brief Callback invoked to lookup the topic subject for an inbound sequence.
         */
        using InboundSubjectLookup = std::function<std::optional<std::string>(NodeIdentifier const &, uint64_t)>;

        /**
         * @brief Construct the mesh relay router.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param session_store Reference to peer session store.
         * @param descriptor_pool Shared pointer to message descriptor pool.
         * @param outbound_queue Reference to shared outbound message queue.
         * @param service_outbound_queue_callback Callback to service the outbound queue.
         * @param message_sink Callback receiving completed inbound messages.
         * @param connection_destroy_callback Callback to destroy connections violating limits.
         * @param inbound_subject_lookup Optional callback to lookup stored inbound subject.
         */
        explicit MeshRelayRouter(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue, OutboundServiceCallback service_outbound_queue_callback, InboundMessageSink message_sink, ConnectionDestroyCallback connection_destroy_callback, InboundSubjectLookup inbound_subject_lookup = nullptr);

        /**
         * @brief Destructor.
         */
        ~MeshRelayRouter() = default;

        MeshRelayRouter(MeshRelayRouter const &) = delete;
        MeshRelayRouter &operator=(MeshRelayRouter const &) = delete;
        MeshRelayRouter(MeshRelayRouter &&) noexcept = delete;
        MeshRelayRouter &operator=(MeshRelayRouter &&) noexcept = delete;

        /**
         * @brief Evaluate which peers should receive a relayed message.
         * @param ingress_endpoint Strongly-typed endpoint identifier where the frame arrived.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Sequence number of the message.
         * @param subject Topic subject string.
         * @returns Evaluated relay decision containing target peers and shared memory flags.
         */
        [[nodiscard]] MeshRelayDecision evaluate_relay_targets(EndpointIdentifier const ingress_endpoint, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject);

        /**
         * @brief Evaluate which peers should receive a relayed message.
         * @param ingress_websocket_instance Connection instance where the frame arrived.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Sequence number of the message.
         * @param subject Topic subject string.
         * @returns Evaluated relay decision containing target peers and shared memory flags.
         */
        [[nodiscard]] MeshRelayDecision evaluate_relay_targets(struct lws *ingress_websocket_instance, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject);

        /**
         * @brief Process an inbound shared memory notification frame.
         * @param websocket_instance Ingress connection instance.
         * @param session Pointer to active peer session.
         * @param frame Parsed mesh frame header.
         * @param data_frame Parsed data frame descriptor.
         * @param stream_websocket_instance Ingress stream connection instance.
         * @param relay_decision Pre-evaluated relay decision.
         * @returns True if frame was processed successfully.
         */
        bool handle_shared_memory_frame(struct lws *websocket_instance, PeerSession *session, proto::MeshFrame const &frame, proto::DataFrame const &data_frame, struct lws *stream_websocket_instance, MeshRelayDecision const &relay_decision);

        /**
         * @brief Relay a raw wire chunk frame across downstream mesh peers.
         * @param ingress_websocket_instance Ingress connection instance.
         * @param frame Parsed mesh frame header.
         * @param data_frame Parsed data frame descriptor.
         * @param raw_wire_bytes Full wire buffer including length prefix.
         * @param wire_bytes_length Total length of wire buffer.
         * @param bytes_consumed Length of varint length prefix.
         * @param relay_decision Pre-evaluated relay decision.
         * @returns True if frame was relayed successfully.
         */
        bool relay_wire_frame(struct lws *ingress_websocket_instance, proto::MeshFrame const &frame, proto::DataFrame const &data_frame, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const bytes_consumed, MeshRelayDecision const &relay_decision);

        /**
         * @brief Relay a reassembled message to local shared memory peers.
         * @param reassembled_message Completed reassembled message.
         * @param relay_decision Pre-evaluated relay decision.
         * @param sequence_number Logical sequence number of the message.
         * @param reliability_mode Transmission reliability mode of the message.
         */
        void relay_reassembled_shared_memory_message(Message const &reassembled_message, MeshRelayDecision const &relay_decision, uint64_t const sequence_number = 1, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE);

        /**
         * @brief Drain pending reliable relays and retransmit chunks to unblocked peers.
         */
        void drain_pending_reliable_relays();

        /**
         * @brief Evict expired pending reliable relays that exceeded timeout threshold.
         * @param current_time Reference monotonic timestamp point.
         */
        void evict_stale_relays(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Resume ingress streams previously paused under flow control.
         */
        void resume_flow_controlled_streams();

        /**
         * @brief Send an acknowledgment frame to confirm receipt of a reliable message.
         * @param websocket_instance Destination connection instance.
         * @param sequence_number Sequence number to acknowledge.
         * @param origin_identifier Origin node identifier.
         */
        void send_acknowledgment(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier);

        /**
         * @brief Retry pending acknowledgments that were blocked under backpressure.
         */
        void retry_pending_acknowledgments();

        /**
         * @brief Create a shared memory descriptor for zero-copy local notification.
         * @param sequence_number Logical sequence number.
         * @param shared_memory_offset Byte offset into the shared memory arena.
         * @param payload_length Byte length of the message payload.
         * @param subject Topic subject string.
         * @param timestamp_milliseconds Unix timestamp in milliseconds.
         * @param source_identifier Originating node identifier.
         * @param reliability_mode Reliability transmission mode.
         * @param filter Target delivery filter.
         * @returns Shared pointer to newly constructed message descriptor.
         */
        std::shared_ptr<MessageDescriptor> create_shared_memory_descriptor(uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string const &subject, int64_t const timestamp_milliseconds, NodeIdentifier const &source_identifier = NodeIdentifier{}, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE, MessageDescriptor::TargetFilter const filter = MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);

        /**
         * @brief Access the reliable relay tracker.
         * @returns Reference to reliable relay tracker.
         */
        [[nodiscard]] ReliableRelayTracker &relay_tracker() noexcept;

        /**
         * @brief Access pending reliable relays vector.
         * @returns Reference to pending reliable relays.
         */
        [[nodiscard]] std::vector<MeshPendingReliableRelay> &pending_reliable_relays() noexcept;

        /**
         * @brief Access constant pending reliable relays vector.
         * @returns Constant reference to pending reliable relays.
         */
        [[nodiscard]] std::vector<MeshPendingReliableRelay> const &pending_reliable_relays() const noexcept;

        /**
         * @brief Access pending acknowledgments vector.
         * @returns Reference to pending acknowledgments.
         */
        [[nodiscard]] std::vector<MeshPendingAcknowledgment> &pending_acknowledgments() noexcept;

        /**
         * @brief Total count of shared memory messages received.
         * @returns Total count.
         */
        [[nodiscard]] uint64_t total_shared_memory_messages_received() const noexcept;

        /**
         * @brief Set or update inbound subject lookup callback.
         * @param lookup Subject lookup callback function.
         */
        void set_inbound_subject_lookup(InboundSubjectLookup lookup) noexcept;

    private:
        /**
         * @brief Resume ingress streams when the session store lock is already held.
         */
        void resume_flow_controlled_streams_locked();

        /**
         * @brief Send an acknowledgment frame when the session store lock is already held.
         * @param websocket_instance Destination connection instance.
         * @param sequence_number Sequence number to acknowledge.
         * @param origin_identifier Origin node identifier.
         */
        void send_acknowledgment_locked(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier);

        /**
         * @brief Reference to the shared transport context containing configuration and arena.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Reference to the network reactor driving event dispatch and transport.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Reference to the session store tracking peer states.
         */
        PeerSessionStore &m_session_store;

        /**
         * @brief Callback function used to query the topic subject of a reassembled message.
         */
        InboundSubjectLookup m_inbound_subject_lookup;

        /**
         * @brief Shared pointer to the preallocated message descriptor pool.
         */
        std::shared_ptr<MessageDescriptorPool> m_descriptor_pool;

        /**
         * @brief Reference to the lock-free outbound descriptor queue.
         */
        MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &m_outbound_queue;

        /**
         * @brief Callback function invoked to trigger transmission processing on the outbound queue.
         */
        OutboundServiceCallback m_service_outbound_queue_callback;

        /**
         * @brief Callback function delivering assembled inbound messages to the upper application layer.
         */
        InboundMessageSink m_message_sink;

        /**
         * @brief Callback function invoked when an active connection is closed or terminated.
         */
        ConnectionDestroyCallback m_connection_destroy_callback;

        /**
         * @brief Tracker managing inflight reliable relays awaiting peer acknowledgments.
         */
        ReliableRelayTracker m_relay_tracker;

        /**
         * @brief Coordinator dispatching and retrying reliable acknowledgment frames.
         */
        RelayAcknowledgmentCoordinator m_acknowledgment_coordinator;

        /**
         * @brief Queue managing deferred reliable relays under backpressure.
         */
        MeshDeferredRelayQueue m_deferred_relay_queue;

        /**
         * @brief Dedicated handler managing shared memory frame routing, leasing, and loopback.
         */
        MeshSharedMemoryRelayHandler m_shared_memory_relay_handler;
    };
} // namespace sss::communication
