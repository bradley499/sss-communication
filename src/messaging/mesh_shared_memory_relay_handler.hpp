#pragma once

#include <sss/communication/communication.hpp>

#include "communication/shared_transport_context.hpp"
#include "memory/multi_producer_multi_consumer_queue.hpp"
#include "messaging/mesh_routing_policy.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"

#include "communication.pb.h"

#include <atomic>
#include <functional>
#include <memory>
#include <string>

namespace sss::communication
{
    struct MeshRelayDecision;

    /**
     * @brief Dedicated handler managing shared memory frame routing, leasing, descriptor creation, and loopback delivery.
     */
    class MeshSharedMemoryRelayHandler
    {
    private:
        /**
         * @brief Non-owning reference to shared transport context.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Non-owning reference to network reactor.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Non-owning reference to peer session store.
         */
        PeerSessionStore &m_session_store;

        /**
         * @brief Shared pointer to message descriptor pool.
         */
        std::shared_ptr<MessageDescriptorPool> m_descriptor_pool;

        /**
         * @brief Reference to shared outbound queue.
         */
        MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &m_outbound_queue;

        /**
         * @brief Reference to reliable relay tracker.
         */
        ReliableRelayTracker &m_relay_tracker;

        /**
         * @brief Callback invoked to service the outbound queue.
         */
        std::function<void()> m_service_outbound_queue_callback;

        /**
         * @brief Callback receiving fully reassembled inbound messages.
         */
        std::function<void(Message, struct lws *)> m_message_sink;

        /**
         * @brief Callback invoked to destroy connections on limit violation.
         */
        std::function<void(struct lws *)> m_connection_destroy_callback;

        /**
         * @brief Callback invoked to send an acknowledgment frame.
         */
        std::function<void(struct lws *, uint64_t const, NodeIdentifier const &)> m_send_acknowledgment_callback;

        /**
         * @brief Atomic counter recording count of messages received via shared memory.
         */
        std::atomic<uint64_t> m_total_shared_memory_messages_received;

    public:
        /**
         * @brief Construct the shared memory relay handler.
         * @param context Shared transport context holding configuration, arena, and shared memory manager.
         * @param reactor Network reactor managing connection wakeups and callbacks.
         * @param session_store Registry of active peer sessions.
         * @param descriptor_pool Object pool for outbound message descriptors.
         * @param outbound_queue Lock-free queue for outbound message dispatch.
         * @param relay_tracker Tracker for pending reliable relays awaiting acknowledgment.
         * @param service_outbound_queue_callback Callback invoked to flush the outbound queue.
         * @param message_sink Callback invoked to stage completed inbound messages for application delivery.
         * @param connection_destroy_callback Callback invoked to tear down failed peer connections.
         * @param send_acknowledgment_callback Callback invoked to transmit shared memory read acknowledgments.
         */
        explicit MeshSharedMemoryRelayHandler(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue, ReliableRelayTracker &relay_tracker, std::function<void()> service_outbound_queue_callback, std::function<void(Message, struct lws *)> message_sink, std::function<void(struct lws *)> connection_destroy_callback, std::function<void(struct lws *, uint64_t const, NodeIdentifier const &)> send_acknowledgment_callback);

        /**
         * @brief Destructor.
         */
        ~MeshSharedMemoryRelayHandler() = default;

        MeshSharedMemoryRelayHandler(MeshSharedMemoryRelayHandler const &) = delete;
        MeshSharedMemoryRelayHandler &operator=(MeshSharedMemoryRelayHandler const &) = delete;
        MeshSharedMemoryRelayHandler(MeshSharedMemoryRelayHandler &&) = delete;
        MeshSharedMemoryRelayHandler &operator=(MeshSharedMemoryRelayHandler &&) = delete;

        /**
         * @brief Process an inbound shared memory notification frame.
         * @param websocket_instance Parent WebSocket connection instance of the sender.
         * @param session Peer session pointer for the sender.
         * @param frame Parsed outer mesh frame envelope.
         * @param data_frame Parsed inner data frame containing shared memory coordinates.
         * @param stream_websocket_instance Child stream WebSocket handle, or parent handle if unstreamed.
         * @param relay_decision Pre-evaluated split-horizon relay routing decision.
         * @returns True if processing succeeded without terminating the session, false otherwise.
         */
        bool handle_shared_memory_frame(struct lws *websocket_instance, PeerSession *session, proto::MeshFrame const &frame, proto::DataFrame const &data_frame, struct lws *stream_websocket_instance, MeshRelayDecision const &relay_decision);

        /**
         * @brief Relay a reassembled message to local shared memory peers.
         * @param reassembled_message Complete logical message staged from wire chunks.
         * @param relay_decision Pre-evaluated split-horizon relay routing decision.
         * @param sequence_number Logical sequence number assigned for local shared memory leases.
         * @param reliability_mode Delivery reliability mode requested for the relayed message.
         */
        void relay_reassembled_shared_memory_message(Message const &reassembled_message, MeshRelayDecision const &relay_decision, uint64_t const sequence_number = 1, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE);

        /**
         * @brief Create a shared memory descriptor for zero-copy local notification.
         * @param sequence_number Logical sequence number assigned to the payload lease.
         * @param shared_memory_offset Byte offset into the local shared memory segment.
         * @param payload_length Length of the payload in bytes.
         * @param subject Topic subject string of the message.
         * @param timestamp_milliseconds Message creation timestamp in milliseconds.
         * @param source_identifier Originating node identifier, or empty for the local node.
         * @param reliability_mode Delivery reliability mode for the descriptor.
         * @param filter Target peer selection filter for outbound dispatch.
         * @returns Shared pointer to the populated message descriptor, or nullptr on allocation failure.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> create_shared_memory_descriptor(uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string const &subject, int64_t const timestamp_milliseconds, NodeIdentifier const &source_identifier = NodeIdentifier{}, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE, MessageDescriptor::TargetFilter const filter = MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);

        /**
         * @brief Query count of messages received via shared memory.
         * @returns Total number of messages received through shared memory notifications.
         */
        [[nodiscard]] uint64_t total_shared_memory_messages_received() const noexcept;
    };
} // namespace sss::communication
