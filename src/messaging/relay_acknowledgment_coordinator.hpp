#pragma once

#include "communication/shared_transport_context.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session_store.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Coordinator managing transmission of reliable acknowledgment frames,
     *        retry queues under backpressure, and flow control stream resumption.
     */
    class RelayAcknowledgmentCoordinator
    {
    private:
        /**
         * @brief Reference to shared transport context containing configuration and arena.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Reference to network reactor for stream flow control.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Reference to session store for channel lookups.
         */
        PeerSessionStore &m_session_store;

        /**
         * @brief Shared pointer to preallocated message descriptor pool.
         */
        std::shared_ptr<MessageDescriptorPool> m_descriptor_pool;

        /**
         * @brief Reference to reliable relay tracker storing pending acknowledgments and relays.
         */
        ReliableRelayTracker &m_relay_tracker;

    public:
        /**
         * @brief Construct the acknowledgment coordinator.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param session_store Reference to peer session store.
         * @param descriptor_pool Shared pointer to message descriptor pool.
         * @param relay_tracker Reference to reliable relay tracker.
         */
        explicit RelayAcknowledgmentCoordinator(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, ReliableRelayTracker &relay_tracker);

        /**
         * @brief Destructor.
         */
        ~RelayAcknowledgmentCoordinator() = default;

        RelayAcknowledgmentCoordinator(RelayAcknowledgmentCoordinator const &) = delete;
        RelayAcknowledgmentCoordinator &operator=(RelayAcknowledgmentCoordinator const &) = delete;
        RelayAcknowledgmentCoordinator(RelayAcknowledgmentCoordinator &&) noexcept = delete;
        RelayAcknowledgmentCoordinator &operator=(RelayAcknowledgmentCoordinator &&) noexcept = delete;

        /**
         * @brief Send an acknowledgment frame back to the origin connection.
         * @param websocket_instance Destination connection instance.
         * @param sequence_number Sequence counter to acknowledge.
         * @param origin_identifier Origin node identifier.
         */
        void send_acknowledgment(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier);

        /**
         * @brief Send an acknowledgment frame when the session store lock is already held.
         * @param websocket_instance Destination connection instance.
         * @param sequence_number Sequence counter to acknowledge.
         * @param origin_identifier Origin node identifier.
         */
        void send_acknowledgment_locked(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier);

        /**
         * @brief Retry transmitting any pending acknowledgments queued due to prior backpressure.
         */
        void retry_pending_acknowledgments();

        /**
         * @brief Resume flow-controlled streams when memory saturation drops below configured threshold.
         */
        void resume_flow_controlled_streams();

        /**
         * @brief Resume flow-controlled streams when session store mutex is already held.
         */
        void resume_flow_controlled_streams_locked();
    };
} // namespace sss::communication
