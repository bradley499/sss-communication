#pragma once

#include "messaging/message_descriptor.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"

#include <cstddef>
#include <functional>
#include <memory>

namespace sss::communication
{
    /**
     * @brief Dedicated transmitter managing wire chunk serialization and transmission loop progression.
     */
    class OutboundWireTransmitter
    {
    private:
        /**
         * @brief Non-owning reference to network reactor managing socket writes.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Non-owning reference to peer session store.
         */
        PeerSessionStore &m_session_store;

        /**
         * @brief Optional callback invoked when a primary connection must be destroyed on error.
         */
        std::function<void(struct lws *)> m_connection_destroy_callback;

    public:
        /**
         * @brief Construct an outbound wire transmitter.
         * @param reactor Network reactor reference.
         * @param session_store Peer session store reference.
         * @param connection_destroy_callback Callback to destroy disconnected sessions.
         */
        explicit OutboundWireTransmitter(NetworkReactor &reactor, PeerSessionStore &session_store, std::function<void(struct lws *)> connection_destroy_callback = nullptr);

        /**
         * @brief Destructor.
         */
        ~OutboundWireTransmitter() = default;

        OutboundWireTransmitter(OutboundWireTransmitter const &) = delete;
        OutboundWireTransmitter &operator=(OutboundWireTransmitter const &) = delete;
        OutboundWireTransmitter(OutboundWireTransmitter &&) = delete;
        OutboundWireTransmitter &operator=(OutboundWireTransmitter &&) = delete;

        /**
         * @brief Pump queued wire chunks out to the network socket when socket is writable.
         * @param websocket_instance Connection handle or stream handle notified by reactor.
         */
        void pump_peer_transmission(struct lws *websocket_instance);
    };
} // namespace sss::communication
