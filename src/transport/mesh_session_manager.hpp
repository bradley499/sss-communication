#pragma once

#include <sss/communication/communication.hpp>

#include "communication/peer_endpoint.hpp"
#include "communication/peer_limit.hpp"
#include "communication/shared_transport_context.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Session manager controlling peer connection lifecycles, handshakes, reconnects, and routing targets.
     */
    class MeshSessionManager
    {
    public:
        /**
         * @brief Callback invoked when a connection is destroyed to notify inbound and outbound pipelines.
         */
        using DisconnectNotification = std::function<void(struct lws *, NodeIdentifier const &)>;

        /**
         * @brief Callback invoked when a packet sequence is dropped by a saturated session.
         */
        using SequenceDropNotification = std::function<void(NodeIdentifier const &, uint64_t)>;

        /**
         * @brief Construct the mesh session manager.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param descriptor_pool Shared pointer to message descriptor pool.
         */
        explicit MeshSessionManager(SharedTransportContext &context, NetworkReactor &reactor, std::shared_ptr<MessageDescriptorPool> descriptor_pool);

        /**
         * @brief Destructor releasing active sessions and buffers.
         */
        ~MeshSessionManager() = default;

        MeshSessionManager(MeshSessionManager const &) = delete;
        MeshSessionManager &operator=(MeshSessionManager const &) = delete;
        MeshSessionManager(MeshSessionManager &&) noexcept = delete;
        MeshSessionManager &operator=(MeshSessionManager &&) noexcept = delete;

        /**
         * @brief Invoked when a network connection is established.
         * @param websocket_instance Pointer to the connection instance.
         */
        void on_connection_established(struct lws *websocket_instance);

        /**
         * @brief Invoked when a network connection is closed or destroyed.
         * @param websocket_instance Pointer to the connection instance.
         * @param disconnect_notification Callback to notify pipelines of peer disconnection.
         */
        void on_connection_destroyed(struct lws *websocket_instance, DisconnectNotification const &disconnect_notification);

        /**
         * @brief Initiate a connection to a known peer endpoint.
         * @param peer_endpoint Destination peer endpoint descriptor.
         */
        void connect_to_peer(PeerEndpoint const &peer_endpoint);

        /**
         * @brief Disconnect and tear down a peer connection.
         * @param websocket_instance Pointer to the connection instance.
         */
        void disconnect_peer(struct lws *websocket_instance);

        /**
         * @brief Record reconnection cooldown timestamp for a disconnected peer address.
         * @param peer_address Peer address string.
         * @param cooldown_time Cooldown timestamp.
         */
        void record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const cooldown_time);

        /**
         * @brief Send handshake frame to initiate peer identity negotiation.
         * @param websocket_instance Destination connection instance.
         */
        void send_handshake(struct lws *websocket_instance);

        /**
         * @brief Service automatic peer reconnection timers for disconnected known peers.
         * @param current_time Current monotonic timestamp.
         */
        void service_peer_reconnections(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Retransmit handshakes for unverified peer connections.
         * @param current_time Current monotonic timestamp.
         */
        void service_handshake_retransmissions(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Attach drop callback to a peer session for drop counting and tracking.
         * @param session Pointer to target peer session.
         * @param drop_notification Callback invoked when a sequence is dropped.
         */
        void attach_session_drop_callback(PeerSession *session, SequenceDropNotification const &drop_notification);

        /**
         * @brief Access internal peer session store.
         * @returns Reference to peer session store.
         */
        [[nodiscard]] PeerSessionStore &session_store() noexcept;

        /**
         * @brief Access constant internal peer session store.
         * @returns Constant reference to peer session store.
         */
        [[nodiscard]] PeerSessionStore const &session_store() const noexcept;

    private:
        /**
         * @brief Reference to the shared transport context.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Reference to the network reactor.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Shared pointer to the message descriptor pool.
         */
        std::shared_ptr<MessageDescriptorPool> m_descriptor_pool;

        /**
         * @brief Peer session store tracking active sessions.
         */
        PeerSessionStore m_session_store;

        /**
         * @brief Resolve current network address of a peer endpoint dynamically.
         * @param peer_endpoint Peer endpoint descriptor.
         * @returns Canonical IPv4 address string.
         */
        [[nodiscard]] std::string resolve_peer_target_ip(PeerEndpoint const &peer_endpoint);

        /**
         * @brief Map of peer hostnames to dynamically resolved IPv4 addresses.
         */
        std::unordered_map<std::string, std::string> m_resolved_peer_addresses;

        /**
         * @brief Send handshake frame when session store mutex is already held.
         * @param websocket_instance Target connection instance.
         */
        void send_handshake_locked(struct lws *websocket_instance);
    };
} // namespace sss::communication
