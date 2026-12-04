#pragma once

#include <sss/communication/communication.hpp>

#include "common/message_descriptor.hpp"
#include "common/peer_endpoint.hpp"
#include "common/peer_limit.hpp"
#include "context/transport_services.hpp"
#include "mesh/active_sequence_store.hpp"
#include "mesh/mesh_connection_host.hpp"
#include "mesh/mesh_router.hpp"
#include "mesh/peer_transmitter.hpp"
#include "network/peer_sequence_drop_observer.hpp"
#include "network/peer_session.hpp"
#include "network/peer_table.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Session manager controlling peer connection lifecycles, handshakes, reconnects, and active sequence synchronization.
     */
    class MeshSessionManager
    {
    public:
        /**
         * @brief Construct the mesh session manager.
         * @param context Non-owning runtime service bundle.
         * @param session_store Non-owning peer session table.
         * @param active_sequences Non-owning active reliable sequence store for replay sync.
         * @param transmitter Non-owning peer transmitter for SHM signal sync and ACK cleanup.
         * @param router Non-owning mesh router used for relay teardown pruning and routing helpers.
         * @param connection_host Host notified when transport sockets must be torn down.
         * @param drop_observer Observer notified when a session drops or evicts a sequence.
         */
        explicit MeshSessionManager(TransportServices &context, PeerTable &session_store, ActiveSequenceStore &active_sequences, PeerTransmitter &transmitter, MeshRouter &router, MeshConnectionHost *const connection_host, PeerSequenceDropObserver *const drop_observer);

        /**
         * @brief Destructor.
         */
        ~MeshSessionManager() = default;

        MeshSessionManager(MeshSessionManager const &) = delete;
        MeshSessionManager &operator=(MeshSessionManager const &) = delete;
        MeshSessionManager(MeshSessionManager &&) = delete;
        MeshSessionManager &operator=(MeshSessionManager &&) = delete;

        /**
         * @brief Register an accepted or outbound established transport connection and send initial handshake.
         * @param websocket_instance Primary or child stream transport handle.
         */
        void on_connection_established(core::TransportHandle const websocket_instance);

        /**
         * @brief Tear down session state, leases, cooldowns, and pending relays for a destroyed connection.
         * @param websocket_instance Disconnected primary or child stream handle.
         * @param active_child_streams Child stream handles previously associated with the session.
         */
        void on_connection_destroyed(core::TransportHandle const websocket_instance, std::vector<core::TransportHandle> const &active_child_streams);

        /**
         * @brief Initiate an outbound connection to a configured peer endpoint.
         * @param peer_endpoint Destination peer endpoint descriptor.
         */
        void connect_to_peer(PeerEndpoint const &peer_endpoint);

        /**
         * @brief Close a peer connection and any open child streams.
         * @param websocket_instance Primary transport handle of the peer.
         */
        void disconnect_peer(core::TransportHandle const websocket_instance);

        /**
         * @brief Record a reconnect backoff timestamp for peer_address.
         * @param peer_address Peer address string (host:port).
         * @param cooldown_time Timestamp of failed dial or disconnect.
         */
        void record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const cooldown_time);

        /**
         * @brief Send or request write for an outbound handshake frame on websocket_instance.
         * @param websocket_instance Target connection handle.
         */
        void send_handshake(core::TransportHandle const websocket_instance);

        /**
         * @brief Dial any disconnected configured peers whose reconnect cooldown has elapsed.
         * @param current_time Current monotonic timestamp.
         */
        void service_peer_reconnections(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Retransmit handshakes for outbound sessions awaiting completion.
         * @param current_time Current monotonic timestamp.
         */
        void service_handshake_retransmissions(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Ensure an inbound PeerSession exists for a newly arriving transport handle.
         * @param session_websocket_instance Primary WebSocket or WebTransport session handle.
         * @returns Pointer to existing or newly inserted PeerSession.
         */
        [[nodiscard]] PeerSession *ensure_inbound_session(core::TransportHandle const session_websocket_instance);

        /**
         * @brief Process a decoded handshake control frame, resolving collisions, filters, SHM capability, and replay sync.
         * @param websocket_instance Primary transport handle of the ingress session.
         * @param stream_websocket_instance Child stream transport handle if applicable.
         * @param session Existing peer session pointer if already registered.
         * @param handshake_frame Decoded handshake metadata.
         * @returns True if session remains valid, false on collision teardown or protocol violation.
         */
        bool handle_handshake(core::TransportHandle const websocket_instance, core::TransportHandle const stream_websocket_instance, PeerSession *const session, core::DecodedHandshakeFrame const &handshake_frame);

        /**
         * @brief Disconnect and notify host teardown for primary and single optional child stream handles.
         * @param primary_websocket_instance Primary connection handle.
         * @param secondary_websocket_instance Optional child stream handle.
         */
        void disconnect_and_destroy_streams(core::TransportHandle const primary_websocket_instance, core::TransportHandle const secondary_websocket_instance);

        /**
         * @brief Disconnect and notify host teardown for primary and multiple child stream handles.
         * @param primary_websocket_instance Primary connection handle.
         * @param secondary_websocket_instances List of child stream handles.
         */
        void disconnect_and_destroy_streams(core::TransportHandle const primary_websocket_instance, std::vector<core::TransportHandle> const &secondary_websocket_instances);

        /**
         * @brief Replay recent complete active sequences onto a newly verified peer session.
         * @param session Verified peer session.
         * @param source_identifier Remote node binary identifier.
         */
        void synchronize_active_sequences(PeerSession *const session, NodeIdentifier const &source_identifier);

        /**
         * @brief Access mutable peer session table.
         * @returns Reference to PeerTable.
         */
        [[nodiscard]] PeerTable &session_store() noexcept;

        /**
         * @brief Access read-only peer session table.
         * @returns Const reference to PeerTable.
         */
        [[nodiscard]] PeerTable const &session_store() const noexcept;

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
         * @brief Non-owning active reliable sequence store used for replay sync.
         */
        ActiveSequenceStore &m_active_sequences;

        /**
         * @brief Non-owning peer transmitter used for SHM sync and acknowledgment pruning.
         */
        PeerTransmitter &m_transmitter;

        /**
         * @brief Non-owning mesh router used for relay cleanup and filter helpers.
         */
        MeshRouter &m_router;

        /**
         * @brief Non-owning host notified of socket teardown events.
         */
        MeshConnectionHost *m_connection_host;

        /**
         * @brief Non-owning observer attached to created PeerSession instances.
         */
        PeerSequenceDropObserver *m_drop_observer;

        /**
         * @brief Cached hostname-to-IPv4 resolutions for known peer endpoints.
         */
        std::unordered_map<std::string, std::string> m_resolved_peer_addresses;

        /**
         * @brief Enqueue a fresh handshake frame on target_session and request write readiness.
         * @param websocket_instance Target connection handle.
         */
        void send_handshake_internal(core::TransportHandle const websocket_instance);

        /**
         * @brief Resolve and cache the target IPv4 address for a configured peer endpoint.
         * @param peer_endpoint Configured endpoint descriptor.
         * @returns Resolved IPv4 string or original hostname on fallback.
         */
        [[nodiscard]] std::string resolve_peer_target_ip(PeerEndpoint const &peer_endpoint);
    };
} // namespace sss::communication
