#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <libwebsockets.h>

#include "communication.pb.h"
#include "communication/shared_transport_context.hpp"
#include "messaging/central_registry.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "utility/concurrency.hpp"

namespace sss::communication
{
    /**
     * @brief Coordinator responsible for peer handshake negotiation, collision resolution, and initial synchronization.
     */
    class PeerHandshakeCoordinator
    {
    public:
        /**
         * @brief Callback invoked to send a handshake frame to a connection.
         */
        using HandshakeCallback = std::function<void(struct lws *)>;

        /**
         * @brief Callback invoked when a network connection must be destroyed.
         */
        using ConnectionDestroyCallback = std::function<void(struct lws *)>;

        /**
         * @brief Callback invoked to attach sequence drop notification to a session.
         */
        using DropCallbackAttachment = std::function<void(PeerSession *)>;

        /**
         * @brief Callback invoked to lookup the topic subject for a sequence number.
         */
        using SubjectLookupCallback = std::function<std::optional<std::string>(uint64_t)>;

        /**
         * @brief Construct the peer handshake coordinator.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param session_store Reference to peer session store.
         * @param central_registry Reference to central sequence registry.
         * @param send_handshake_callback Callback to send handshake frames.
         * @param connection_destroy_callback Callback to destroy connections.
         * @param attach_drop_callback Callback to attach drop hooks to sessions.
         * @param lookup_subject_callback Callback to lookup sequence subjects.
         */
        explicit PeerHandshakeCoordinator(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, CentralRegistry &central_registry, HandshakeCallback send_handshake_callback, ConnectionDestroyCallback connection_destroy_callback, DropCallbackAttachment attach_drop_callback, SubjectLookupCallback lookup_subject_callback);

        /**
         * @brief Destructor.
         */
        ~PeerHandshakeCoordinator() = default;

        PeerHandshakeCoordinator(PeerHandshakeCoordinator const &) = delete;
        PeerHandshakeCoordinator &operator=(PeerHandshakeCoordinator const &) = delete;
        PeerHandshakeCoordinator(PeerHandshakeCoordinator &&) noexcept = delete;
        PeerHandshakeCoordinator &operator=(PeerHandshakeCoordinator &&) noexcept = delete;

        /**
         * @brief Process an inbound handshake frame.
         * @param websocket_instance Ingress primary connection instance.
         * @param stream_websocket_instance Ingress child stream connection instance.
         * @param session Pointer to active peer session if already present.
         * @param source_identifier Originating node identifier.
         * @param mesh_frame Decoded mesh frame containing handshake payload.
         * @param wire_bytes_length Total length of the raw wire buffer.
         * @returns True if handshake succeeded or was already complete, false on abort or protocol violation.
         */
        bool handle_handshake(struct lws *websocket_instance, struct lws *stream_websocket_instance, PeerSession *session, NodeIdentifier const &source_identifier, proto::MeshFrame const &mesh_frame, std::size_t const wire_bytes_length);

        /**
         * @brief Disconnect and destroy primary and secondary stream connection instances.
         * @param primary_websocket_instance Primary connection instance pointer.
         * @param secondary_websocket_instance Secondary or child stream connection instance pointer.
         */
        void disconnect_and_destroy_streams(struct lws *primary_websocket_instance, struct lws *secondary_websocket_instance);

        /**
         * @brief Disconnect and destroy primary connection and multiple child stream instances.
         * @param primary_websocket_instance Primary connection instance pointer.
         * @param secondary_websocket_instances List of secondary or child stream connection instance pointers.
         */
        void disconnect_and_destroy_streams(struct lws *primary_websocket_instance, std::vector<struct lws *> const &secondary_websocket_instances);

    private:
        /**
         * @brief Synchronize existing active full messages to newly established peer session.
         * @param session Pointer to established peer session.
         * @param source_identifier Remote peer node identifier.
         */
        void synchronize_active_sequences(PeerSession *session, NodeIdentifier const &source_identifier);

        /**
         * @brief Reference to shared transport context.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Reference to network reactor.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Reference to peer session store.
         */
        PeerSessionStore &m_session_store;

        /**
         * @brief Reference to central sequence registry.
         */
        CentralRegistry &m_central_registry;

        /**
         * @brief Callback invoked to transmit handshake frame.
         */
        HandshakeCallback m_send_handshake_callback;

        /**
         * @brief Callback invoked when connection must be destroyed.
         */
        ConnectionDestroyCallback m_connection_destroy_callback;

        /**
         * @brief Callback invoked to attach sequence drop hook to peer session.
         */
        DropCallbackAttachment m_attach_drop_callback;

        /**
         * @brief Callback invoked to lookup message subject by sequence.
         */
        SubjectLookupCallback m_lookup_subject_callback;
    };
} // namespace sss::communication
