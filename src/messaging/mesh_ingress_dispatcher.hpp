#pragma once

#include "communication/shared_transport_context.hpp"
#include "messaging/central_registry.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "messaging/reassembly_manager.hpp"
#include "messaging/sequence_cache_table.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/stream_frame_decoder.hpp"

#include "communication.pb.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

struct lws;

namespace sss::communication
{
    /**
     * @brief Ingress dispatcher managing wire frame decoding, protocol handshake validation,
     *        sequence deduplication, fragment reassembly handoff, and sink dispatch.
     */
    class MeshIngressDispatcher
    {
    public:
        /**
         * @brief Callback invoked when a fully assembled inbound message is ready.
         */
        using InboundMessageSink = std::function<void(Message, struct lws *)>;

        /**
         * @brief Callback invoked to send a handshake to a peer connection.
         */
        using HandshakeCallback = std::function<void(struct lws *)>;

        /**
         * @brief Callback invoked to destroy or terminate a connection.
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
         * @brief Callback invoked to check whether inbound backpressure queue has capacity for messages.
         */
        using InboundCapacityQuery = std::function<bool()>;

        /**
         * @brief Construct the mesh ingress dispatcher.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param session_store Reference to peer session store.
         * @param stream_frame_decoder Reference to stream frame decoder.
         * @param central_registry Reference to central sequence registry.
         * @param drop_table Reference to sequence drop table.
         * @param deduplication_cache Reference to deduplication cache.
         * @param reassembly_manager Reference to fragment reassembly manager.
         * @param relay_router Reference to mesh relay router.
         * @param message_sink Callback receiving completed inbound messages.
         * @param send_handshake_callback Callback to send handshakes.
         * @param connection_destroy_callback Callback to destroy violating connections.
         * @param attach_drop_callback Callback to attach sequence drop handling to sessions.
         * @param lookup_subject_callback Callback to lookup sequence subjects.
         * @param capacity_query Callback to check inbound message queue capacity.
         */
        explicit MeshIngressDispatcher(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, StreamFrameDecoder &stream_frame_decoder, CentralRegistry &central_registry, SequenceCacheTable &drop_table, SequenceCacheTable &deduplication_cache, ReassemblyManager &reassembly_manager, MeshRelayRouter &relay_router, InboundMessageSink message_sink, HandshakeCallback send_handshake_callback, ConnectionDestroyCallback connection_destroy_callback, DropCallbackAttachment attach_drop_callback, SubjectLookupCallback lookup_subject_callback, InboundCapacityQuery capacity_query = nullptr);

        /**
         * @brief Destructor.
         */
        ~MeshIngressDispatcher() = default;

        MeshIngressDispatcher(MeshIngressDispatcher const &) = delete;
        MeshIngressDispatcher &operator=(MeshIngressDispatcher const &) = delete;
        MeshIngressDispatcher(MeshIngressDispatcher &&) noexcept = delete;
        MeshIngressDispatcher &operator=(MeshIngressDispatcher &&) noexcept = delete;

        /**
         * @brief Process an inbound payload of bytes from a network connection.
         * @param websocket_instance Ingress connection instance.
         * @param inbound_payload Pointer to binary data buffer.
         * @param payload_length Byte length of data buffer.
         */
        void handle_incoming_payload(struct lws *websocket_instance, uint8_t const *inbound_payload, std::size_t const payload_length);

        /**
         * @brief Process a single decoded wire frame.
         * @param websocket_instance Ingress primary connection instance.
         * @param session Pointer to active peer session.
         * @param raw_frame_bytes Raw protobuf frame bytes.
         * @param frame_length Length of raw protobuf frame bytes.
         * @param raw_wire_bytes Full wire buffer including length prefix.
         * @param wire_bytes_length Total length of wire buffer.
         * @param bytes_consumed Length of varint length prefix.
         * @param stream_websocket_instance Ingress child stream connection instance.
         * @param completed_messages_to_deliver Output vector receiving assembled messages for sink dispatch.
         * @returns True if frame was processed successfully, false on protocol violation.
         */
        bool process_incoming_frame(struct lws *websocket_instance, PeerSession *session, uint8_t const *raw_frame_bytes, std::size_t const frame_length, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const bytes_consumed, struct lws *stream_websocket_instance, std::vector<std::pair<Message, struct lws *>> &completed_messages_to_deliver);

        /**
         * @brief Process a single decoded wire frame and deliver any assembled messages to the sink.
         * @param websocket_instance Ingress primary connection instance.
         * @param session Pointer to active peer session.
         * @param raw_frame_bytes Raw protobuf frame bytes.
         * @param frame_length Length of raw protobuf frame bytes.
         * @param raw_wire_bytes Full wire buffer including length prefix.
         * @param wire_bytes_length Total length of wire buffer.
         * @param bytes_consumed Length of varint length prefix.
         * @param stream_websocket_instance Ingress child stream connection instance.
         * @returns True if frame was processed successfully, false on protocol violation.
         */
        bool process_incoming_frame(struct lws *websocket_instance, PeerSession *session, uint8_t const *raw_frame_bytes, std::size_t const frame_length, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const bytes_consumed, struct lws *stream_websocket_instance);

        /**
         * @brief Disconnect and destroy primary and secondary stream connection instances.
         * @param primary_websocket_instance Primary connection instance pointer.
         * @param secondary_websocket_instance Secondary or child stream connection instance pointer.
         */
        void disconnect_and_destroy_streams(struct lws *primary_websocket_instance, struct lws *secondary_websocket_instance);

        /**
         * @brief Check whether strict passing filter applies to the specified subject.
         * @param subject Topic subject string.
         * @returns True if strict passing applies.
         */
        [[nodiscard]] bool is_strict_passing_active(std::string const &subject) const;

    private:
        /**
         * @brief Check whether strict passing filter applies when session mutex is already held.
         * @param subject Topic subject string.
         * @returns True if strict passing applies.
         */
        [[nodiscard]] bool is_strict_passing_active_locked(std::string const &subject) const;

        /**
         * @brief Reference to the shared transport context.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Reference to the network reactor.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Reference to the peer session store.
         */
        PeerSessionStore &m_session_store;

        /**
         * @brief Reference to the stream frame decoder.
         */
        StreamFrameDecoder &m_stream_frame_decoder;

        /**
         * @brief Reference to the dropped message sequence cache.
         */
        SequenceCacheTable &m_drop_sequence_cache;

        /**
         * @brief Reference to the deduplication sequence cache.
         */
        SequenceCacheTable &m_deduplication_sequence_cache;

        /**
         * @brief Reference to the reassembly manager.
         */
        ReassemblyManager &m_reassembly_manager;

        /**
         * @brief Reference to the mesh relay router.
         */
        MeshRelayRouter &m_relay_router;

        /**
         * @brief Inbound message completion sink callback.
         */
        InboundMessageSink m_message_sink;

        /**
         * @brief Session drop callback attachment hook.
         */
        DropCallbackAttachment m_attach_drop_callback;

        /**
         * @brief Subject lookup callback.
         */
        SubjectLookupCallback m_lookup_subject_callback;

        /**
         * @brief Memory arena capacity query callback.
         */
        InboundCapacityQuery m_capacity_query;

        /**
         * @brief Coordinator managing peer handshakes and connection negotiation.
         */
        PeerHandshakeCoordinator m_handshake_coordinator;
    };
} // namespace sss::communication
