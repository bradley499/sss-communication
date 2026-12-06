#include "mesh/mesh_engine.hpp"

#include "common/configuration.hpp"
#include "network/network_reactor.hpp"
#include "shared_memory/shared_memory_manager.hpp"
#include "shared_memory/shared_memory_signal_channel.hpp"

#include <algorithm>
#include <utility>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Core observer adapter wiring single-threaded MeshCore ingress callbacks to MeshEngine subsystems.
         */
        class TransportInboundFrameObserver final : public core::MeshCoreInboundObserver
        {
        public:
            /**
             * @brief Construct a scoped inbound observer for a session or raw frame invocation.
             * @param context Runtime service bundle.
             * @param session_store Active peer session table.
             * @param session_manager Session coordinator handling handshakes and teardown.
             * @param router Unified mesh router handling downstream relay and delivery.
             * @param inbound_receiver Receiver checking capacity and accepting assembled messages.
             * @param session_websocket_instance Resolved parent session transport handle.
             * @param stream_websocket_instance Receiving stream or primary transport handle.
             * @param explicit_session Optional explicit session pointer overriding handle lookup.
             */
            explicit TransportInboundFrameObserver(TransportServices &context, PeerTable &session_store, MeshSessionManager &session_manager, MeshRouter &router, InboundMessageReceiver *const inbound_receiver, core::TransportHandle const session_websocket_instance, core::TransportHandle const stream_websocket_instance, PeerSession *const explicit_session) noexcept
                : m_context(context),
                  m_session_store(session_store),
                  m_session_manager(session_manager),
                  m_router(router),
                  m_inbound_receiver(inbound_receiver),
                  m_session_websocket_instance(session_websocket_instance),
                  m_stream_websocket_instance(stream_websocket_instance),
                  m_explicit_session(explicit_session)
            {
            }

            /**
             * @brief Handle an unrecoverable framing or protocol violation by tearing down associated sockets.
             */
            void on_protocol_violation() override
            {
                this->m_session_manager.disconnect_and_destroy_streams(this->m_session_websocket_instance, this->m_stream_websocket_instance);
            }

            /**
             * @brief Check whether the active session has completed handshake negotiation.
             * @returns True if handshake completed.
             */
            [[nodiscard]] bool is_handshake_completed() const override
            {
                PeerSession *const session = this->active_session();
                return ((session != nullptr) && session->is_handshake_completed());
            }

            /**
             * @brief Process a decoded handshake frame via MeshSessionManager.
             * @param handshake_frame Decoded handshake payload metadata.
             * @returns True if session remains active.
             */
            [[nodiscard]] bool on_handshake_frame(core::DecodedHandshakeFrame const &handshake_frame) override
            {
                return this->m_session_manager.handle_handshake(this->m_session_websocket_instance, this->m_stream_websocket_instance, this->active_session(), handshake_frame);
            }

            /**
             * @brief Check whether a sequence has already been marked dropped on the ingress peer session.
             * @param source_identifier Originating node binary identifier.
             * @param sequence_number Logical sequence counter.
             * @returns True if dropped on the active session.
             */
            [[nodiscard]] bool is_sequence_dropped_on_session(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const override
            {
                PeerSession *const session = this->active_session();
                return ((session != nullptr) && session->is_sequence_dropped(source_identifier, sequence_number));
            }

            /**
             * @brief Evaluate incoming subject admission filters for the active session.
             * @param source_identifier Originating node binary identifier.
             * @param sequence_number Logical sequence counter.
             * @param subject Resolved topic subject if known.
             * @param chunk_index Zero-based chunk index.
             * @returns Filter action governing accept vs. drop.
             */
            [[nodiscard]] core::IncomingSubjectFilterAction evaluate_incoming_subject_filter(NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::optional<std::string_view> const subject, uint32_t const chunk_index) override
            {
                PeerSession *const session = this->active_session();
                if (session == nullptr)
                    return core::IncomingSubjectFilterAction::ALLOW;

                if (subject.has_value() && !subject.value().empty())
                {
                    if (!session->limit().incoming.is_allowed(subject.value()))
                    {
                        session->record_dropped_sequence(source_identifier, sequence_number);
                        return core::IncomingSubjectFilterAction::DROP_SESSION_ONLY;
                    }
                }
                else if ((chunk_index == 0U) && session->limit().incoming.has_restrictions())
                {
                    session->record_dropped_sequence(source_identifier, sequence_number);
                    return core::IncomingSubjectFilterAction::DROP_SESSION_ONLY;
                }

                return core::IncomingSubjectFilterAction::ALLOW;
            }

            /**
             * @brief Check whether any connected session enforces strict passing restrictions.
             * @returns True if strict passing filtering is active.
             */
            [[nodiscard]] bool is_strict_passing_active() const override
            {
                for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
                    if ((peer_session != nullptr) && peer_session->is_handshake_completed() && (peer_session->limit().passing.is_strict() || peer_session->limit().passing.has_restrictions()))
                        return true;
                return false;
            }

            /**
             * @brief Check whether any non-ingress peer permits forwarding subject under passing filters.
             * @param source_identifier Originating node binary identifier.
             * @param subject Established topic subject.
             * @param ingress_endpoint Endpoint identifier of the ingress peer session.
             * @returns True if at least one downstream peer permits forwarding subject.
             */
            [[nodiscard]] bool is_strict_subject_allowed_on_any_peer(NodeIdentifier const &source_identifier, std::string_view const subject, core::EndpointIdentifier const ingress_endpoint) const override
            {
                if (subject.empty())
                    return false;

                for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
                {
                    if ((peer_session == nullptr) || !peer_session->is_handshake_completed())
                        continue;

                    if ((peer_session->endpoint_identifier() == ingress_endpoint) || (peer_session->remote_identifier() == source_identifier))
                        continue;

                    if (peer_session->limit().passing.is_allowed(subject))
                        return true;
                }
                return false;
            }

            /**
             * @brief Relay a decoded incoming data frame downstream to permitted local SHM and remote wire peers.
             * @param data_frame Decoded chunk metadata and wire bytes.
             * @param ingress_endpoint Endpoint identifier where chunk arrived.
             * @param ingress_handle Transport handle where chunk arrived.
             * @param is_strict_buffered_release Unused buffered release indicator.
             * @param resolved_subject Resolved topic subject string view.
             * @returns True if downstream relay selected at least one target.
             */
            [[nodiscard]] bool on_relay_data_frame(core::DecodedDataFrame const &data_frame, core::EndpointIdentifier const ingress_endpoint, core::TransportHandle const ingress_handle, bool const is_strict_buffered_release, std::string_view const resolved_subject) override
            {
                (void)is_strict_buffered_release;

                MeshRoutingDecision const &relay_decision = this->m_router.evaluate_relay_targets(ingress_endpoint, data_frame.source_identifier, data_frame.sequence_number, std::string(resolved_subject));
                (void)this->m_router.relay_wire_frame(ingress_handle, data_frame, relay_decision);
                return (relay_decision.has_remote_peers || relay_decision.has_local_shared_memory_peers);
            }

            /**
             * @brief Pause ingress flow control when core arena or relay queues saturate.
             * @param stream_handle Transport stream handle to pause.
             */
            void on_backpressure_pause_requested(core::TransportHandle const stream_handle) override
            {
                PeerSession *const session = this->active_session();
                if (session != nullptr)
                    session->set_ingress_paused(true);
                else if (stream_handle != core::TransportHandle::INVALID)
                    this->m_context.reactor().pause_stream(stream_handle);
            }

            /**
             * @brief Check whether local inbound delivery staging queue can accept an assembled message.
             * @returns True if inbound receiver has available capacity.
             */
            [[nodiscard]] bool has_inbound_delivery_capacity() const override
            {
                return ((this->m_inbound_receiver == nullptr) || this->m_inbound_receiver->can_accept_inbound_message());
            }

            /**
             * @brief Verify that the session associated with the active ingress stream remains connected.
             * @returns True if the explicit session pointer or session table entry is live.
             */
            [[nodiscard]] bool is_session_valid() const noexcept override
            {
                return (this->active_session() != nullptr);
            }

            /**
             * @brief Relay an assembled message to local SHM peers and deliver to local receiver.
             * @param assembled_buffer Zero-copy assembled payload lease and delivery metadata.
             */
            void on_message_assembled(core::AssembledMessageBuffer &&assembled_buffer) override
            {
                core::TransportHandle const stream_handle = assembled_buffer.stream_handle;
                uint64_t const sequence_number = assembled_buffer.sequence_number;
                ReliabilityMode const reliability_mode = assembled_buffer.reliability_mode;

                Message completed_message = this->m_context.mesh_core().wrap_assembled_message(std::move(assembled_buffer));
                MeshRoutingDecision const &relay_decision = this->m_router.evaluate_relay_targets(stream_handle, completed_message.source_node_identifier, sequence_number, completed_message.subject);
                this->m_router.relay_reassembled_shared_memory_message(completed_message, relay_decision, sequence_number, reliability_mode);

                if (this->m_inbound_receiver != nullptr)
                    this->m_inbound_receiver->on_inbound_message(std::move(completed_message), stream_handle);
            }

        private:
            /**
             * @brief Resolve active peer session via explicit override or session table lookup.
             * @returns Pointer to PeerSession, or nullptr if absent.
             */
            [[nodiscard]] PeerSession *active_session() const noexcept
            {
                if (this->m_explicit_session != nullptr)
                    return this->m_explicit_session;
                return this->m_session_store.find(this->m_session_websocket_instance);
            }

            /**
             * @brief Runtime service bundle reference.
             */
            TransportServices &m_context;

            /**
             * @brief Active peer session table reference.
             */
            PeerTable &m_session_store;

            /**
             * @brief Session coordinator reference.
             */
            MeshSessionManager &m_session_manager;

            /**
             * @brief Unified mesh router reference.
             */
            MeshRouter &m_router;

            /**
             * @brief Receiver accepting assembled inbound messages.
             */
            InboundMessageReceiver *m_inbound_receiver;

            /**
             * @brief Primary parent session handle.
             */
            core::TransportHandle m_session_websocket_instance;

            /**
             * @brief Child stream or session handle receiving data.
             */
            core::TransportHandle m_stream_websocket_instance;

            /**
             * @brief Optional explicit session pointer overriding handle lookup.
             */
            PeerSession *m_explicit_session;
        };
    } // namespace

    MeshEngine::MeshEngine(TransportServices &context, InboundMessageReceiver *const inbound_receiver)
        : m_context(context),
          m_inbound_receiver(inbound_receiver),
          m_session_store(&context.reactor()),
          m_active_sequences(context),
          m_transmitter(context, this->m_session_store, *this),
          m_router(context, this->m_session_store, this->m_active_sequences, this->m_transmitter, inbound_receiver, *this),
          m_session_manager(context, this->m_session_store, this->m_active_sequences, this->m_transmitter, this->m_router, *this, this)
    {
    }

    void MeshEngine::on_sequence_dropped(core::TransportHandle const session_handle, NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        this->m_context.mesh_core().core().record_dropped_sequence(source_identifier, sequence_number);
        if (session_handle != core::TransportHandle::INVALID)
        {
            this->m_router.prune_dropped_sequence_peer(source_identifier, sequence_number, session_handle);
            this->m_router.drain_pending_reliable_relays();
        }
    }

    void MeshEngine::on_transport_connection_closed(core::TransportHandle const transport_handle)
    {
        this->on_connection_destroyed(transport_handle);
    }

    void MeshEngine::on_connection_established(core::TransportHandle const transport_handle)
    {
        this->m_session_manager.on_connection_established(transport_handle);
    }

    void MeshEngine::on_connection_destroyed(core::TransportHandle const transport_handle)
    {
        if (transport_handle == core::TransportHandle::INVALID)
            return;

        NetworkReactor &reactor = this->m_context.reactor();
        reactor.resume_stream(transport_handle);
        this->m_context.mesh_core().core().purge_stream(transport_handle);

        std::vector<core::TransportHandle> active_stream_instances;
        PeerSession *const session = this->m_session_store.find(transport_handle);
        if (session != nullptr)
        {
            active_stream_instances = session->active_stream_handles();
            for (core::TransportHandle const active_stream_instance : active_stream_instances)
            {
                if ((active_stream_instance != core::TransportHandle::INVALID) && (active_stream_instance != transport_handle))
                {
                    reactor.resume_stream(active_stream_instance);
                    this->m_context.mesh_core().core().purge_stream(active_stream_instance);
                    reactor.disconnect(active_stream_instance);
                }
            }
        }

        auto is_matching_instance = [&reactor, transport_handle, &active_stream_instances](core::TransportHandle const candidate_instance) noexcept -> bool
        {
            return ((candidate_instance == transport_handle) || (reactor.parent_session_handle(candidate_instance) == transport_handle) || (std::find(active_stream_instances.begin(), active_stream_instances.end(), candidate_instance) != active_stream_instances.end()));
        };

        this->m_context.mesh_core().core().purge_strict_by_ingress_handle(is_matching_instance);
        this->m_session_manager.on_connection_destroyed(transport_handle, active_stream_instances);
        this->m_router.drain_pending_reliable_relays();
    }

    void MeshEngine::on_wire_data_received(core::TransportHandle const transport_handle, uint8_t const *data_buffer, std::size_t const length)
    {
        if ((transport_handle == core::TransportHandle::INVALID) || (data_buffer == nullptr) || (length == 0U))
            return;

        core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
        PeerSession *session = this->m_session_store.resolve_session(transport_handle, session_websocket_instance);

        if ((session == nullptr) && (session_websocket_instance != core::TransportHandle::INVALID))
            session = this->m_session_manager.ensure_inbound_session(session_websocket_instance);

        if (session == nullptr)
        {
            this->m_session_manager.disconnect_and_destroy_streams(transport_handle, core::TransportHandle::INVALID);
            return;
        }

        TransportInboundFrameObserver observer(this->m_context, this->m_session_store, this->m_session_manager, this->m_router, this->m_inbound_receiver, session_websocket_instance, transport_handle, nullptr);
        (void)this->m_context.mesh_core().core().ingest_stream_bytes(transport_handle, data_buffer, length, session->endpoint_identifier(), this->m_context.now(), observer);
    }

    void MeshEngine::handle_shared_memory_notification(SharedMemoryNotification const &notification)
    {
        if (notification.sequence_number == 0)
            return;

        PeerSession *source_session = (!core::is_node_identifier_empty(notification.sender_node_identifier) ? this->m_session_store.find_by_identifier(notification.sender_node_identifier) : nullptr);
        if ((source_session == nullptr) && !core::is_node_identifier_empty(notification.source_identifier))
            source_session = this->m_session_store.find_by_identifier(notification.source_identifier);

        if ((source_session == nullptr) || !source_session->is_handshake_completed())
            return;

        core::TransportHandle const ingress_websocket_instance = source_session->transport_handle();
        NodeIdentifier const effective_origin = (!core::is_node_identifier_empty(notification.source_identifier) ? notification.source_identifier : source_session->remote_identifier());
        if (notification.subject.empty() || !source_session->limit().incoming.is_allowed(notification.subject))
        {
            this->m_transmitter.send_acknowledgment(ingress_websocket_instance, notification.sequence_number, effective_origin);
            return;
        }

        if (source_session->is_sequence_dropped(effective_origin, notification.sequence_number) || this->m_context.mesh_core().core().is_sequence_dropped(effective_origin, notification.sequence_number))
        {
            this->m_transmitter.send_acknowledgment(ingress_websocket_instance, notification.sequence_number, effective_origin);
            return;
        }

        if (this->m_context.mesh_core().core().check_and_mark_deduplication(effective_origin, notification.sequence_number, 0U))
        {
            this->m_transmitter.send_acknowledgment(ingress_websocket_instance, notification.sequence_number, effective_origin);
            return;
        }

        MeshRoutingDecision const &relay_decision = this->m_router.evaluate_relay_targets(ingress_websocket_instance, effective_origin, notification.sequence_number, notification.subject);
        (void)this->m_router.handle_shared_memory_frame(ingress_websocket_instance, source_session, notification, ingress_websocket_instance, relay_decision);
    }

    void MeshEngine::on_peer_writable(core::TransportHandle const transport_handle)
    {
        if (transport_handle == core::TransportHandle::INVALID)
            return;

        this->m_transmitter.pump_peer_transmission(transport_handle);
        this->m_transmitter.service_shared_memory_signals();
        this->m_transmitter.retry_pending_acknowledgments();
        this->m_router.drain_pending_reliable_relays();
        this->m_router.resume_flow_controlled_streams();
    }

    bool MeshEngine::broadcast(std::string const &subject, uint8_t const *payload, std::size_t const size, ReliabilityMode const mode)
    {
        return this->m_router.broadcast(subject, payload, size, mode);
    }

    void MeshEngine::service_pending_transmissions()
    {
        this->m_transmitter.service_shared_memory_signals();
        this->m_transmitter.retry_pending_acknowledgments();
        this->m_router.drain_pending_reliable_relays();
    }

    void MeshEngine::service_shared_memory_signals()
    {
        SharedMemorySignalChannel *const signal_channel = this->m_context.shared_memory_signal_channel();
        if ((signal_channel == nullptr) || !signal_channel->is_valid())
            return;

        (void)signal_channel->drain_incoming(
            [this](SharedMemoryNotification const &notification)
            {
                this->handle_shared_memory_notification(notification);
            },
            [this](SharedMemoryAcknowledgment const &acknowledgment)
            {
                if ((acknowledgment.sequence_number != 0) && !core::is_node_identifier_empty(acknowledgment.sender_node_identifier) && (this->m_context.shared_memory_manager() != nullptr))
                {
                    NodeIdentifier const effective_origin = (!core::is_node_identifier_empty(acknowledgment.origin_identifier) ? acknowledgment.origin_identifier : this->m_context.node_identifier_bytes());
                    this->m_context.shared_memory_manager()->acknowledge_payload(effective_origin, acknowledgment.sequence_number, acknowledgment.sender_node_identifier);
                    this->m_router.drain_pending_reliable_relays();
                }
            });
    }

    void MeshEngine::drain_inbound_messages(std::size_t const maximum_messages)
    {
        for (std::size_t drained_count = 0U; drained_count < maximum_messages; ++drained_count)
        {
            if ((this->m_inbound_receiver != nullptr) && !this->m_inbound_receiver->can_accept_inbound_message())
                break;

            std::optional<PoppedNativeMessage> popped = this->m_context.mesh_core().pop_completed_message();
            if (!popped.has_value())
                break;

            MeshRoutingDecision const &relay_decision = this->m_router.evaluate_relay_targets(popped->stream_handle, popped->message.source_node_identifier, popped->sequence_number, popped->message.subject);
            this->m_router.relay_reassembled_shared_memory_message(popped->message, relay_decision, popped->sequence_number, popped->reliability_mode);

            if (this->m_inbound_receiver != nullptr)
                this->m_inbound_receiver->on_inbound_message(std::move(popped->message), popped->stream_handle);
        }

        if (!this->m_context.mesh_core().core().has_pending_assemblies())
            this->m_router.resume_flow_controlled_streams();
    }

    void MeshEngine::on_inbound_capacity_relaxed()
    {
        if (!this->m_context.mesh_core().core().has_pending_assemblies())
            this->m_router.resume_flow_controlled_streams();
    }

    void MeshEngine::reclaim_unreferenced_sequences()
    {
        this->m_active_sequences.evict_unreferenced();
    }

    void MeshEngine::evict_stale_reassemblies(std::chrono::steady_clock::time_point const current_time)
    {
        std::vector<core::TransportHandle> expired_streams;
        this->m_context.mesh_core().core().evict_expired(current_time, &expired_streams);
        for (core::TransportHandle const expired_stream_handle : expired_streams)
        {
            if (expired_stream_handle == core::TransportHandle::INVALID)
                continue;

            core::TransportHandle parent_handle = core::TransportHandle::INVALID;
            PeerSession *const session = this->m_session_store.resolve_session(expired_stream_handle, parent_handle);
            if ((session != nullptr) && (parent_handle != core::TransportHandle::INVALID) && (expired_stream_handle != parent_handle))
            {
                session->nullify_stream_references(expired_stream_handle);
                this->m_context.reactor().disconnect(expired_stream_handle);
            }
            else
            {
                this->on_connection_destroyed(expired_stream_handle);
            }
        }
        this->m_router.evict_stale_relays(current_time);
    }

    void MeshEngine::connect_to_peer(PeerEndpoint const &peer_endpoint)
    {
        this->m_session_manager.connect_to_peer(peer_endpoint);
    }

    void MeshEngine::disconnect_peer(core::TransportHandle const websocket_instance)
    {
        this->m_session_manager.disconnect_peer(websocket_instance);
        if (!this->m_context.reactor().is_active_handle(websocket_instance))
            this->on_connection_destroyed(websocket_instance);
    }

    void MeshEngine::service_peer_maintenance(std::chrono::steady_clock::time_point const current_timestamp)
    {
        this->m_session_manager.service_handshake_retransmissions(current_timestamp);
        this->m_session_manager.service_peer_reconnections(current_timestamp);
    }

    bool MeshEngine::is_strict_passing_active(std::string const &subject) const noexcept
    {
        (void)subject;
        for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
            if ((peer_session != nullptr) && peer_session->is_handshake_completed() && (peer_session->limit().passing.is_strict() || peer_session->limit().passing.has_restrictions()))
                return true;
        return false;
    }

    std::size_t MeshEngine::connected_peers_count() const noexcept
    {
        return this->m_session_store.connected_peers_count();
    }

    std::size_t MeshEngine::total_shared_memory_messages_received() const noexcept
    {
        return this->m_router.total_shared_memory_messages_received();
    }

    PeerTable &MeshEngine::session_store() noexcept
    {
        return this->m_session_store;
    }

    PeerTable const &MeshEngine::session_store() const noexcept
    {
        return this->m_session_store;
    }

    ActiveSequenceStore &MeshEngine::active_sequences() noexcept
    {
        return this->m_active_sequences;
    }

    ActiveSequenceStore const &MeshEngine::active_sequences() const noexcept
    {
        return this->m_active_sequences;
    }

    PeerTransmitter &MeshEngine::transmitter() noexcept
    {
        return this->m_transmitter;
    }

    PeerTransmitter const &MeshEngine::transmitter() const noexcept
    {
        return this->m_transmitter;
    }

    MeshRouter &MeshEngine::router() noexcept
    {
        return this->m_router;
    }

    MeshRouter const &MeshEngine::router() const noexcept
    {
        return this->m_router;
    }

    MeshSessionManager &MeshEngine::session_manager() noexcept
    {
        return this->m_session_manager;
    }
} // namespace sss::communication
