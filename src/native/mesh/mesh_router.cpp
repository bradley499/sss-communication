#include "mesh/mesh_router.hpp"

#include "common/configuration.hpp"
#include "context/native_mesh_core.hpp"
#include "network/network_reactor.hpp"
#include "shared_memory/shared_memory_manager.hpp"

#include <algorithm>
#include <optional>
#include <utility>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Insert a chunk descriptor into a collection while deduplicating and ordering by chunk index.
         * @param chunk_descriptors Target collection of chunk descriptors.
         * @param candidate_chunk Candidate chunk descriptor to insert.
         */
        void insert_chunk_descriptor_ordered(std::vector<std::shared_ptr<MessageDescriptor>> &chunk_descriptors, std::shared_ptr<MessageDescriptor> const &candidate_chunk)
        {
            if (!candidate_chunk)
                return;

            uint32_t const candidate_index = candidate_chunk->chunk_index();
            for (std::shared_ptr<MessageDescriptor> const &existing_chunk : chunk_descriptors)
                if (existing_chunk && ((existing_chunk == candidate_chunk) || (existing_chunk->chunk_index() == candidate_index)))
                    return;

            auto const insert_position = std::upper_bound(chunk_descriptors.begin(), chunk_descriptors.end(), candidate_index,
                                                          [](uint32_t const index_value, std::shared_ptr<MessageDescriptor> const &existing_chunk)
                                                          {
                                                              return (existing_chunk && (index_value < existing_chunk->chunk_index()));
                                                          });
            chunk_descriptors.insert(insert_position, candidate_chunk);
        }
    } // namespace

    MeshRouter::MeshRouter(TransportServices &context, PeerTable &session_store, ActiveSequenceStore &active_sequences, PeerTransmitter &transmitter, InboundMessageReceiver *const inbound_receiver, MeshConnectionHost &connection_host)
        : m_context(context),
          m_session_store(session_store),
          m_active_sequences(active_sequences),
          m_transmitter(transmitter),
          m_inbound_receiver(inbound_receiver),
          m_connection_host(connection_host),
          m_pending_relays(),
          m_next_sequence_number(1),
          m_total_shared_memory_messages_received(0),
          m_routing_decision_scratch(),
          m_saturated_peers_scratch(),
          m_target_shared_memory_peers_scratch()
    {
    }

    bool MeshRouter::is_subject_allowed_for_peer(PeerSession const &peer_session, std::string_view const subject, bool const is_local_origin) noexcept
    {
        if (!subject.empty())
            return (is_local_origin ? peer_session.limit().outgoing.is_allowed(subject) : peer_session.limit().passing.is_allowed(subject));

        if (is_local_origin)
            return !peer_session.limit().outgoing.has_restrictions();

        return (!peer_session.limit().passing.has_restrictions() && !peer_session.limit().passing.is_strict());
    }

    std::size_t MeshRouter::effective_peer_queue_limit(PeerSession const &peer_session, Configuration const &configuration) noexcept
    {
        std::size_t const session_capacity = peer_session.maximum_pending_frames();
        std::size_t const configured_maximum = static_cast<std::size_t>(configuration.maximum_pending_packets_per_peer());
        if ((session_capacity > 0U) && (session_capacity < configured_maximum))
            return session_capacity;
        return configured_maximum;
    }

    void MeshRouter::release_peer_shared_memory_lease_if_active(PeerSession const &peer_session, NodeIdentifier const &origin_identifier, uint64_t const sequence_number) const noexcept
    {
        if (peer_session.is_local_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && !core::is_node_identifier_empty(peer_session.remote_identifier()))
            this->m_context.shared_memory_manager()->acknowledge_payload(origin_identifier, sequence_number, peer_session.remote_identifier());
    }

    std::vector<NodeIdentifier> MeshRouter::filter_shared_memory_targets(std::vector<NodeIdentifier> const &candidates, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string_view const subject, bool const is_local_origin) const
    {
        std::vector<NodeIdentifier> filtered_targets;
        filtered_targets.reserve(candidates.size());

        for (NodeIdentifier const &target_peer_identifier : candidates)
        {
            if (core::is_node_identifier_empty(target_peer_identifier) || (target_peer_identifier == source_identifier))
                continue;

            PeerSession *const target_session = this->m_session_store.find_by_identifier(target_peer_identifier);
            if (target_session != nullptr)
            {
                if (!target_session->is_handshake_completed() || !target_session->is_local_shared_memory() || target_session->is_sequence_dropped(source_identifier, sequence_number) || !MeshRouter::is_subject_allowed_for_peer(*target_session, subject, is_local_origin))
                    continue;
            }
            else if (!this->m_session_store.empty())
            {
                continue;
            }

            if (std::find(filtered_targets.begin(), filtered_targets.end(), target_peer_identifier) == filtered_targets.end())
                filtered_targets.push_back(target_peer_identifier);
        }

        return filtered_targets;
    }

    bool MeshRouter::broadcast(std::string const &subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode)
    {
        if (subject.empty() || (subject.size() > MAXIMUM_SUBJECT_LENGTH))
            return false;

        if ((payload_size > 0) && (payload_data == nullptr))
            return false;

        std::size_t const maximum_message_bytes = static_cast<std::size_t>(this->m_context.configuration().maximum_message_size_bytes());
        if (payload_size > maximum_message_bytes)
            return false;

        std::optional<core::OutboundChunkPlan> const outbound_plan = this->m_context.mesh_core().core().calculate_outbound_plan(subject, payload_size, reliability_mode);
        if (!outbound_plan.has_value() || (outbound_plan.value().total_chunks == 0) || (outbound_plan.value().total_chunks > core::MESH_CORE_MAXIMUM_CHUNKS_PER_SEQUENCE))
            return false;
        uint32_t const webtransport_effective_chunks = outbound_plan.value().total_chunks;

        bool has_local_shared_memory_peers = false;
        bool has_remote_peers = false;
        this->m_target_shared_memory_peers_scratch.clear();
        std::vector<PeerSession *> remote_target_sessions;

        bool const can_support_shared_memory = (this->m_context.configuration().prefer_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && this->m_context.shared_memory_manager()->is_valid() && !core::is_node_identifier_empty(this->m_context.machine_boot_identifier()));

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
        {
            if ((peer_session == nullptr) || !peer_session->is_handshake_completed())
                continue;

            if ((peer_session->remote_identifier() == this->m_context.node_identifier_bytes()) || !peer_session->limit().outgoing.is_allowed(subject))
                continue;

            std::size_t const pending_count = peer_session->pending_count();
            std::size_t const effective_maximum = MeshRouter::effective_peer_queue_limit(*(peer_session.get()), this->m_context.configuration());

            if (can_support_shared_memory && peer_session->is_local_shared_memory())
            {
                if (pending_count >= effective_maximum)
                    return false;

                if (!core::is_node_identifier_empty(peer_session->remote_identifier()))
                {
                    has_local_shared_memory_peers = true;
                    if (std::find(this->m_target_shared_memory_peers_scratch.begin(), this->m_target_shared_memory_peers_scratch.end(), peer_session->remote_identifier()) == this->m_target_shared_memory_peers_scratch.end())
                        this->m_target_shared_memory_peers_scratch.push_back(peer_session->remote_identifier());
                }
            }
            else
            {
                if ((pending_count >= effective_maximum) || (webtransport_effective_chunks > (effective_maximum - pending_count)))
                    return false;

                has_remote_peers = true;
                remote_target_sessions.push_back(peer_session.get());
            }
        }

        if (!has_local_shared_memory_peers && !has_remote_peers)
            return false;

        if ((reliability_mode == ReliabilityMode::RELIABLE) && (this->m_active_sequences.size() >= this->m_active_sequences.capacity()))
        {
            this->m_active_sequences.evict_unreferenced();
            if (this->m_active_sequences.size() >= this->m_active_sequences.capacity())
                return false;
        }

        uint64_t sequence_number = this->m_next_sequence_number.fetch_add(1, std::memory_order_relaxed);
        while (sequence_number == 0)
            sequence_number = this->m_next_sequence_number.fetch_add(1, std::memory_order_relaxed);

        int64_t const timestamp_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        std::chrono::steady_clock::time_point const current_time = this->m_context.now();

        bool has_shared_memory_payload = false;
        uint64_t shared_memory_offset = 0;
        if (has_local_shared_memory_peers)
        {
            std::optional<uint64_t> const optional_offset = this->m_context.shared_memory_manager()->write_payload(this->m_context.node_identifier_bytes(), sequence_number, payload_data, payload_size, this->m_target_shared_memory_peers_scratch, current_time);
            if (!optional_offset.has_value())
                return false;

            has_shared_memory_payload = true;
            shared_memory_offset = optional_offset.value();
        }

        std::vector<std::shared_ptr<MessageDescriptor>> webtransport_chunks;
        if (has_remote_peers)
        {
            webtransport_chunks = this->m_context.mesh_core().slice_data_frames(subject, payload_data, payload_size, reliability_mode, sequence_number, timestamp_milliseconds, current_time);
            if (webtransport_chunks.empty() || (webtransport_chunks.size() != webtransport_effective_chunks))
            {
                this->rollback_broadcast_sequence(sequence_number, has_shared_memory_payload);
                return false;
            }
        }

        if (reliability_mode == ReliabilityMode::RELIABLE)
        {
            ActiveSequenceEntry active_entry;
            active_entry.sequence_number = sequence_number;
            active_entry.source_identifier = this->m_context.node_identifier_bytes();
            active_entry.subject = subject;
            active_entry.reliability_mode = reliability_mode;
            active_entry.creation_time = current_time;
            active_entry.chunks = webtransport_chunks;
            active_entry.has_shared_memory_payload = has_shared_memory_payload;
            active_entry.shared_memory_offset = shared_memory_offset;
            active_entry.payload_length = payload_size;
            active_entry.origin_timestamp_milliseconds = timestamp_milliseconds;
            this->m_active_sequences.register_sequence(std::move(active_entry));
        }

        if (has_shared_memory_payload)
            this->m_transmitter.dispatch_shared_memory_signal(this->m_context.node_identifier_bytes(), sequence_number, shared_memory_offset, payload_size, subject, reliability_mode, timestamp_milliseconds, this->m_target_shared_memory_peers_scratch);

        bool const drop_stagnant_enabled = this->m_context.configuration().drop_stagnant_unreliable_on_peer_backpressure();
        uint32_t const stagnation_timeout_milliseconds = this->m_context.configuration().unreliable_stagnation_timeout_milliseconds();

        for (PeerSession *const remote_session : remote_target_sessions)
        {
            if (remote_session == nullptr)
                continue;

            if (remote_session->enqueue_sequence_atomic(webtransport_chunks, drop_stagnant_enabled, stagnation_timeout_milliseconds, current_time))
                remote_session->request_write();
            else if ((reliability_mode == ReliabilityMode::RELIABLE) && !remote_session->is_sequence_dropped(this->m_context.node_identifier_bytes(), sequence_number))
                for (std::shared_ptr<MessageDescriptor> const &chunk : webtransport_chunks)
                    this->record_or_update_pending_chunk(chunk, remote_session->transport_handle(), current_time);
        }

        this->m_context.reactor().request_poll();
        return true;
    }

    void MeshRouter::evaluate_peer_routing(PeerSession const &peer_session, core::EndpointIdentifier const ingress_endpoint, NodeIdentifier const &source_node_identifier, std::string_view const effective_subject, MeshRoutingDecision &decision) noexcept
    {
        if (!peer_session.is_handshake_completed())
            return;

        if ((ingress_endpoint != core::EndpointIdentifier::LOCAL_NODE) && (peer_session.endpoint_identifier() == ingress_endpoint))
            return;

        NodeIdentifier const &remote_identifier = peer_session.remote_identifier();
        if (!core::is_node_identifier_empty(source_node_identifier) && (remote_identifier == source_node_identifier))
            return;

        bool const is_local_origin = (ingress_endpoint == core::EndpointIdentifier::LOCAL_NODE);
        if (!MeshRouter::is_subject_allowed_for_peer(peer_session, effective_subject, is_local_origin))
            return;

        if (decision.can_support_shared_memory && peer_session.is_local_shared_memory())
        {
            if (!core::is_node_identifier_empty(remote_identifier) && (std::find(decision.target_shared_memory_peers.begin(), decision.target_shared_memory_peers.end(), remote_identifier) == decision.target_shared_memory_peers.end()))
            {
                decision.has_local_shared_memory_peers = true;
                decision.target_shared_memory_peers.push_back(remote_identifier);
            }
        }
        else
        {
            decision.has_remote_peers = true;
            decision.target_remote_endpoints.push_back(peer_session.endpoint_identifier());
        }
    }

    MeshRoutingDecision const &MeshRouter::evaluate_relay_targets(core::EndpointIdentifier const ingress_endpoint, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject)
    {
        std::string_view effective_subject = subject;
        std::optional<std::string_view> stored_subject;
        if (effective_subject.empty() && (sequence_number != 0))
        {
            stored_subject = this->m_context.mesh_core().core().get_active_sequence_subject(source_identifier, sequence_number);
            if (stored_subject.has_value())
                effective_subject = stored_subject.value();
        }

        bool const can_support_shared_memory = (this->m_context.configuration().prefer_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && this->m_context.shared_memory_manager()->is_valid() && !core::is_node_identifier_empty(this->m_context.machine_boot_identifier()));

        this->m_routing_decision_scratch.resolved_subject.assign(effective_subject.data(), effective_subject.size());
        this->m_routing_decision_scratch.can_support_shared_memory = can_support_shared_memory;
        this->m_routing_decision_scratch.has_local_shared_memory_peers = false;
        this->m_routing_decision_scratch.target_shared_memory_peers.clear();
        this->m_routing_decision_scratch.has_remote_peers = false;
        this->m_routing_decision_scratch.target_remote_endpoints.clear();

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
            if (peer_session != nullptr)
                MeshRouter::evaluate_peer_routing(*(peer_session.get()), ingress_endpoint, source_identifier, effective_subject, this->m_routing_decision_scratch);

        return this->m_routing_decision_scratch;
    }

    MeshRoutingDecision const &MeshRouter::evaluate_relay_targets(core::TransportHandle const ingress_websocket_instance, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject)
    {
        core::EndpointIdentifier ingress_endpoint = core::EndpointIdentifier::INVALID;
        if (ingress_websocket_instance != core::TransportHandle::INVALID)
        {
            core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
            PeerSession *const session = this->m_session_store.resolve_session(ingress_websocket_instance, session_websocket_instance);
            if (session != nullptr)
                ingress_endpoint = session->endpoint_identifier();
        }
        return this->evaluate_relay_targets(ingress_endpoint, source_identifier, sequence_number, subject);
    }

    bool MeshRouter::handle_shared_memory_frame(core::TransportHandle const websocket_instance, PeerSession *const session, SharedMemoryNotification const &shared_memory_frame, core::TransportHandle const stream_websocket_instance, MeshRoutingDecision const &relay_decision)
    {
        if ((websocket_instance == core::TransportHandle::INVALID) || (session == nullptr) || (shared_memory_frame.sequence_number == 0))
            return false;

        NodeIdentifier const immediate_peer_identifier = (!core::is_node_identifier_empty(shared_memory_frame.sender_node_identifier) ? shared_memory_frame.sender_node_identifier : session->remote_identifier());
        uint64_t const sequence_number = shared_memory_frame.sequence_number;
        ReliabilityMode const chunk_mode = shared_memory_frame.reliability_mode;
        NodeIdentifier const origin_identifier = (core::is_node_identifier_empty(shared_memory_frame.source_identifier) ? immediate_peer_identifier : shared_memory_frame.source_identifier);

        if (origin_identifier == this->m_context.node_identifier_bytes())
        {
            this->m_transmitter.send_acknowledgment(websocket_instance, sequence_number, origin_identifier);
            return true;
        }

        std::string const incoming_subject(shared_memory_frame.subject);
        if (incoming_subject.empty())
        {
            this->m_transmitter.send_acknowledgment(websocket_instance, sequence_number, origin_identifier);
            return true;
        }

        std::size_t const payload_length = static_cast<std::size_t>(shared_memory_frame.shared_memory_length);
        if ((incoming_subject.size() > MAXIMUM_SUBJECT_LENGTH) || (payload_length > this->m_context.configuration().maximum_message_size_bytes()))
        {
            this->m_context.reactor().disconnect(websocket_instance);
            if ((stream_websocket_instance != core::TransportHandle::INVALID) && (stream_websocket_instance != websocket_instance))
            {
                this->m_context.reactor().disconnect(stream_websocket_instance);
                this->m_connection_host.on_transport_connection_closed(stream_websocket_instance);
            }
            this->m_connection_host.on_transport_connection_closed(websocket_instance);
            return false;
        }

        std::shared_ptr<uint8_t const[]> shared_memory_reference = nullptr;
        if ((payload_length > 0) && (this->m_context.shared_memory_manager() != nullptr))
            shared_memory_reference = this->m_context.shared_memory_manager()->acquire_payload_reference(immediate_peer_identifier, sequence_number, shared_memory_frame.shared_memory_offset, payload_length);

        if ((payload_length > 0) && (shared_memory_reference == nullptr))
        {
            session->set_is_local_shared_memory(false);
            this->m_transmitter.send_acknowledgment(websocket_instance, sequence_number, origin_identifier);
            return true;
        }

        std::shared_ptr<uint8_t const[]> payload_storage = ((payload_length > 0) ? std::move(shared_memory_reference) : nullptr);

        std::vector<NodeIdentifier> target_local_shared_memory_peers;
        if (relay_decision.has_local_shared_memory_peers && relay_decision.can_support_shared_memory)
            target_local_shared_memory_peers = this->filter_shared_memory_targets(relay_decision.target_shared_memory_peers, origin_identifier, sequence_number, incoming_subject, false);

        bool needs_deferred_shared_memory = false;
        if (!target_local_shared_memory_peers.empty() && (this->m_context.shared_memory_manager() != nullptr))
        {
            std::optional<uint64_t> const optional_offset = this->m_context.shared_memory_manager()->write_payload(origin_identifier, sequence_number, payload_storage.get(), payload_length, target_local_shared_memory_peers, this->m_context.now());
            if (optional_offset.has_value())
                this->m_transmitter.dispatch_shared_memory_signal(origin_identifier, sequence_number, optional_offset.value(), payload_length, incoming_subject, chunk_mode, shared_memory_frame.timestamp_milliseconds, target_local_shared_memory_peers);
            else if (chunk_mode == ReliabilityMode::RELIABLE)
                needs_deferred_shared_memory = true;
        }

        bool has_saturated_remote_peer = false;
        std::vector<core::TransportHandle> saturated_peers;
        std::vector<core::TransportHandle> ready_peers;
        std::vector<std::shared_ptr<MessageDescriptor>> remote_wire_chunks;

        if (relay_decision.has_remote_peers && ((payload_length == 0) || (payload_storage != nullptr)))
        {
            remote_wire_chunks = this->m_context.mesh_core().slice_data_frames(incoming_subject, payload_storage.get(), payload_length, chunk_mode, sequence_number, shared_memory_frame.timestamp_milliseconds, this->m_context.now(), origin_identifier);
            for (std::shared_ptr<MessageDescriptor> const &remote_chunk : remote_wire_chunks)
                remote_chunk->set_subject(incoming_subject);

            bool const filter_by_endpoint_targets = !relay_decision.target_remote_endpoints.empty();
            for (std::unique_ptr<PeerSession> const &target_session : this->m_session_store.sessions())
            {
                if (target_session == nullptr)
                    continue;

                core::TransportHandle const target_websocket_instance = target_session->transport_handle();
                if (!target_session->is_handshake_completed() || target_session->is_local_shared_memory() || (filter_by_endpoint_targets && (std::find(relay_decision.target_remote_endpoints.begin(), relay_decision.target_remote_endpoints.end(), target_session->endpoint_identifier()) == relay_decision.target_remote_endpoints.end())))
                    continue;

                if ((target_websocket_instance == core::TransportHandle::INVALID) || (target_websocket_instance == websocket_instance) || (target_session->remote_identifier() == origin_identifier) || !target_session->limit().passing.is_allowed(incoming_subject) || target_session->is_sequence_dropped(origin_identifier, sequence_number))
                    continue;

                if (remote_wire_chunks.empty())
                {
                    if (chunk_mode == ReliabilityMode::RELIABLE)
                        saturated_peers.push_back(target_websocket_instance);
                    continue;
                }

                std::size_t const effective_maximum = MeshRouter::effective_peer_queue_limit(*(target_session.get()), this->m_context.configuration());
                if ((target_session->pending_count() >= effective_maximum) || (remote_wire_chunks.size() > (effective_maximum - target_session->pending_count())))
                {
                    if (chunk_mode == ReliabilityMode::RELIABLE)
                        saturated_peers.push_back(target_websocket_instance);
                }
                else
                {
                    ready_peers.push_back(target_websocket_instance);
                }
            }

            if (!saturated_peers.empty())
                has_saturated_remote_peer = true;
        }

        if (!ready_peers.empty() && !remote_wire_chunks.empty())
        {
            bool const drop_stagnant = this->m_context.configuration().drop_stagnant_unreliable_on_peer_backpressure();
            uint32_t const stagnation_timeout = this->m_context.configuration().unreliable_stagnation_timeout_milliseconds();
            std::chrono::steady_clock::time_point const current_time = this->m_context.now();

            for (core::TransportHandle const ready_target : ready_peers)
            {
                PeerSession *const ready_session = this->m_session_store.find(ready_target);
                if ((ready_session == nullptr) || !ready_session->is_handshake_completed())
                    continue;

                if (ready_session->enqueue_sequence_atomic(remote_wire_chunks, drop_stagnant, stagnation_timeout, current_time))
                {
                    ready_session->request_write();
                }
                else if ((chunk_mode == ReliabilityMode::RELIABLE) && !ready_session->is_sequence_dropped(origin_identifier, sequence_number))
                {
                    saturated_peers.push_back(ready_target);
                    has_saturated_remote_peer = true;
                }
            }
        }

        if ((needs_deferred_shared_memory || has_saturated_remote_peer) && (chunk_mode == ReliabilityMode::RELIABLE))
        {
            MeshPendingReliableRelay pending_relay;
            pending_relay.source_websocket_instance = ((stream_websocket_instance != core::TransportHandle::INVALID) ? stream_websocket_instance : websocket_instance);
            pending_relay.source_identifier = origin_identifier;
            pending_relay.sequence_number = sequence_number;
            pending_relay.subject = incoming_subject;
            pending_relay.origin_timestamp_milliseconds = shared_memory_frame.timestamp_milliseconds;
            pending_relay.creation_time = this->m_context.now();
            pending_relay.deferred_acknowledgment_peer = websocket_instance;

            if (needs_deferred_shared_memory || (has_saturated_remote_peer && remote_wire_chunks.empty()))
                pending_relay.deferred_payload_storage = (((payload_length > 0) && (payload_storage != nullptr)) ? std::make_shared<std::vector<uint8_t>>(payload_storage.get(), (payload_storage.get() + payload_length)) : std::make_shared<std::vector<uint8_t>>());

            if (needs_deferred_shared_memory)
            {
                pending_relay.needs_shared_memory_write = true;
                pending_relay.deferred_shared_memory_target_peers = std::move(target_local_shared_memory_peers);
            }

            if (has_saturated_remote_peer)
            {
                pending_relay.chunk_descriptors = std::move(remote_wire_chunks);
                pending_relay.pending_peers = std::move(saturated_peers);
            }

            this->add_pending_relay(std::move(pending_relay));
        }

        if ((payload_length == 0) || (payload_storage != nullptr))
        {
            Message completed_message;
            completed_message.subject = incoming_subject;
            completed_message.payload = std::move(payload_storage);
            completed_message.payload_size = payload_length;
            completed_message.source_node_identifier = origin_identifier;
            completed_message.timestamp_milliseconds = shared_memory_frame.timestamp_milliseconds;

            this->m_total_shared_memory_messages_received.fetch_add(1, std::memory_order_relaxed);
            if (this->m_inbound_receiver != nullptr)
                this->m_inbound_receiver->on_inbound_message(std::move(completed_message), stream_websocket_instance);
        }

        if (!has_saturated_remote_peer && !needs_deferred_shared_memory)
            this->m_transmitter.send_acknowledgment(websocket_instance, sequence_number, origin_identifier);

        return true;
    }

    bool MeshRouter::relay_wire_frame(core::TransportHandle const ingress_websocket_instance, core::DecodedDataFrame const &data_frame, MeshRoutingDecision const &relay_decision)
    {
        if (!relay_decision.has_remote_peers || relay_decision.target_remote_endpoints.empty())
            return true;

        if ((data_frame.raw_wire_pointer == nullptr) || (data_frame.raw_wire_length == 0) || (data_frame.wire_prefix_length > data_frame.raw_wire_length))
            return false;

        NodeIdentifier const &source_identifier = data_frame.source_identifier;
        uint64_t const sequence_number = data_frame.sequence_number;
        uint32_t const chunk_index = data_frame.chunk_index;
        uint32_t const total_chunks = data_frame.total_chunks;
        ReliabilityMode const chunk_mode = data_frame.reliability_mode;

        std::string const effective_subject = (!relay_decision.resolved_subject.empty() ? relay_decision.resolved_subject : std::string(data_frame.subject));
        std::shared_ptr<MessageDescriptor> const descriptor = this->m_context.mesh_core().wrap_relayed_wire_frame(data_frame.raw_wire_pointer, data_frame.raw_wire_length, data_frame.wire_prefix_length, source_identifier, sequence_number, chunk_index, total_chunks, chunk_mode, effective_subject, this->m_context.now());

        if (descriptor == nullptr)
        {
            if (chunk_mode == ReliabilityMode::UNRELIABLE)
                return true;

            if (ingress_websocket_instance != core::TransportHandle::INVALID)
            {
                core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
                PeerSession *const ingress_session = this->m_session_store.resolve_session(ingress_websocket_instance, session_websocket_instance);
                if (ingress_session != nullptr)
                    ingress_session->set_ingress_paused(true);
                else
                    this->m_context.reactor().pause_stream(ingress_websocket_instance);
            }
            return false;
        }

        this->m_saturated_peers_scratch.clear();
        core::TransportHandle ingress_session_websocket_instance = ingress_websocket_instance;
        if (ingress_websocket_instance != core::TransportHandle::INVALID)
            (void)this->m_session_store.resolve_session(ingress_websocket_instance, ingress_session_websocket_instance);

        bool const drop_stagnant = this->m_context.configuration().drop_stagnant_unreliable_on_peer_backpressure();
        uint32_t const stagnation_timeout = this->m_context.configuration().unreliable_stagnation_timeout_milliseconds();
        std::chrono::steady_clock::time_point const current_time = this->m_context.now();

        for (core::EndpointIdentifier const target_endpoint : relay_decision.target_remote_endpoints)
        {
            PeerSession *const target_session = this->m_session_store.find(target_endpoint);
            if ((target_session == nullptr) || !target_session->is_handshake_completed())
                continue;

            core::TransportHandle const target_websocket_instance = target_session->transport_handle();
            if ((target_websocket_instance == ingress_websocket_instance) || (target_websocket_instance == ingress_session_websocket_instance) || (target_session->remote_identifier() == source_identifier))
                continue;

            std::size_t const effective_maximum = MeshRouter::effective_peer_queue_limit(*target_session, this->m_context.configuration());
            if ((chunk_mode == ReliabilityMode::RELIABLE) && (target_session->pending_count() >= effective_maximum))
            {
                if (!target_session->is_sequence_dropped(source_identifier, sequence_number))
                    this->m_saturated_peers_scratch.push_back(target_websocket_instance);
                continue;
            }

            if (target_session->enqueue_chunk(descriptor, drop_stagnant, stagnation_timeout, current_time))
                target_session->request_write();
            else if ((chunk_mode == ReliabilityMode::RELIABLE) && !target_session->is_sequence_dropped(source_identifier, sequence_number))
                this->m_saturated_peers_scratch.push_back(target_websocket_instance);
        }

        if (!this->m_saturated_peers_scratch.empty() && (chunk_mode == ReliabilityMode::RELIABLE))
        {
            if (ingress_websocket_instance != core::TransportHandle::INVALID)
            {
                core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
                PeerSession *const ingress_session = this->m_session_store.resolve_session(ingress_websocket_instance, session_websocket_instance);
                if (ingress_session != nullptr)
                    ingress_session->set_ingress_paused(true);
                else
                    this->m_context.reactor().pause_stream(ingress_websocket_instance);
            }

            MeshPendingReliableRelay pending_relay;
            pending_relay.source_websocket_instance = ingress_websocket_instance;
            pending_relay.source_identifier = source_identifier;
            pending_relay.sequence_number = sequence_number;
            pending_relay.subject = effective_subject;
            if (chunk_index == 0)
                pending_relay.origin_timestamp_milliseconds = data_frame.timestamp_milliseconds;
            pending_relay.chunk_descriptors.push_back(descriptor);
            pending_relay.pending_peers.assign(this->m_saturated_peers_scratch.begin(), this->m_saturated_peers_scratch.end());
            pending_relay.creation_time = current_time;
            this->add_pending_relay(std::move(pending_relay));
        }

        return true;
    }

    void MeshRouter::relay_reassembled_shared_memory_message(Message const &reassembled_message, MeshRoutingDecision const &relay_decision, uint64_t const sequence_number, ReliabilityMode const reliability_mode)
    {
        if (!relay_decision.has_local_shared_memory_peers || !relay_decision.can_support_shared_memory || relay_decision.target_shared_memory_peers.empty() || (this->m_context.shared_memory_manager() == nullptr) || ((reassembled_message.payload_size > 0) && (reassembled_message.payload == nullptr)) || core::is_node_identifier_empty(reassembled_message.source_node_identifier) || (sequence_number == 0))
            return;

        std::vector<NodeIdentifier> active_shared_memory_targets = this->filter_shared_memory_targets(relay_decision.target_shared_memory_peers, reassembled_message.source_node_identifier, sequence_number, reassembled_message.subject, false);
        if (active_shared_memory_targets.empty())
            return;

        std::optional<uint64_t> const optional_offset = this->m_context.shared_memory_manager()->write_payload(reassembled_message.source_node_identifier, sequence_number, reassembled_message.payload.get(), reassembled_message.payload_size, active_shared_memory_targets, this->m_context.now());
        if (optional_offset.has_value())
        {
            this->m_transmitter.dispatch_shared_memory_signal(reassembled_message.source_node_identifier, sequence_number, optional_offset.value(), reassembled_message.payload_size, reassembled_message.subject, reliability_mode, reassembled_message.timestamp_milliseconds, active_shared_memory_targets);
            return;
        }

        if (reliability_mode == ReliabilityMode::RELIABLE)
        {
            std::shared_ptr<std::vector<uint8_t>> deferred_storage = (((reassembled_message.payload_size > 0) && (reassembled_message.payload != nullptr)) ? std::make_shared<std::vector<uint8_t>>(reassembled_message.payload.get(), (reassembled_message.payload.get() + reassembled_message.payload_size)) : std::make_shared<std::vector<uint8_t>>());

            MeshPendingReliableRelay pending_relay;
            pending_relay.source_identifier = reassembled_message.source_node_identifier;
            pending_relay.sequence_number = sequence_number;
            pending_relay.subject = reassembled_message.subject;
            pending_relay.origin_timestamp_milliseconds = reassembled_message.timestamp_milliseconds;
            pending_relay.deferred_payload_storage = std::move(deferred_storage);
            pending_relay.needs_shared_memory_write = true;
            pending_relay.deferred_shared_memory_target_peers = std::move(active_shared_memory_targets);
            pending_relay.creation_time = this->m_context.now();
            this->add_pending_relay(std::move(pending_relay));
        }
    }

    void MeshRouter::process_deferred_shared_memory_relay(MeshPendingReliableRelay &relay)
    {
        if (!relay.needs_shared_memory_write)
            return;

        bool const is_local_origin = (relay.source_identifier == this->m_context.node_identifier_bytes());
        relay.deferred_shared_memory_target_peers = this->filter_shared_memory_targets(relay.deferred_shared_memory_target_peers, relay.source_identifier, relay.sequence_number, relay.subject, is_local_origin);

        if (relay.deferred_shared_memory_target_peers.empty() || (relay.deferred_payload_storage == nullptr) || (this->m_context.shared_memory_manager() == nullptr) || !this->m_context.shared_memory_manager()->is_valid() || core::is_node_identifier_empty(this->m_context.machine_boot_identifier()))
        {
            relay.needs_shared_memory_write = false;
            relay.deferred_shared_memory_target_peers.clear();
            if (relay.pending_peers.empty() || !relay.chunk_descriptors.empty())
                relay.deferred_payload_storage.reset();
            return;
        }

        std::optional<uint64_t> const optional_offset = this->m_context.shared_memory_manager()->write_payload(relay.source_identifier, relay.sequence_number, relay.deferred_payload_storage->data(), relay.deferred_payload_storage->size(), relay.deferred_shared_memory_target_peers, this->m_context.now());
        if (optional_offset.has_value())
        {
            this->m_transmitter.dispatch_shared_memory_signal(relay.source_identifier, relay.sequence_number, optional_offset.value(), relay.deferred_payload_storage->size(), relay.subject, ReliabilityMode::RELIABLE, relay.origin_timestamp_milliseconds, relay.deferred_shared_memory_target_peers);
            relay.needs_shared_memory_write = false;
            relay.deferred_shared_memory_target_peers.clear();
            if (relay.pending_peers.empty() || !relay.chunk_descriptors.empty())
                relay.deferred_payload_storage.reset();
        }
    }

    void MeshRouter::drain_pending_reliable_relays()
    {
        if (this->m_pending_relays.empty())
            return;

        for (auto relay_iterator = this->m_pending_relays.begin(); relay_iterator != this->m_pending_relays.end();)
        {
            if (relay_iterator->needs_shared_memory_write)
                this->process_deferred_shared_memory_relay(*relay_iterator);

            if (!relay_iterator->pending_peers.empty() && (relay_iterator->deferred_payload_storage != nullptr) && relay_iterator->chunk_descriptors.empty())
            {
                relay_iterator->chunk_descriptors = this->m_context.mesh_core().slice_data_frames(relay_iterator->subject, relay_iterator->deferred_payload_storage->data(), relay_iterator->deferred_payload_storage->size(), ReliabilityMode::RELIABLE, relay_iterator->sequence_number, relay_iterator->origin_timestamp_milliseconds, this->m_context.now(), relay_iterator->source_identifier);
                for (std::shared_ptr<MessageDescriptor> const &chunk : relay_iterator->chunk_descriptors)
                    chunk->set_subject(relay_iterator->subject);
                if (!relay_iterator->chunk_descriptors.empty() && !relay_iterator->needs_shared_memory_write)
                    relay_iterator->deferred_payload_storage.reset();
            }

            if (!relay_iterator->pending_peers.empty() && !relay_iterator->chunk_descriptors.empty())
            {
                bool const is_local_origin = (relay_iterator->source_identifier == this->m_context.node_identifier_bytes());

                for (auto peer_iterator = relay_iterator->pending_peers.begin(); peer_iterator != relay_iterator->pending_peers.end();)
                {
                    PeerSession *const peer_session = this->m_session_store.find(*peer_iterator);
                    if ((peer_session == nullptr) || !peer_session->is_handshake_completed())
                    {
                        peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                        continue;
                    }

                    if (peer_session->is_sequence_dropped(relay_iterator->source_identifier, relay_iterator->sequence_number) || !MeshRouter::is_subject_allowed_for_peer(*peer_session, relay_iterator->subject, is_local_origin))
                    {
                        this->release_peer_shared_memory_lease_if_active(*peer_session, relay_iterator->source_identifier, relay_iterator->sequence_number);
                        peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                        continue;
                    }

                    std::vector<std::shared_ptr<MessageDescriptor>> missing_chunks;
                    missing_chunks.reserve(relay_iterator->chunk_descriptors.size());
                    for (std::shared_ptr<MessageDescriptor> const &chunk : relay_iterator->chunk_descriptors)
                    {
                        if ((chunk == nullptr) || peer_session->is_local_shared_memory())
                            continue;
                        if (!peer_session->contains_chunk(chunk))
                            missing_chunks.push_back(chunk);
                    }

                    if (missing_chunks.empty())
                    {
                        peer_session->request_write();
                        peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                        continue;
                    }

                    std::size_t const effective_maximum = MeshRouter::effective_peer_queue_limit(*peer_session, this->m_context.configuration());
                    if ((peer_session->pending_count() >= effective_maximum) || (missing_chunks.size() > (effective_maximum - peer_session->pending_count())))
                    {
                        ++peer_iterator;
                        continue;
                    }

                    if (peer_session->enqueue_sequence_atomic(missing_chunks, false, 0, this->m_context.now()))
                    {
                        peer_session->request_write();
                        peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                        continue;
                    }

                    if (peer_session->is_sequence_dropped(relay_iterator->source_identifier, relay_iterator->sequence_number))
                    {
                        this->release_peer_shared_memory_lease_if_active(*peer_session, relay_iterator->source_identifier, relay_iterator->sequence_number);
                        peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                        continue;
                    }

                    ++peer_iterator;
                }
            }

            if (relay_iterator->pending_peers.empty() && !relay_iterator->needs_shared_memory_write)
            {
                if (relay_iterator->deferred_acknowledgment_peer != core::TransportHandle::INVALID)
                {
                    this->m_transmitter.send_acknowledgment(relay_iterator->deferred_acknowledgment_peer, relay_iterator->sequence_number, relay_iterator->source_identifier);
                    relay_iterator->deferred_acknowledgment_peer = core::TransportHandle::INVALID;
                }

                core::TransportHandle const source_stream_instance = relay_iterator->source_websocket_instance;
                relay_iterator = this->m_pending_relays.erase(relay_iterator);
                this->resume_stream_if_unreferenced(source_stream_instance);
            }
            else
            {
                ++relay_iterator;
            }
        }
    }

    void MeshRouter::evict_stale_relays(std::chrono::steady_clock::time_point const current_time)
    {
        uint32_t const timeout_milliseconds = this->m_context.configuration().reliable_reassembly_timeout_milliseconds();

        std::vector<core::TransportHandle> candidate_streams_to_resume;
        for (auto relay_iterator = this->m_pending_relays.begin(); relay_iterator != this->m_pending_relays.end();)
        {
            auto const elapsed_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>((current_time - relay_iterator->creation_time)).count();
            if (elapsed_milliseconds >= timeout_milliseconds)
            {
                if (relay_iterator->deferred_acknowledgment_peer != core::TransportHandle::INVALID)
                {
                    this->m_transmitter.send_acknowledgment(relay_iterator->deferred_acknowledgment_peer, relay_iterator->sequence_number, relay_iterator->source_identifier);
                    relay_iterator->deferred_acknowledgment_peer = core::TransportHandle::INVALID;
                }
                if (relay_iterator->needs_shared_memory_write && (this->m_context.shared_memory_manager() != nullptr))
                    this->m_context.shared_memory_manager()->rollback_payload(relay_iterator->source_identifier, relay_iterator->sequence_number);
                if (relay_iterator->source_websocket_instance != core::TransportHandle::INVALID)
                    candidate_streams_to_resume.push_back(relay_iterator->source_websocket_instance);
                relay_iterator->chunk_descriptors.clear();
                relay_iterator->deferred_payload_storage.reset();
                relay_iterator = this->m_pending_relays.erase(relay_iterator);
            }
            else
            {
                ++relay_iterator;
            }
        }

        std::sort(candidate_streams_to_resume.begin(), candidate_streams_to_resume.end());
        candidate_streams_to_resume.erase(std::unique(candidate_streams_to_resume.begin(), candidate_streams_to_resume.end()), candidate_streams_to_resume.end());

        for (core::TransportHandle const source_stream_instance : candidate_streams_to_resume)
            this->resume_stream_if_unreferenced(source_stream_instance);

        this->resume_flow_controlled_streams();
    }

    bool MeshRouter::has_pending_relay_for_stream(core::TransportHandle const stream_handle, PeerSession const *const session) const noexcept
    {
        for (MeshPendingReliableRelay const &pending_relay : this->m_pending_relays)
            if ((pending_relay.source_websocket_instance == stream_handle) || ((session != nullptr) && ((pending_relay.source_websocket_instance == session->transport_handle()) || session->owns_stream(pending_relay.source_websocket_instance))))
                return true;
        return false;
    }

    void MeshRouter::resume_stream_if_unreferenced(core::TransportHandle const source_stream_instance)
    {
        if (source_stream_instance == core::TransportHandle::INVALID)
            return;

        core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
        PeerSession *const session = this->m_session_store.resolve_session(source_stream_instance, session_websocket_instance);

        if (!this->has_pending_relay_for_stream(source_stream_instance, session))
        {
            if (session != nullptr)
                session->set_ingress_paused(false);
            else
                this->m_context.reactor().resume_stream(source_stream_instance);
        }
    }

    void MeshRouter::resume_flow_controlled_streams()
    {
        double const current_saturation = this->m_context.mesh_core().core().arena_saturation_ratio();
        double const resume_threshold = this->m_context.configuration().flow_control_resume_threshold();
        if (current_saturation > resume_threshold)
            return;

        NetworkReactor &reactor = this->m_context.reactor();
        std::vector<core::TransportHandle> const currently_paused = reactor.paused_streams();

        for (core::TransportHandle const stream_websocket_instance : currently_paused)
        {
            core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
            PeerSession *const session = this->m_session_store.resolve_session(stream_websocket_instance, session_websocket_instance);
            if (!this->has_pending_relay_for_stream(stream_websocket_instance, session))
            {
                if (session != nullptr)
                    session->set_ingress_paused(false);
                else
                    reactor.resume_stream(stream_websocket_instance);
            }
        }
    }

    MeshPendingReliableRelay *MeshRouter::find_pending_relay(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        if ((sequence_number == 0) || core::is_node_identifier_empty(source_identifier))
            return nullptr;

        for (MeshPendingReliableRelay &relay_entry : this->m_pending_relays)
            if ((relay_entry.source_identifier == source_identifier) && (relay_entry.sequence_number == sequence_number))
                return &relay_entry;

        return nullptr;
    }

    void MeshRouter::record_or_update_pending_chunk(std::shared_ptr<MessageDescriptor> const &chunk_descriptor, core::TransportHandle const connection_websocket_instance, std::chrono::steady_clock::time_point const creation_time)
    {
        if (!chunk_descriptor || (connection_websocket_instance == core::TransportHandle::INVALID) || (chunk_descriptor->sequence_number() == 0) || core::is_node_identifier_empty(chunk_descriptor->source_node_identifier()))
            return;

        MeshPendingReliableRelay *const existing_relay = this->find_pending_relay(chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number());
        if (existing_relay != nullptr)
        {
            if (existing_relay->subject.empty() && !chunk_descriptor->subject().empty())
                existing_relay->subject = chunk_descriptor->subject();
            insert_chunk_descriptor_ordered(existing_relay->chunk_descriptors, chunk_descriptor);
            if (std::find(existing_relay->pending_peers.begin(), existing_relay->pending_peers.end(), connection_websocket_instance) == existing_relay->pending_peers.end())
                existing_relay->pending_peers.push_back(connection_websocket_instance);
            return;
        }

        MeshPendingReliableRelay pending_relay;
        pending_relay.source_identifier = chunk_descriptor->source_node_identifier();
        pending_relay.sequence_number = chunk_descriptor->sequence_number();
        pending_relay.subject = chunk_descriptor->subject();
        pending_relay.chunk_descriptors.push_back(chunk_descriptor);
        pending_relay.pending_peers.push_back(connection_websocket_instance);
        pending_relay.creation_time = creation_time;
        this->add_pending_relay(std::move(pending_relay));
    }

    void MeshRouter::add_pending_relay(MeshPendingReliableRelay relay)
    {
        if ((relay.sequence_number == 0) || core::is_node_identifier_empty(relay.source_identifier))
            return;

        auto const null_iterator = std::remove(relay.pending_peers.begin(), relay.pending_peers.end(), core::TransportHandle::INVALID);
        relay.pending_peers.erase(null_iterator, relay.pending_peers.end());

        for (auto peer_iterator = relay.pending_peers.begin(); peer_iterator != relay.pending_peers.end(); ++peer_iterator)
        {
            auto const duplicate_iterator = std::remove(std::next(peer_iterator), relay.pending_peers.end(), *peer_iterator);
            relay.pending_peers.erase(duplicate_iterator, relay.pending_peers.end());
        }

        auto const empty_target_iterator = std::remove_if(relay.deferred_shared_memory_target_peers.begin(), relay.deferred_shared_memory_target_peers.end(),
                                                          [](NodeIdentifier const &target_peer)
                                                          {
                                                              return core::is_node_identifier_empty(target_peer);
                                                          });
        relay.deferred_shared_memory_target_peers.erase(empty_target_iterator, relay.deferred_shared_memory_target_peers.end());

        for (auto target_iterator = relay.deferred_shared_memory_target_peers.begin(); target_iterator != relay.deferred_shared_memory_target_peers.end(); ++target_iterator)
        {
            auto const duplicate_target_iterator = std::remove(std::next(target_iterator), relay.deferred_shared_memory_target_peers.end(), *target_iterator);
            relay.deferred_shared_memory_target_peers.erase(duplicate_target_iterator, relay.deferred_shared_memory_target_peers.end());
        }

        if (relay.needs_shared_memory_write && relay.deferred_shared_memory_target_peers.empty())
            relay.needs_shared_memory_write = false;

        if (relay.pending_peers.empty() && !relay.needs_shared_memory_write && (relay.source_websocket_instance == core::TransportHandle::INVALID) && (relay.deferred_acknowledgment_peer == core::TransportHandle::INVALID))
            return;

        MeshPendingReliableRelay *const existing_relay = this->find_pending_relay(relay.source_identifier, relay.sequence_number);
        if (existing_relay != nullptr)
        {
            if ((existing_relay->source_websocket_instance == core::TransportHandle::INVALID) && (relay.source_websocket_instance != core::TransportHandle::INVALID))
                existing_relay->source_websocket_instance = relay.source_websocket_instance;
            if ((existing_relay->deferred_acknowledgment_peer == core::TransportHandle::INVALID) && (relay.deferred_acknowledgment_peer != core::TransportHandle::INVALID))
                existing_relay->deferred_acknowledgment_peer = relay.deferred_acknowledgment_peer;
            if (existing_relay->subject.empty() && !relay.subject.empty())
                existing_relay->subject = std::move(relay.subject);
            if ((existing_relay->origin_timestamp_milliseconds == 0) && (relay.origin_timestamp_milliseconds != 0))
                existing_relay->origin_timestamp_milliseconds = relay.origin_timestamp_milliseconds;
            if (relay.needs_shared_memory_write)
            {
                existing_relay->needs_shared_memory_write = true;
                for (NodeIdentifier const &target_peer : relay.deferred_shared_memory_target_peers)
                    if (!core::is_node_identifier_empty(target_peer) && (std::find(existing_relay->deferred_shared_memory_target_peers.begin(), existing_relay->deferred_shared_memory_target_peers.end(), target_peer) == existing_relay->deferred_shared_memory_target_peers.end()))
                        existing_relay->deferred_shared_memory_target_peers.push_back(target_peer);
            }
            if ((existing_relay->deferred_payload_storage == nullptr) && (relay.deferred_payload_storage != nullptr))
                existing_relay->deferred_payload_storage = std::move(relay.deferred_payload_storage);
            for (std::shared_ptr<MessageDescriptor> const &chunk : relay.chunk_descriptors)
                insert_chunk_descriptor_ordered(existing_relay->chunk_descriptors, chunk);
            for (core::TransportHandle const peer_instance : relay.pending_peers)
                if ((peer_instance != core::TransportHandle::INVALID) && (std::find(existing_relay->pending_peers.begin(), existing_relay->pending_peers.end(), peer_instance) == existing_relay->pending_peers.end()))
                    existing_relay->pending_peers.push_back(peer_instance);
            return;
        }

        std::vector<std::shared_ptr<MessageDescriptor>> ordered_chunks;
        ordered_chunks.reserve(relay.chunk_descriptors.size());
        for (std::shared_ptr<MessageDescriptor> const &chunk : relay.chunk_descriptors)
            insert_chunk_descriptor_ordered(ordered_chunks, chunk);
        relay.chunk_descriptors = std::move(ordered_chunks);

        this->m_pending_relays.push_back(std::move(relay));
    }

    void MeshRouter::purge_peer_references(core::TransportHandle const websocket_instance, std::vector<core::TransportHandle> const &active_stream_handles, NodeIdentifier const &disconnected_identifier)
    {
        auto matches_handle = [websocket_instance, &active_stream_handles](core::TransportHandle const candidate) noexcept -> bool
        {
            if (candidate == core::TransportHandle::INVALID)
                return false;
            return ((candidate == websocket_instance) || (std::find(active_stream_handles.begin(), active_stream_handles.end(), candidate) != active_stream_handles.end()));
        };

        for (MeshPendingReliableRelay &pending_relay : this->m_pending_relays)
        {
            if (matches_handle(pending_relay.source_websocket_instance))
                pending_relay.source_websocket_instance = core::TransportHandle::INVALID;
            if (matches_handle(pending_relay.deferred_acknowledgment_peer))
                pending_relay.deferred_acknowledgment_peer = core::TransportHandle::INVALID;

            auto const peer_position = std::remove_if(pending_relay.pending_peers.begin(), pending_relay.pending_peers.end(), matches_handle);
            pending_relay.pending_peers.erase(peer_position, pending_relay.pending_peers.end());

            if (pending_relay.pending_peers.empty() && !pending_relay.needs_shared_memory_write)
            {
                pending_relay.chunk_descriptors.clear();
                pending_relay.deferred_payload_storage.reset();
            }

            if (!core::is_node_identifier_empty(disconnected_identifier))
            {
                auto const target_peer_position = std::remove(pending_relay.deferred_shared_memory_target_peers.begin(), pending_relay.deferred_shared_memory_target_peers.end(), disconnected_identifier);
                pending_relay.deferred_shared_memory_target_peers.erase(target_peer_position, pending_relay.deferred_shared_memory_target_peers.end());

                if (pending_relay.deferred_shared_memory_target_peers.empty() && pending_relay.needs_shared_memory_write)
                {
                    pending_relay.needs_shared_memory_write = false;
                    if (pending_relay.pending_peers.empty())
                    {
                        pending_relay.chunk_descriptors.clear();
                        pending_relay.deferred_payload_storage.reset();
                    }
                }
            }
        }
    }

    void MeshRouter::prune_dropped_sequence_peer(NodeIdentifier const &source_identifier, uint64_t const sequence_number, core::TransportHandle const websocket_instance)
    {
        if ((websocket_instance == core::TransportHandle::INVALID) || (sequence_number == 0) || core::is_node_identifier_empty(source_identifier))
            return;

        MeshPendingReliableRelay *const pending_relay = this->find_pending_relay(source_identifier, sequence_number);
        if (pending_relay == nullptr)
            return;

        auto const peer_iterator = std::find(pending_relay->pending_peers.begin(), pending_relay->pending_peers.end(), websocket_instance);
        if (peer_iterator != pending_relay->pending_peers.end())
        {
            pending_relay->pending_peers.erase(peer_iterator);
            if (pending_relay->pending_peers.empty() && !pending_relay->needs_shared_memory_write)
            {
                pending_relay->chunk_descriptors.clear();
                pending_relay->deferred_payload_storage.reset();
                pending_relay->deferred_acknowledgment_peer = core::TransportHandle::INVALID;
            }
        }
    }

    void MeshRouter::rollback_broadcast_sequence(uint64_t const sequence_number, bool const rollback_shared_memory) noexcept
    {
        this->m_active_sequences.evict(sequence_number);
        if (rollback_shared_memory && (this->m_context.shared_memory_manager() != nullptr))
            this->m_context.shared_memory_manager()->rollback_payload(this->m_context.node_identifier_bytes(), sequence_number);
    }

    std::vector<MeshPendingReliableRelay> &MeshRouter::pending_reliable_relays() noexcept
    {
        return this->m_pending_relays;
    }

    std::vector<MeshPendingReliableRelay> const &MeshRouter::pending_reliable_relays() const noexcept
    {
        return this->m_pending_relays;
    }

    uint64_t MeshRouter::total_shared_memory_messages_received() const noexcept
    {
        return this->m_total_shared_memory_messages_received.load(std::memory_order_relaxed);
    }
} // namespace sss::communication
