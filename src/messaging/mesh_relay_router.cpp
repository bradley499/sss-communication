#include "messaging/mesh_relay_router.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <libwebsockets.h>

#include "messaging/mesh_routing_policy.hpp"
#include "messaging/message_slicer.hpp"
#include "utility/node_identifier_utility.hpp"
#include "utility/variable_length_integer_codec.hpp"

namespace
{
    /**
     * @brief Zero-copy leading pre-padding bytes required by libwebsockets ahead of payload data.
     */
    constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = LWS_PRE;
} // namespace

namespace sss::communication
{
    MeshRelayRouter::MeshRelayRouter(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue, OutboundServiceCallback service_outbound_queue_callback, InboundMessageSink message_sink, ConnectionDestroyCallback connection_destroy_callback, InboundSubjectLookup inbound_subject_lookup)
        : m_context(context),
          m_reactor(reactor),
          m_session_store(session_store),
          m_inbound_subject_lookup(std::move(inbound_subject_lookup)),
          m_descriptor_pool(descriptor_pool),
          m_outbound_queue(outbound_queue),
          m_service_outbound_queue_callback(std::move(service_outbound_queue_callback)),
          m_message_sink(std::move(message_sink)),
          m_connection_destroy_callback(std::move(connection_destroy_callback)),
          m_relay_tracker(),
          m_acknowledgment_coordinator(m_context, m_reactor, m_session_store, m_descriptor_pool, m_relay_tracker),
          m_deferred_relay_queue(
              m_context, m_reactor, m_session_store, m_descriptor_pool, m_outbound_queue, m_relay_tracker, m_service_outbound_queue_callback,
              [this](struct lws *peer_instance, uint64_t const sequence_number, NodeIdentifier const &source_identifier)
              {
                  this->send_acknowledgment_locked(peer_instance, sequence_number, source_identifier);
              },
              [this](uint64_t const sequence_number, uint64_t const offset, std::size_t const length, std::string const &subject, int64_t const timestamp, NodeIdentifier const &source_identifier)
              {
                  return this->create_shared_memory_descriptor(sequence_number, offset, length, subject, timestamp, source_identifier);
              }),
          m_shared_memory_relay_handler(m_context, m_reactor, m_session_store, m_descriptor_pool, m_outbound_queue, m_relay_tracker, m_service_outbound_queue_callback, m_message_sink, m_connection_destroy_callback,
                                        [this](struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier)
                                        {
                                            this->send_acknowledgment(websocket_instance, sequence_number, origin_identifier);
                                        })
    {
    }

    void MeshRelayRouter::set_inbound_subject_lookup(InboundSubjectLookup lookup) noexcept
    {
        this->m_inbound_subject_lookup = std::move(lookup);
    }

    MeshRelayDecision MeshRelayRouter::evaluate_relay_targets(EndpointIdentifier const ingress_endpoint, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject)
    {
        std::string effective_subject = subject;
        if (effective_subject.empty() && this->m_inbound_subject_lookup)
        {
            auto const stored_subject = this->m_inbound_subject_lookup(source_identifier, sequence_number);
            if (stored_subject.has_value())
                effective_subject = stored_subject.value();
        }

        bool const can_support_shared_memory = (this->m_context.configuration().prefer_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && this->m_context.shared_memory_manager()->is_valid() && !is_node_identifier_empty(this->m_context.machine_boot_identifier()));

        std::vector<RoutingPeerCandidate> peer_candidates;
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            peer_candidates.reserve(this->m_session_store.sessions().size());
            for (auto const &[peer_websocket_instance, peer_session] : this->m_session_store.sessions())
                if (peer_session)
                    peer_candidates.push_back(RoutingPeerCandidate{peer_session->endpoint_identifier(), peer_session->remote_identifier(), peer_session->is_local_shared_memory(), peer_session->is_handshake_completed(), peer_session->limit()});
        }

        RoutingEvaluationContext const evaluation_context{ingress_endpoint, source_identifier, sequence_number, effective_subject, can_support_shared_memory, std::move(peer_candidates)};

        MeshRoutingDecision const policy_decision = MeshRoutingPolicy::evaluate(evaluation_context);

        MeshRelayDecision decision;
        decision.relay_subject = policy_decision.resolved_subject;
        decision.can_support_shared_memory = policy_decision.can_support_shared_memory;
        decision.has_local_shared_memory_peers = policy_decision.has_local_shared_memory_peers;
        decision.target_local_shared_memory_peers = policy_decision.target_shared_memory_peers;
        decision.has_remote_peers = policy_decision.has_remote_peers;
        decision.remote_endpoint_targets = policy_decision.target_remote_endpoints;

        return decision;
    }

    MeshRelayDecision MeshRelayRouter::evaluate_relay_targets(struct lws *ingress_websocket_instance, NodeIdentifier const &source_identifier, uint64_t const sequence_number, std::string const &subject)
    {
        EndpointIdentifier ingress_endpoint = EndpointIdentifier::INVALID;
        if (ingress_websocket_instance != nullptr)
        {
            struct lws *session_websocket_instance = nullptr;
            auto const session = this->m_session_store.resolve_session(ingress_websocket_instance, session_websocket_instance);
            if (session != nullptr)
                ingress_endpoint = session->endpoint_identifier();
        }
        return this->evaluate_relay_targets(ingress_endpoint, source_identifier, sequence_number, subject);
    }

    bool MeshRelayRouter::handle_shared_memory_frame(struct lws *websocket_instance, PeerSession *session, proto::MeshFrame const &frame, proto::DataFrame const &data_frame, struct lws *stream_websocket_instance, MeshRelayDecision const &relay_decision)
    {
        if ((websocket_instance == nullptr) || (session == nullptr) || (data_frame.sequence_number() == 0))
            return false;

        return this->m_shared_memory_relay_handler.handle_shared_memory_frame(websocket_instance, session, frame, data_frame, stream_websocket_instance, relay_decision);
    }

    bool MeshRelayRouter::relay_wire_frame(struct lws *ingress_websocket_instance, proto::MeshFrame const &frame, proto::DataFrame const &data_frame, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const bytes_consumed, MeshRelayDecision const &relay_decision)
    {
        if (!relay_decision.has_remote_peers || relay_decision.remote_endpoint_targets.empty())
            return true;

        if ((raw_wire_bytes == nullptr) || (wire_bytes_length == 0) || (bytes_consumed > wire_bytes_length))
            return false;

        NodeIdentifier source_identifier{};
        if (frame.source_universally_unique_identifier().size() == source_identifier.size())
            std::memcpy(source_identifier.data(), frame.source_universally_unique_identifier().data(), source_identifier.size());

        uint64_t const sequence_number = data_frame.sequence_number();
        uint32_t const chunk_index = data_frame.chunk_index();
        uint32_t const total_chunks = data_frame.total_chunks();
        ReliabilityMode const chunk_mode = ((frame.mode() == proto::ReliabilityMode::RELIABLE) ? ReliabilityMode::RELIABLE : ReliabilityMode::UNRELIABLE);

        std::size_t const varint_length = bytes_consumed;
        std::size_t const total_wire_length = wire_bytes_length;

        SlotDescriptor slot = this->m_context.arena().acquire_slot(total_wire_length + LIBWEBSOCKETS_PRE_PADDING);
        if (!slot.is_valid() || (this->m_descriptor_pool == nullptr))
        {
            if (chunk_mode == ReliabilityMode::UNRELIABLE)
                return true;
            if (ingress_websocket_instance != nullptr)
            {
                struct lws *session_websocket_instance = nullptr;
                auto const ingress_session = this->m_session_store.resolve_session(ingress_websocket_instance, session_websocket_instance);
                if (ingress_session != nullptr)
                    ingress_session->set_ingress_paused(true);
                else
                    this->m_reactor.pause_stream(ingress_websocket_instance);
            }
            return false;
        }

        uint8_t *slot_buffer = slot.buffer_pointer();
        uint8_t *wire_destination = (slot_buffer + LIBWEBSOCKETS_PRE_PADDING);
        std::memcpy(wire_destination, raw_wire_bytes, total_wire_length);

        std::string const effective_subject = (!relay_decision.relay_subject.empty() ? relay_decision.relay_subject : data_frame.subject());

        auto descriptor = this->m_descriptor_pool->acquire_descriptor(std::move(slot), nullptr, LIBWEBSOCKETS_PRE_PADDING, total_wire_length, varint_length, (total_wire_length - varint_length), sequence_number, chunk_index, total_chunks, chunk_mode, this->m_context.now(), (chunk_index == (total_chunks - 1)), effective_subject, source_identifier);

        if (descriptor == nullptr)
        {
            if (chunk_mode == ReliabilityMode::UNRELIABLE)
                return true;
            if (ingress_websocket_instance != nullptr)
            {
                struct lws *session_websocket_instance = nullptr;
                auto const ingress_session = this->m_session_store.resolve_session(ingress_websocket_instance, session_websocket_instance);
                if (ingress_session != nullptr)
                    ingress_session->set_ingress_paused(true);
                else
                    this->m_reactor.pause_stream(ingress_websocket_instance);
            }
            return false;
        }

        std::vector<struct lws *> saturated_peers;
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            struct lws *ingress_session_websocket_instance = ingress_websocket_instance;
            if (ingress_websocket_instance != nullptr)
                (void)this->m_session_store.resolve_session_locked(ingress_websocket_instance, ingress_session_websocket_instance);
            for (EndpointIdentifier const target_endpoint : relay_decision.remote_endpoint_targets)
            {
                auto target_session = this->m_session_store.find_locked(target_endpoint);
                if (target_session && target_session->is_handshake_completed())
                {
                    struct lws *const target_websocket_instance = target_session->websocket_instance();
                    if ((target_websocket_instance == ingress_websocket_instance) || (target_websocket_instance == ingress_session_websocket_instance) || (target_session->remote_identifier() == source_identifier))
                        continue;

                    std::size_t const session_capacity = target_session->maximum_pending_frames();
                    uint32_t const configured_maximum = this->m_context.configuration().maximum_pending_packets_per_peer();
                    std::size_t const effective_maximum = ((session_capacity < static_cast<std::size_t>(configured_maximum)) ? session_capacity : static_cast<std::size_t>(configured_maximum));
                    if ((chunk_mode == ReliabilityMode::RELIABLE) && (target_session->pending_count() >= effective_maximum))
                    {
                        if (!target_session->is_sequence_dropped(source_identifier, sequence_number))
                            saturated_peers.push_back(target_websocket_instance);
                    }
                    else if (target_session->enqueue_chunk(descriptor, this->m_context.configuration().drop_stagnant_unreliable_on_peer_backpressure(), this->m_context.configuration().unreliable_stagnation_timeout_milliseconds(), this->m_context.now()))
                    {
                        target_session->request_write();
                    }
                    else
                    {
                        if ((chunk_mode == ReliabilityMode::RELIABLE) && !target_session->is_sequence_dropped(source_identifier, sequence_number))
                            saturated_peers.push_back(target_websocket_instance);
                    }
                }
            }

            if (!saturated_peers.empty() && (chunk_mode == ReliabilityMode::RELIABLE))
            {
                if (ingress_websocket_instance != nullptr)
                {
                    struct lws *session_websocket_instance = nullptr;
                    auto const ingress_session = this->m_session_store.resolve_session_locked(ingress_websocket_instance, session_websocket_instance);
                    if (ingress_session != nullptr)
                        ingress_session->set_ingress_paused(true);
                    else
                        this->m_reactor.pause_stream(ingress_websocket_instance);
                }

                MeshPendingReliableRelay pending_relay;
                pending_relay.source_websocket_instance = ingress_websocket_instance;
                pending_relay.source_identifier = source_identifier;
                pending_relay.sequence_number = sequence_number;
                pending_relay.subject = effective_subject;
                if (chunk_index == 0)
                    pending_relay.origin_timestamp_milliseconds = data_frame.timestamp_milliseconds();
                pending_relay.chunk_descriptors.push_back(descriptor);
                pending_relay.pending_peers = std::move(saturated_peers);
                pending_relay.creation_time = this->m_context.now();
                this->m_relay_tracker.add_relay(std::move(pending_relay));
            }
        }

        return true;
    }

    void MeshRelayRouter::relay_reassembled_shared_memory_message(Message const &reassembled_message, MeshRelayDecision const &relay_decision, uint64_t const sequence_number, ReliabilityMode const reliability_mode)
    {
        this->m_shared_memory_relay_handler.relay_reassembled_shared_memory_message(reassembled_message, relay_decision, sequence_number, reliability_mode);
    }

    void MeshRelayRouter::drain_pending_reliable_relays()
    {
        this->m_deferred_relay_queue.drain();
    }

    void MeshRelayRouter::evict_stale_relays(std::chrono::steady_clock::time_point const current_time)
    {
        this->m_deferred_relay_queue.evict_stale(current_time);
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            this->resume_flow_controlled_streams_locked();
        }
    }

    void MeshRelayRouter::resume_flow_controlled_streams_locked()
    {
        this->m_acknowledgment_coordinator.resume_flow_controlled_streams_locked();
    }

    void MeshRelayRouter::resume_flow_controlled_streams()
    {
        this->m_acknowledgment_coordinator.resume_flow_controlled_streams();
    }

    void MeshRelayRouter::send_acknowledgment(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier)
    {
        this->m_acknowledgment_coordinator.send_acknowledgment(websocket_instance, sequence_number, origin_identifier);
    }

    void MeshRelayRouter::send_acknowledgment_locked(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier)
    {
        this->m_acknowledgment_coordinator.send_acknowledgment_locked(websocket_instance, sequence_number, origin_identifier);
    }

    void MeshRelayRouter::retry_pending_acknowledgments()
    {
        this->m_acknowledgment_coordinator.retry_pending_acknowledgments();
    }

    std::shared_ptr<MessageDescriptor> MeshRelayRouter::create_shared_memory_descriptor(uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string const &subject, int64_t const timestamp_milliseconds, NodeIdentifier const &source_identifier, ReliabilityMode const reliability_mode, MessageDescriptor::TargetFilter const filter)
    {
        return this->m_shared_memory_relay_handler.create_shared_memory_descriptor(sequence_number, shared_memory_offset, payload_length, subject, timestamp_milliseconds, source_identifier, reliability_mode, filter);
    }

    ReliableRelayTracker &MeshRelayRouter::relay_tracker() noexcept
    {
        return this->m_relay_tracker;
    }

    std::vector<MeshPendingReliableRelay> &MeshRelayRouter::pending_reliable_relays() noexcept
    {
        return this->m_relay_tracker.pending_relays();
    }

    std::vector<MeshPendingReliableRelay> const &MeshRelayRouter::pending_reliable_relays() const noexcept
    {
        return this->m_relay_tracker.pending_relays();
    }

    std::vector<MeshPendingAcknowledgment> &MeshRelayRouter::pending_acknowledgments() noexcept
    {
        return this->m_relay_tracker.pending_acknowledgments();
    }

    uint64_t MeshRelayRouter::total_shared_memory_messages_received() const noexcept
    {
        return this->m_shared_memory_relay_handler.total_shared_memory_messages_received();
    }
} // namespace sss::communication
