#include "messaging/outbound_broadcast_pipeline.hpp"

#include "messaging/message_slicer.hpp"
#include "utility/hash_utility.hpp"
#include "utility/node_identifier_utility.hpp"

#include <libwebsockets.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <utility>

namespace sss::communication
{
    OutboundBroadcastPipeline::OutboundBroadcastPipeline(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> descriptor_pool, InboundMessageSink message_sink, ConnectionDestroyCallback connection_destroy_callback, RetryAcknowledgmentsCallback retry_acknowledgments_callback)
        : m_context(context),
          m_reactor(reactor),
          m_session_store(session_store),
          m_descriptor_pool(std::move(descriptor_pool)),
          m_outbound_queue(context.configuration().maximum_outbound_queue_depth()),
          m_central_registry(),
          m_next_sequence_number(1),
          m_sequence_subject_ring_mutex(),
          m_sequence_subject_ring(std::max<std::size_t>(2048, context.configuration().maximum_outbound_queue_depth())),
          m_relay_router(
              context, reactor, session_store, this->m_descriptor_pool, this->m_outbound_queue,
              [this]()
              {
                  this->service_outbound_queue();
              },
              std::move(message_sink), connection_destroy_callback),
          m_wire_transmitter(reactor, session_store, connection_destroy_callback),
          m_retry_acknowledgments_callback(std::move(retry_acknowledgments_callback)),
          m_connection_destroy_callback(std::move(connection_destroy_callback))
    {
    }

    bool OutboundBroadcastPipeline::broadcast(std::string const &subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode)
    {
        if (subject.empty() || (subject.size() > MAXIMUM_SUBJECT_LENGTH))
            return false;

        if ((payload_size > 0) && (payload_data == nullptr))
            return false;

        std::size_t const maximum_message_bytes = static_cast<std::size_t>(this->m_context.configuration().maximum_message_size_bytes());
        if (payload_size > maximum_message_bytes)
            return false;

        uint32_t const webtransport_effective_chunks = message_slicer::calculate_total_chunks(this->m_context.arena(), subject, payload_size, reliability_mode);
        if ((webtransport_effective_chunks == 0) || (webtransport_effective_chunks > message_slicer::MAXIMUM_SLICER_CHUNKS_PER_SEQUENCE))
            return false;

        bool has_local_shared_memory_peers = false;
        bool has_remote_peers = false;
        std::vector<NodeIdentifier> target_shared_memory_peers;

        bool const can_support_shared_memory = (this->m_context.configuration().prefer_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && this->m_context.shared_memory_manager()->is_valid() && !is_node_identifier_empty(this->m_context.machine_boot_identifier()));

        // Lock-free pre-flight admission checks using the routing snapshot before allocating sequence numbers or arena slots.
        auto snapshot = this->m_session_store.routing_snapshot();
        if ((snapshot == nullptr) || (snapshot->connected_peers.empty() && !this->m_session_store.empty()))
        {
            this->m_session_store.update_snapshot();
            snapshot = this->m_session_store.routing_snapshot();
        }

        if (snapshot != nullptr)
        {
            for (auto const &peer_target : snapshot->connected_peers)
            {
                if ((peer_target.remote_identifier == this->m_context.node_identifier_bytes()) || !peer_target.limit.outgoing.is_allowed(subject))
                    continue;

                uint32_t const pending_count = ((peer_target.pending_count_tracker != nullptr) ? peer_target.pending_count_tracker->load(std::memory_order_relaxed) : 0);

                uint32_t const configured_maximum = this->m_context.configuration().maximum_pending_packets_per_peer();
                std::size_t const effective_maximum = (((peer_target.maximum_pending_frames > 0) && (peer_target.maximum_pending_frames < static_cast<std::size_t>(configured_maximum))) ? peer_target.maximum_pending_frames : static_cast<std::size_t>(configured_maximum));
                if (can_support_shared_memory && peer_target.is_local_shared_memory)
                {
                    if (pending_count >= effective_maximum)
                        return false;
                    if (!is_node_identifier_empty(peer_target.remote_identifier))
                    {
                        has_local_shared_memory_peers = true;
                        if (std::find(target_shared_memory_peers.begin(), target_shared_memory_peers.end(), peer_target.remote_identifier) == target_shared_memory_peers.end())
                            target_shared_memory_peers.push_back(peer_target.remote_identifier);
                    }
                }
                else
                {
                    if ((pending_count >= effective_maximum) || (webtransport_effective_chunks > (effective_maximum - pending_count)))
                        return false;
                    has_remote_peers = true;
                }
            }
        }

        if (!has_local_shared_memory_peers && !has_remote_peers)
            return false;

        uint32_t const total_queue_chunks = ((has_local_shared_memory_peers ? 1 : 0) + (has_remote_peers ? webtransport_effective_chunks : 0));

        uint32_t const maximum_outbound_depth = this->m_context.configuration().maximum_outbound_queue_depth();
        if ((this->m_outbound_queue.size() >= maximum_outbound_depth) || (total_queue_chunks > (maximum_outbound_depth - this->m_outbound_queue.size())))
            return false;

        if ((reliability_mode == ReliabilityMode::RELIABLE) && this->m_central_registry.is_saturated())
        {
            this->m_central_registry.evict_unreferenced_sequences(
                [this](uint64_t const candidate_sequence)
                {
                    if (this->m_context.shared_memory_manager() != nullptr)
                        return this->m_context.shared_memory_manager()->has_active_lease(this->m_context.node_identifier_bytes(), candidate_sequence);
                    return false;
                });
            if (this->m_central_registry.is_saturated())
                return false;
        }

        uint64_t sequence_number = this->m_next_sequence_number.fetch_add(1, std::memory_order_relaxed);
        while (sequence_number == 0)
            sequence_number = this->m_next_sequence_number.fetch_add(1, std::memory_order_relaxed);

        std::shared_ptr<MessageDescriptor> shared_memory_chunk = nullptr;
        std::vector<std::shared_ptr<MessageDescriptor>> webtransport_chunks;

        // Dual-dispatch path: write one zero-copy shared memory lease for local peers and slice wire chunks only if remote peers exist.
        if (has_local_shared_memory_peers)
        {
            auto const optional_offset = this->m_context.shared_memory_manager()->write_payload(this->m_context.node_identifier_bytes(), sequence_number, payload_data, payload_size, target_shared_memory_peers, this->m_context.now());
            if (!optional_offset.has_value())
                return false;

            uint64_t const shared_memory_offset = optional_offset.value();
            int64_t const timestamp_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

            shared_memory_chunk = this->create_shared_memory_descriptor(sequence_number, shared_memory_offset, payload_size, subject, timestamp_milliseconds, this->m_context.node_identifier_bytes(), reliability_mode, (has_remote_peers ? MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY : MessageDescriptor::TargetFilter::ALL));
            if (shared_memory_chunk == nullptr)
            {
                this->rollback_broadcast_sequence(sequence_number, true);
                return false;
            }
        }

        if (has_remote_peers)
        {
            webtransport_chunks = this->slice_message(subject, payload_data, payload_size, reliability_mode, sequence_number);
            if (webtransport_chunks.empty() || (webtransport_chunks.size() != webtransport_effective_chunks))
            {
                this->rollback_broadcast_sequence(sequence_number, has_local_shared_memory_peers);
                return false;
            }
            for (auto const &chunk_descriptor : webtransport_chunks)
                chunk_descriptor->set_target_filter((has_local_shared_memory_peers ? MessageDescriptor::TargetFilter::REMOTE_ONLY : MessageDescriptor::TargetFilter::ALL));
        }

        std::vector<std::shared_ptr<MessageDescriptor>> outbound_batch;
        outbound_batch.reserve((((shared_memory_chunk != nullptr) ? 1 : 0) + webtransport_chunks.size()));

        if (shared_memory_chunk != nullptr)
            outbound_batch.push_back(std::move(shared_memory_chunk));

        for (auto &chunk_descriptor : webtransport_chunks)
            outbound_batch.push_back(std::move(chunk_descriptor));

        if (reliability_mode == ReliabilityMode::RELIABLE)
        {
            this->m_central_registry.register_sequence(sequence_number, outbound_batch,
                                                       [this](uint64_t const candidate_sequence)
                                                       {
                                                           if (this->m_context.shared_memory_manager() != nullptr)
                                                               return this->m_context.shared_memory_manager()->has_active_lease(this->m_context.node_identifier_bytes(), candidate_sequence);
                                                           return false;
                                                       });
        }

        // Record the sequence subject in a fixed ring buffer so continuation chunks look up filter rules without duplicating strings.
        {
            std::lock_guard<concurrency::Mutex> sequence_ring_lock(this->m_sequence_subject_ring_mutex);
            if (!this->m_sequence_subject_ring.empty())
            {
                std::size_t const subject_ring_index = static_cast<std::size_t>((sequence_number % this->m_sequence_subject_ring.size()));
                this->m_sequence_subject_ring[subject_ring_index].sequence_number = sequence_number;
                this->m_sequence_subject_ring[subject_ring_index].subject.assign(subject.data(), subject.size());
            }
        }

        if (!this->m_outbound_queue.push_batch(std::move(outbound_batch)))
        {
            this->rollback_broadcast_sequence(sequence_number, has_local_shared_memory_peers);
            return false;
        }

        this->m_reactor.request_poll();

        return true;
    }

    std::vector<std::shared_ptr<MessageDescriptor>> OutboundBroadcastPipeline::slice_message(std::string_view subject, uint8_t const *payload_data, std::size_t payload_size, ReliabilityMode reliability_mode, uint64_t sequence_number)
    {
        return message_slicer::slice(this->m_context.arena(), this->m_context.node_identifier_bytes(), subject, payload_data, payload_size, reliability_mode, sequence_number, this->m_context.now(), this->m_descriptor_pool);
    }

    void OutboundBroadcastPipeline::service_outbound_queue()
    {
        std::shared_ptr<MessageDescriptor> chunk_descriptor;
        if (!this->m_outbound_queue.pop(chunk_descriptor))
            return;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        do
        {
            if (!chunk_descriptor)
                continue;

            for (auto const &[connection_websocket_instance, peer_session] : this->m_session_store.sessions())
            {
                if (peer_session && peer_session->is_handshake_completed())
                {
                    if (peer_session->remote_identifier() == chunk_descriptor->source_node_identifier())
                        continue;

                    std::string message_subject = chunk_descriptor->subject();
                    bool const is_local_origin = (chunk_descriptor->source_node_identifier() == this->m_context.node_identifier_bytes());
                    if (message_subject.empty() && (chunk_descriptor->sequence_number() != 0))
                    {
                        if (is_local_origin)
                        {
                            auto const recorded_subject = this->lookup_sequence_subject(chunk_descriptor->sequence_number());
                            if (recorded_subject.has_value())
                                message_subject = recorded_subject.value();
                        }
                        else
                        {
                            MeshRelayDecision const decision = this->m_relay_router.evaluate_relay_targets(EndpointIdentifier::INVALID, chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number(), "");
                            message_subject = decision.relay_subject;
                        }
                    }

                    if ((chunk_descriptor->subject_hash() == 0ULL) && !message_subject.empty())
                        chunk_descriptor->set_subject_hash(hash_utility::compute_fnv1a_64(message_subject));

                    // Release any local shared memory lease if this peer will never consume the notification due to filters or dropped sequence state.
                    auto release_local_shared_memory_lease = [this, &chunk_descriptor, &peer_session]()
                    {
                        if (peer_session->is_local_shared_memory() && (chunk_descriptor->target_filter() != MessageDescriptor::TargetFilter::REMOTE_ONLY) && (chunk_descriptor->chunk_index() == 0) && (chunk_descriptor->total_chunks() == 1) && (this->m_context.shared_memory_manager() != nullptr) && !is_node_identifier_empty(peer_session->remote_identifier()))
                            this->m_context.shared_memory_manager()->acknowledge_payload(chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number(), peer_session->remote_identifier());
                    };

                    if (!message_subject.empty())
                    {
                        if (is_local_origin)
                        {
                            if (!peer_session->limit().outgoing.is_allowed(message_subject))
                            {
                                release_local_shared_memory_lease();
                                continue;
                            }
                        }
                        else if (!peer_session->limit().passing.is_allowed(message_subject))
                        {
                            release_local_shared_memory_lease();
                            continue;
                        }
                    }
                    else if (is_local_origin)
                    {
                        if (peer_session->limit().outgoing.has_restrictions())
                        {
                            release_local_shared_memory_lease();
                            continue;
                        }
                    }
                    else if (peer_session->limit().passing.has_restrictions() || peer_session->limit().passing.is_strict())
                    {
                        release_local_shared_memory_lease();
                        continue;
                    }

                    if ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY) && !peer_session->is_local_shared_memory())
                        continue;
                    if ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::REMOTE_ONLY) && peer_session->is_local_shared_memory())
                        continue;

                    if (peer_session->is_sequence_dropped(chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number()))
                    {
                        release_local_shared_memory_lease();
                        continue;
                    }

                    std::size_t const session_capacity = peer_session->maximum_pending_frames();
                    uint32_t const configured_maximum = this->m_context.configuration().maximum_pending_packets_per_peer();
                    std::size_t const effective_maximum = ((session_capacity < static_cast<std::size_t>(configured_maximum)) ? session_capacity : static_cast<std::size_t>(configured_maximum));
                    if (peer_session->pending_count() >= effective_maximum)
                    {
                        if (chunk_descriptor->reliability_mode() == ReliabilityMode::RELIABLE)
                        {
                            // Record blocked reliable chunks for retry on the next drain pass instead of overflowing the peer queue.
                            if (!peer_session->is_sequence_dropped(chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number()))
                            {
                                if (chunk_descriptor->subject().empty() && !message_subject.empty())
                                    chunk_descriptor->set_subject(message_subject);
                                this->m_relay_router.relay_tracker().record_or_update_pending_chunk(chunk_descriptor, connection_websocket_instance, this->m_context.now());
                            }
                            continue;
                        }
                    }

                    if (peer_session->enqueue_chunk(chunk_descriptor, this->m_context.configuration().drop_stagnant_unreliable_on_peer_backpressure(), this->m_context.configuration().unreliable_stagnation_timeout_milliseconds(), this->m_context.now()))
                    {
                        peer_session->request_write();
                    }
                    else if ((chunk_descriptor->reliability_mode() == ReliabilityMode::RELIABLE) && !peer_session->is_sequence_dropped(chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number()))
                    {
                        if (chunk_descriptor->subject().empty() && !message_subject.empty())
                            chunk_descriptor->set_subject(message_subject);
                        this->m_relay_router.relay_tracker().record_or_update_pending_chunk(chunk_descriptor, connection_websocket_instance, this->m_context.now());
                    }
                    else if (peer_session->is_sequence_dropped(chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number()))
                    {
                        release_local_shared_memory_lease();
                    }
                }
            }
        } while (this->m_outbound_queue.pop(chunk_descriptor));
    }

    void OutboundBroadcastPipeline::on_peer_writable(struct lws *websocket_instance)
    {
        this->m_wire_transmitter.pump_peer_transmission(websocket_instance);

        if (this->m_retry_acknowledgments_callback)
            this->m_retry_acknowledgments_callback();
        this->drain_pending_reliable_relays();
    }

    void OutboundBroadcastPipeline::rollback_broadcast_sequence(uint64_t const sequence_number, bool const has_local_shared_memory_peers)
    {
        if (sequence_number == 0)
            return;

        this->m_central_registry.evict_sequence(sequence_number);
        if (has_local_shared_memory_peers && (this->m_context.shared_memory_manager() != nullptr))
            this->m_context.shared_memory_manager()->rollback_payload(this->m_context.node_identifier_bytes(), sequence_number);
        {
            std::lock_guard<concurrency::Mutex> sequence_ring_lock(this->m_sequence_subject_ring_mutex);
            if (!this->m_sequence_subject_ring.empty())
            {
                std::size_t const subject_ring_index = static_cast<std::size_t>((sequence_number % this->m_sequence_subject_ring.size()));
                if (this->m_sequence_subject_ring[subject_ring_index].sequence_number == sequence_number)
                {
                    this->m_sequence_subject_ring[subject_ring_index].sequence_number = 0;
                    this->m_sequence_subject_ring[subject_ring_index].subject.clear();
                }
            }
        }
    }

    void OutboundBroadcastPipeline::drain_pending_reliable_relays()
    {
        this->m_relay_router.drain_pending_reliable_relays();
    }

    void OutboundBroadcastPipeline::evict_stale_relays(std::chrono::steady_clock::time_point const current_time)
    {
        this->m_relay_router.evict_stale_relays(current_time);
    }

    std::optional<std::string> OutboundBroadcastPipeline::lookup_sequence_subject(uint64_t const sequence_number) const noexcept
    {
        if (sequence_number == 0)
            return std::nullopt;

        std::lock_guard<concurrency::Mutex> sequence_ring_lock(this->m_sequence_subject_ring_mutex);
        if (this->m_sequence_subject_ring.empty())
            return std::nullopt;
        std::size_t const subject_ring_index = static_cast<std::size_t>((sequence_number % this->m_sequence_subject_ring.size()));
        if (this->m_sequence_subject_ring[subject_ring_index].sequence_number == sequence_number)
            return this->m_sequence_subject_ring[subject_ring_index].subject;
        return std::nullopt;
    }

    std::shared_ptr<MessageDescriptor> OutboundBroadcastPipeline::create_shared_memory_descriptor(uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string const &subject, int64_t const timestamp_milliseconds, NodeIdentifier const &source_identifier, ReliabilityMode const reliability_mode, MessageDescriptor::TargetFilter const filter)
    {
        return this->m_relay_router.create_shared_memory_descriptor(sequence_number, shared_memory_offset, payload_length, subject, timestamp_milliseconds, source_identifier, reliability_mode, filter);
    }

    CentralRegistry &OutboundBroadcastPipeline::central_registry() noexcept
    {
        return this->m_central_registry;
    }

    MeshRelayRouter &OutboundBroadcastPipeline::relay_router() noexcept
    {
        return this->m_relay_router;
    }

    MeshRelayRouter const &OutboundBroadcastPipeline::relay_router() const noexcept
    {
        return this->m_relay_router;
    }

    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &OutboundBroadcastPipeline::outbound_queue() noexcept
    {
        return this->m_outbound_queue;
    }

    std::shared_ptr<MessageDescriptorPool> const &OutboundBroadcastPipeline::descriptor_pool() const noexcept
    {
        return this->m_descriptor_pool;
    }

    void OutboundBroadcastPipeline::prune_dropped_sequence_peer(NodeIdentifier const &source_identifier, uint64_t const sequence_number, struct lws *websocket_instance)
    {
        this->m_relay_router.relay_tracker().prune_dropped_sequence_peer(source_identifier, sequence_number, websocket_instance);
        this->m_relay_router.drain_pending_reliable_relays();
    }

    void OutboundBroadcastPipeline::purge_peer_references(struct lws *websocket_instance, std::function<bool(struct lws *)> const &is_matching, NodeIdentifier const &peer_identifier)
    {
        this->m_relay_router.relay_tracker().purge_peer_references(websocket_instance, is_matching, peer_identifier);
    }
} // namespace sss::communication
