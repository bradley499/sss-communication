#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/message_slicer.hpp"
#include "utility/node_identifier_utility.hpp"

#include <algorithm>

namespace sss::communication
{
    MeshDeferredRelayQueue::MeshDeferredRelayQueue(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue, ReliableRelayTracker &relay_tracker, OutboundServiceCallback service_outbound_queue_callback, AcknowledgmentSender acknowledgment_sender, SharedMemoryDescriptorFactory descriptor_factory)
        : m_context(context),
          m_reactor(reactor),
          m_session_store(session_store),
          m_descriptor_pool(descriptor_pool),
          m_outbound_queue(outbound_queue),
          m_relay_tracker(relay_tracker),
          m_service_outbound_queue_callback(std::move(service_outbound_queue_callback)),
          m_acknowledgment_sender(std::move(acknowledgment_sender)),
          m_descriptor_factory(std::move(descriptor_factory))
    {
    }

    void MeshDeferredRelayQueue::process_deferred_shared_memory_relay(MeshPendingReliableRelay &relay)
    {
        if (!relay.needs_shared_memory_write)
            return;

        std::vector<NodeIdentifier> active_shared_memory_targets;
        active_shared_memory_targets.reserve(relay.deferred_shared_memory_target_peers.size());
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            bool const is_local_origin = (relay.source_identifier == this->m_context.node_identifier_bytes());
            for (NodeIdentifier const &target_peer_identifier : relay.deferred_shared_memory_target_peers)
            {
                if (is_node_identifier_empty(target_peer_identifier))
                    continue;
                PeerSession *const target_session = this->m_session_store.find_by_identifier_locked(target_peer_identifier);
                if (target_session != nullptr)
                {
                    if (!target_session->is_handshake_completed() || !target_session->is_local_shared_memory() || target_session->is_sequence_dropped(relay.source_identifier, relay.sequence_number))
                        continue;
                    bool const is_subject_disallowed = (!relay.subject.empty() ? (is_local_origin ? !target_session->limit().outgoing.is_allowed(relay.subject) : !target_session->limit().passing.is_allowed(relay.subject)) : (is_local_origin ? target_session->limit().outgoing.has_restrictions() : (target_session->limit().passing.has_restrictions() || target_session->limit().passing.is_strict())));
                    if (is_subject_disallowed)
                        continue;
                }
                else if (!this->m_session_store.empty_locked())
                {
                    continue;
                }
                if (std::find(active_shared_memory_targets.begin(), active_shared_memory_targets.end(), target_peer_identifier) == active_shared_memory_targets.end())
                    active_shared_memory_targets.push_back(target_peer_identifier);
            }
        }
        relay.deferred_shared_memory_target_peers = std::move(active_shared_memory_targets);

        if (relay.deferred_shared_memory_target_peers.empty() || (relay.deferred_payload_storage == nullptr) || !this->m_descriptor_factory || (this->m_context.shared_memory_manager() == nullptr) || !this->m_context.shared_memory_manager()->is_valid() || is_node_identifier_empty(this->m_context.machine_boot_identifier()))
        {
            relay.needs_shared_memory_write = false;
            relay.deferred_shared_memory_target_peers.clear();
            if (relay.pending_peers.empty() || !relay.chunk_descriptors.empty())
                relay.deferred_payload_storage.reset();
            return;
        }

        auto const optional_offset = this->m_context.shared_memory_manager()->write_payload(relay.source_identifier, relay.sequence_number, relay.deferred_payload_storage->data(), relay.deferred_payload_storage->size(), relay.deferred_shared_memory_target_peers, this->m_context.now());

        if (optional_offset.has_value())
        {
            auto descriptor = this->m_descriptor_factory(relay.sequence_number, optional_offset.value(), relay.deferred_payload_storage->size(), relay.subject, relay.origin_timestamp_milliseconds, relay.source_identifier);
            if (descriptor == nullptr)
            {
                this->m_context.shared_memory_manager()->rollback_payload(relay.source_identifier, relay.sequence_number);
                return;
            }

            if (!this->m_outbound_queue.push(descriptor))
            {
                this->m_context.shared_memory_manager()->rollback_payload(relay.source_identifier, relay.sequence_number);
                return;
            }

            relay.needs_shared_memory_write = false;
            relay.deferred_shared_memory_target_peers.clear();
            if (relay.pending_peers.empty() || !relay.chunk_descriptors.empty())
                relay.deferred_payload_storage.reset();
        }
    }

    void MeshDeferredRelayQueue::drain()
    {
        bool queued_deferred_shared_memory_descriptor = false;
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            if (this->m_relay_tracker.pending_relays().empty())
                return;

            for (auto relay_iterator = this->m_relay_tracker.pending_relays().begin(); relay_iterator != this->m_relay_tracker.pending_relays().end();)
            {
                // Retry any shared memory relay write that failed earlier due to ring saturation.
                if (relay_iterator->needs_shared_memory_write)
                {
                    std::size_t const previous_outbound_size = this->m_outbound_queue.size();
                    this->process_deferred_shared_memory_relay(*relay_iterator);
                    if (!relay_iterator->needs_shared_memory_write && (this->m_outbound_queue.size() > previous_outbound_size))
                        queued_deferred_shared_memory_descriptor = true;
                }

                // Slice deferred wire chunks once arena slots become available, keeping payload storage if shared memory write still waits.
                if (!relay_iterator->pending_peers.empty() && (relay_iterator->deferred_payload_storage != nullptr) && relay_iterator->chunk_descriptors.empty())
                {
                    relay_iterator->chunk_descriptors = message_slicer::slice(this->m_context.arena(), relay_iterator->source_identifier, relay_iterator->subject, relay_iterator->deferred_payload_storage->data(), relay_iterator->deferred_payload_storage->size(), ReliabilityMode::RELIABLE, relay_iterator->sequence_number, relay_iterator->origin_timestamp_milliseconds, this->m_context.now(), this->m_descriptor_pool);
                    for (auto &chunk : relay_iterator->chunk_descriptors)
                    {
                        chunk->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);
                        chunk->set_subject(relay_iterator->subject);
                    }
                    if (!relay_iterator->chunk_descriptors.empty() && !relay_iterator->needs_shared_memory_write)
                        relay_iterator->deferred_payload_storage.reset();
                }

                // Attempt to enqueue missing sequence chunks atomically into each previously saturated remote peer.
                if (!relay_iterator->pending_peers.empty() && !relay_iterator->chunk_descriptors.empty())
                {
                    for (auto peer_iterator = relay_iterator->pending_peers.begin(); peer_iterator != relay_iterator->pending_peers.end();)
                    {
                        struct lws *peer_instance = *peer_iterator;
                        auto peer_session = this->m_session_store.find_locked(peer_instance);
                        if (peer_session && peer_session->is_handshake_completed())
                        {
                            bool const is_local_origin = (relay_iterator->source_identifier == this->m_context.node_identifier_bytes());
                            bool const is_subject_disallowed = (!relay_iterator->subject.empty() ? (is_local_origin ? !peer_session->limit().outgoing.is_allowed(relay_iterator->subject) : !peer_session->limit().passing.is_allowed(relay_iterator->subject)) : (is_local_origin ? peer_session->limit().outgoing.has_restrictions() : (peer_session->limit().passing.has_restrictions() || peer_session->limit().passing.is_strict())));
                            auto release_deferred_shared_memory_lease = [this, &relay_iterator, &peer_session]()
                            {
                                if (peer_session->is_local_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && !is_node_identifier_empty(peer_session->remote_identifier()))
                                {
                                    for (auto const &chunk : relay_iterator->chunk_descriptors)
                                    {
                                        if (chunk && (chunk->target_filter() != MessageDescriptor::TargetFilter::REMOTE_ONLY) && (chunk->chunk_index() == 0) && (chunk->total_chunks() == 1))
                                        {
                                            this->m_context.shared_memory_manager()->acknowledge_payload(relay_iterator->source_identifier, relay_iterator->sequence_number, peer_session->remote_identifier());
                                            break;
                                        }
                                    }
                                }
                            };

                            if (peer_session->is_sequence_dropped(relay_iterator->source_identifier, relay_iterator->sequence_number) || is_subject_disallowed)
                            {
                                release_deferred_shared_memory_lease();
                                peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                                continue;
                            }

                            std::vector<std::shared_ptr<MessageDescriptor>> missing_chunks;
                            missing_chunks.reserve(relay_iterator->chunk_descriptors.size());
                            for (auto const &chunk : relay_iterator->chunk_descriptors)
                            {
                                if (!chunk)
                                    continue;
                                if ((chunk->target_filter() == MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY) && !peer_session->is_local_shared_memory())
                                    continue;
                                if ((chunk->target_filter() == MessageDescriptor::TargetFilter::REMOTE_ONLY) && peer_session->is_local_shared_memory())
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

                            std::size_t const session_capacity = peer_session->maximum_pending_frames();
                            uint32_t const configured_maximum = this->m_context.configuration().maximum_pending_packets_per_peer();
                            std::size_t const effective_maximum = ((session_capacity < static_cast<std::size_t>(configured_maximum)) ? session_capacity : static_cast<std::size_t>(configured_maximum));
                            if ((peer_session->pending_count() >= effective_maximum) || (missing_chunks.size() > (effective_maximum - peer_session->pending_count())))
                            {
                                ++peer_iterator;
                                continue;
                            }

                            bool all_enqueued = true;
                            std::size_t enqueued_chunk_count = 0;
                            for (auto const &chunk : missing_chunks)
                            {
                                if (!peer_session->enqueue_chunk(chunk, false, 0, this->m_context.now()))
                                {
                                    all_enqueued = false;
                                    break;
                                }
                                ++enqueued_chunk_count;
                            }
                            if (all_enqueued)
                            {
                                peer_session->request_write();
                                peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                                continue;
                            }
                            else if (enqueued_chunk_count > 0)
                            {
                                while (peer_session->pop_chunk_for_sequence(relay_iterator->sequence_number, relay_iterator->source_identifier) != nullptr)
                                {
                                }
                            }
                            if (peer_session->is_sequence_dropped(relay_iterator->source_identifier, relay_iterator->sequence_number))
                            {
                                release_deferred_shared_memory_lease();
                                peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                                continue;
                            }
                        }
                        else
                        {
                            peer_iterator = relay_iterator->pending_peers.erase(peer_iterator);
                            continue;
                        }
                        ++peer_iterator;
                    }
                }

                // Once all local and remote targets complete, send the deferred ACK and unpause the ingress stream if no other relays wait on it.
                if (relay_iterator->pending_peers.empty() && !relay_iterator->needs_shared_memory_write)
                {
                    if (relay_iterator->deferred_acknowledgment_peer != nullptr)
                    {
                        if (this->m_acknowledgment_sender)
                            this->m_acknowledgment_sender(relay_iterator->deferred_acknowledgment_peer, relay_iterator->sequence_number, relay_iterator->source_identifier);
                        relay_iterator->deferred_acknowledgment_peer = nullptr;
                    }

                    struct lws *const source_stream_instance = relay_iterator->source_websocket_instance;
                    relay_iterator = this->m_relay_tracker.pending_relays().erase(relay_iterator);

                    if (source_stream_instance != nullptr)
                    {
                        struct lws *session_websocket_instance = nullptr;
                        PeerSession *session = this->m_session_store.resolve_session_locked(source_stream_instance, session_websocket_instance);

                        bool stream_still_pending = false;
                        for (auto const &remaining_relay : this->m_relay_tracker.pending_relays())
                        {
                            if ((remaining_relay.source_websocket_instance == source_stream_instance) || ((session != nullptr) && ((remaining_relay.source_websocket_instance == session->websocket_instance()) || session->owns_stream(remaining_relay.source_websocket_instance))))
                            {
                                stream_still_pending = true;
                                break;
                            }
                        }
                        if (!stream_still_pending)
                        {
                            if (session != nullptr)
                                session->set_ingress_paused(false);
                            else
                                this->m_reactor.resume_stream(source_stream_instance);
                        }
                    }
                }
                else
                {
                    ++relay_iterator;
                }
            }
        }

        if (queued_deferred_shared_memory_descriptor && this->m_service_outbound_queue_callback)
            this->m_service_outbound_queue_callback();
    }

    void MeshDeferredRelayQueue::evict_stale(std::chrono::steady_clock::time_point const current_time)
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        uint32_t const timeout_milliseconds = this->m_context.configuration().reliable_reassembly_timeout_milliseconds();

        std::vector<struct lws *> candidate_streams_to_resume;

        this->m_relay_tracker.evict_expired_relays(current_time, timeout_milliseconds,
                                                   [this, &candidate_streams_to_resume](MeshPendingReliableRelay &expired_relay)
                                                   {
                                                       if (expired_relay.deferred_acknowledgment_peer != nullptr)
                                                       {
                                                           if (this->m_acknowledgment_sender)
                                                               this->m_acknowledgment_sender(expired_relay.deferred_acknowledgment_peer, expired_relay.sequence_number, expired_relay.source_identifier);
                                                           expired_relay.deferred_acknowledgment_peer = nullptr;
                                                       }
                                                       if (expired_relay.needs_shared_memory_write && (this->m_context.shared_memory_manager() != nullptr))
                                                           this->m_context.shared_memory_manager()->rollback_payload(expired_relay.source_identifier, expired_relay.sequence_number);
                                                       if (expired_relay.source_websocket_instance != nullptr)
                                                           candidate_streams_to_resume.push_back(expired_relay.source_websocket_instance);
                                                       expired_relay.chunk_descriptors.clear();
                                                       expired_relay.deferred_payload_storage.reset();
                                                   });

        std::sort(candidate_streams_to_resume.begin(), candidate_streams_to_resume.end());
        candidate_streams_to_resume.erase(std::unique(candidate_streams_to_resume.begin(), candidate_streams_to_resume.end()), candidate_streams_to_resume.end());

        for (struct lws *const source_stream_instance : candidate_streams_to_resume)
        {
            struct lws *session_websocket_instance = nullptr;
            PeerSession *session = this->m_session_store.resolve_session_locked(source_stream_instance, session_websocket_instance);

            bool stream_still_pending = false;
            for (auto const &remaining_relay : this->m_relay_tracker.pending_relays())
            {
                if ((remaining_relay.source_websocket_instance == source_stream_instance) || ((session != nullptr) && ((remaining_relay.source_websocket_instance == session->websocket_instance()) || session->owns_stream(remaining_relay.source_websocket_instance))))
                {
                    stream_still_pending = true;
                    break;
                }
            }
            if (!stream_still_pending)
            {
                if (session != nullptr)
                    session->set_ingress_paused(false);
                else
                    this->m_reactor.resume_stream(source_stream_instance);
            }
        }
    }
} // namespace sss::communication
