#include "messaging/mesh_shared_memory_relay_handler.hpp"

#include "messaging/mesh_relay_router.hpp"
#include "messaging/message_slicer.hpp"
#include "utility/node_identifier_utility.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <libwebsockets.h>

#include <algorithm>
#include <cstring>
#include <utility>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Zero-copy leading pre-padding bytes required by libwebsockets ahead of payload data.
         */
        constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = LWS_PRE;
    } // namespace

    MeshSharedMemoryRelayHandler::MeshSharedMemoryRelayHandler(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue, ReliableRelayTracker &relay_tracker, std::function<void()> service_outbound_queue_callback, std::function<void(Message, struct lws *)> message_sink, std::function<void(struct lws *)> connection_destroy_callback, std::function<void(struct lws *, uint64_t const, NodeIdentifier const &)> send_acknowledgment_callback)
        : m_context(context),
          m_reactor(reactor),
          m_session_store(session_store),
          m_descriptor_pool(descriptor_pool),
          m_outbound_queue(outbound_queue),
          m_relay_tracker(relay_tracker),
          m_service_outbound_queue_callback(std::move(service_outbound_queue_callback)),
          m_message_sink(std::move(message_sink)),
          m_connection_destroy_callback(std::move(connection_destroy_callback)),
          m_send_acknowledgment_callback(std::move(send_acknowledgment_callback)),
          m_total_shared_memory_messages_received(0)
    {
    }

    bool MeshSharedMemoryRelayHandler::handle_shared_memory_frame(struct lws *websocket_instance, PeerSession *session, proto::MeshFrame const &frame, proto::DataFrame const &data_frame, struct lws *stream_websocket_instance, MeshRelayDecision const &relay_decision)
    {
        if ((websocket_instance == nullptr) || (session == nullptr) || (data_frame.sequence_number() == 0))
            return false;

        NodeIdentifier immediate_peer_identifier = session->remote_identifier();
        uint64_t const sequence_number = data_frame.sequence_number();
        ReliabilityMode const chunk_mode = ((frame.mode() == proto::ReliabilityMode::RELIABLE) ? ReliabilityMode::RELIABLE : ReliabilityMode::UNRELIABLE);

        NodeIdentifier origin_identifier = immediate_peer_identifier;
        if (frame.source_universally_unique_identifier().size() == origin_identifier.size())
            std::memcpy(origin_identifier.data(), frame.source_universally_unique_identifier().data(), origin_identifier.size());

        if (origin_identifier == this->m_context.node_identifier_bytes())
        {
            // Acknowledge looped-back self-originated frames so our own shared memory lease clears.
            if (this->m_send_acknowledgment_callback)
                this->m_send_acknowledgment_callback(websocket_instance, sequence_number, origin_identifier);
            return true;
        }

        std::string const &incoming_subject = data_frame.subject();
        std::size_t const payload_length = static_cast<std::size_t>(data_frame.shared_memory_length());
        if ((incoming_subject.size() > MAXIMUM_SUBJECT_LENGTH) || (payload_length > this->m_context.configuration().maximum_message_size_bytes()))
        {
            this->m_reactor.disconnect(websocket_instance);
            if ((stream_websocket_instance != nullptr) && (stream_websocket_instance != websocket_instance))
            {
                this->m_reactor.disconnect(stream_websocket_instance);
                if (this->m_connection_destroy_callback)
                    this->m_connection_destroy_callback(stream_websocket_instance);
            }
            if (this->m_connection_destroy_callback)
                this->m_connection_destroy_callback(websocket_instance);
            return false;
        }

        std::shared_ptr<uint8_t const[]> shared_memory_reference = nullptr;
        if ((payload_length > 0) && (this->m_context.shared_memory_manager() != nullptr))
            shared_memory_reference = this->m_context.shared_memory_manager()->acquire_payload_reference(immediate_peer_identifier, sequence_number, data_frame.shared_memory_offset(), payload_length);

        if ((payload_length > 0) && (shared_memory_reference == nullptr))
        {
            // Fall back to wire transport for this peer and send an ACK so a dead segment lease does not stall the sender.
            session->set_is_local_shared_memory(false);
            if (this->m_send_acknowledgment_callback)
                this->m_send_acknowledgment_callback(websocket_instance, sequence_number, origin_identifier);
            return true;
        }

        std::shared_ptr<uint8_t const[]> payload_storage = ((payload_length > 0) ? std::move(shared_memory_reference) : nullptr);

        bool const has_local_shared_memory_peers = relay_decision.has_local_shared_memory_peers;
        bool const has_remote_peers = relay_decision.has_remote_peers;
        bool const can_support_shared_memory = relay_decision.can_support_shared_memory;
        std::unique_lock<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());

        // Dual-dispatch stage 1: gather downstream local shared memory peers permitted by split-horizon passing filters.
        std::vector<NodeIdentifier> target_local_shared_memory_peers;
        if (has_local_shared_memory_peers && can_support_shared_memory)
        {
            target_local_shared_memory_peers.reserve(relay_decision.target_local_shared_memory_peers.size());
            for (NodeIdentifier const &target_peer_identifier : relay_decision.target_local_shared_memory_peers)
            {
                if (is_node_identifier_empty(target_peer_identifier) || (target_peer_identifier == origin_identifier))
                    continue;
                PeerSession *const target_session = this->m_session_store.find_by_identifier_locked(target_peer_identifier);
                if (target_session != nullptr)
                {
                    if (!target_session->is_handshake_completed() || !target_session->is_local_shared_memory() || !target_session->limit().passing.is_allowed(incoming_subject) || target_session->is_sequence_dropped(origin_identifier, sequence_number))
                        continue;
                }
                else if (!this->m_session_store.empty_locked())
                {
                    continue;
                }
                if (std::find(target_local_shared_memory_peers.begin(), target_local_shared_memory_peers.end(), target_peer_identifier) == target_local_shared_memory_peers.end())
                    target_local_shared_memory_peers.push_back(target_peer_identifier);
            }
        }

        std::shared_ptr<MessageDescriptor> shared_memory_chunk = nullptr;
        std::vector<std::shared_ptr<MessageDescriptor>> remote_wire_chunks;
        bool needs_deferred_shared_memory = false;

        if (has_local_shared_memory_peers && can_support_shared_memory && (this->m_context.shared_memory_manager() != nullptr) && !target_local_shared_memory_peers.empty())
        {
            auto const optional_offset = this->m_context.shared_memory_manager()->write_payload(origin_identifier, sequence_number, payload_storage.get(), payload_length, target_local_shared_memory_peers, this->m_context.now());

            if (optional_offset.has_value())
            {
                uint64_t const relay_shared_memory_offset = optional_offset.value();
                shared_memory_chunk = this->create_shared_memory_descriptor(sequence_number, relay_shared_memory_offset, payload_length, incoming_subject, data_frame.timestamp_milliseconds(), origin_identifier, chunk_mode);
                if (shared_memory_chunk == nullptr)
                {
                    if (this->m_context.shared_memory_manager() != nullptr)
                        this->m_context.shared_memory_manager()->rollback_payload(origin_identifier, sequence_number);
                }
                else if (!this->m_outbound_queue.push(shared_memory_chunk))
                {
                    if (this->m_context.shared_memory_manager() != nullptr)
                        this->m_context.shared_memory_manager()->rollback_payload(origin_identifier, sequence_number);
                    shared_memory_chunk = nullptr;
                }
            }

            if ((shared_memory_chunk == nullptr) && (chunk_mode == ReliabilityMode::RELIABLE))
                needs_deferred_shared_memory = true;
        }

        // Dual-dispatch stage 2: slice the payload for downstream remote peers and classify ready vs. saturated queues.
        bool has_saturated_remote_peer = false;
        std::vector<struct lws *> saturated_peers;
        std::vector<struct lws *> ready_peers;
        if (has_remote_peers && ((payload_length == 0) || (payload_storage != nullptr)))
        {
            remote_wire_chunks = message_slicer::slice(this->m_context.arena(), origin_identifier, incoming_subject, payload_storage.get(), payload_length, chunk_mode, sequence_number, data_frame.timestamp_milliseconds(), this->m_context.now(), this->m_descriptor_pool);

            for (auto &remote_chunk : remote_wire_chunks)
            {
                remote_chunk->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);
                remote_chunk->set_subject(incoming_subject);
            }

            bool const filter_by_endpoint_targets = !relay_decision.remote_endpoint_targets.empty();
            if (remote_wire_chunks.empty() && (chunk_mode == ReliabilityMode::RELIABLE))
            {
                for (auto const &[target_websocket_instance, target_session] : this->m_session_store.sessions())
                {
                    if (target_session && target_session->is_handshake_completed() && !target_session->is_local_shared_memory() && (!filter_by_endpoint_targets || (std::find(relay_decision.remote_endpoint_targets.begin(), relay_decision.remote_endpoint_targets.end(), target_session->endpoint_identifier()) != relay_decision.remote_endpoint_targets.end())))
                    {
                        if ((target_websocket_instance != nullptr) && (target_websocket_instance != websocket_instance) && (target_session->remote_identifier() != origin_identifier) && target_session->limit().passing.is_allowed(incoming_subject) && !target_session->is_sequence_dropped(origin_identifier, sequence_number))
                            saturated_peers.push_back(target_websocket_instance);
                    }
                }
                if (!saturated_peers.empty())
                    has_saturated_remote_peer = true;
            }
            else if (!remote_wire_chunks.empty())
            {
                for (auto const &[target_websocket_instance, target_session] : this->m_session_store.sessions())
                {
                    if (target_session && target_session->is_handshake_completed() && !target_session->is_local_shared_memory() && (!filter_by_endpoint_targets || (std::find(relay_decision.remote_endpoint_targets.begin(), relay_decision.remote_endpoint_targets.end(), target_session->endpoint_identifier()) != relay_decision.remote_endpoint_targets.end())))
                    {
                        if ((target_websocket_instance == nullptr) || (target_websocket_instance == websocket_instance) || (target_session->remote_identifier() == origin_identifier) || !target_session->limit().passing.is_allowed(incoming_subject) || target_session->is_sequence_dropped(origin_identifier, sequence_number))
                            continue;
                        std::size_t const session_capacity = target_session->maximum_pending_frames();
                        uint32_t const configured_maximum = this->m_context.configuration().maximum_pending_packets_per_peer();
                        std::size_t const effective_maximum = ((session_capacity < static_cast<std::size_t>(configured_maximum)) ? session_capacity : static_cast<std::size_t>(configured_maximum));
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
                }

                if (!saturated_peers.empty())
                    has_saturated_remote_peer = true;
            }
        }

        if (!ready_peers.empty() && !remote_wire_chunks.empty())
        {
            for (struct lws *ready_target : ready_peers)
            {
                auto ready_session = this->m_session_store.find_locked(ready_target);
                if (ready_session && ready_session->is_handshake_completed())
                {
                    bool all_chunks_enqueued = true;
                    for (auto const &remote_chunk : remote_wire_chunks)
                    {
                        if (!ready_session->enqueue_chunk(remote_chunk, this->m_context.configuration().drop_stagnant_unreliable_on_peer_backpressure(), this->m_context.configuration().unreliable_stagnation_timeout_milliseconds(), this->m_context.now()))
                        {
                            all_chunks_enqueued = false;
                            if (chunk_mode == ReliabilityMode::RELIABLE)
                                break;
                        }
                    }

                    if (all_chunks_enqueued)
                    {
                        ready_session->request_write();
                    }
                    else if (chunk_mode == ReliabilityMode::RELIABLE)
                    {
                        while (ready_session->pop_chunk_for_sequence(sequence_number, origin_identifier) != nullptr)
                        {
                        }
                        if (!ready_session->is_sequence_dropped(origin_identifier, sequence_number))
                        {
                            saturated_peers.push_back(ready_target);
                            has_saturated_remote_peer = true;
                        }
                    }
                }
            }
        }

        // Preserve saturated reliable relay work in the tracker and suppress ACK until deferred delivery succeeds.
        if ((needs_deferred_shared_memory || has_saturated_remote_peer) && (chunk_mode == ReliabilityMode::RELIABLE))
        {
            MeshPendingReliableRelay pending_relay;
            pending_relay.source_websocket_instance = ((stream_websocket_instance != nullptr) ? stream_websocket_instance : websocket_instance);
            pending_relay.source_identifier = origin_identifier;
            pending_relay.sequence_number = sequence_number;
            pending_relay.subject = incoming_subject;
            pending_relay.origin_timestamp_milliseconds = data_frame.timestamp_milliseconds();
            pending_relay.creation_time = this->m_context.now();
            pending_relay.deferred_acknowledgment_peer = websocket_instance;

            if (needs_deferred_shared_memory || (has_saturated_remote_peer && remote_wire_chunks.empty()))
                pending_relay.deferred_payload_storage = (((payload_length > 0) && (payload_storage != nullptr)) ? std::make_shared<std::vector<uint8_t>>(payload_storage.get(), (payload_storage.get() + payload_length)) : std::make_shared<std::vector<uint8_t>>());

            if (needs_deferred_shared_memory)
            {
                pending_relay.needs_shared_memory_write = true;
                pending_relay.deferred_shared_memory_target_peers = target_local_shared_memory_peers;
            }

            if (has_saturated_remote_peer)
            {
                pending_relay.chunk_descriptors = remote_wire_chunks;
                pending_relay.pending_peers = std::move(saturated_peers);
            }

            this->m_relay_tracker.add_relay(std::move(pending_relay));
        }

        session_lock.unlock();

        // Deliver reassembled message to local facade (an empty payload is valid and has no storage)
        if ((payload_length == 0) || (payload_storage != nullptr))
        {
            Message completed_message;
            completed_message.subject = incoming_subject;
            completed_message.payload = payload_storage;
            completed_message.payload_size = payload_length;
            completed_message.source_node_identifier = origin_identifier;
            completed_message.timestamp_milliseconds = data_frame.timestamp_milliseconds();

            this->m_total_shared_memory_messages_received.fetch_add(1, std::memory_order_relaxed);
            if (this->m_message_sink)
                this->m_message_sink(std::move(completed_message), stream_websocket_instance);
        }

        if (!has_saturated_remote_peer && !needs_deferred_shared_memory)
        {
            if (this->m_send_acknowledgment_callback)
                this->m_send_acknowledgment_callback(websocket_instance, sequence_number, origin_identifier);
        }

        if (this->m_service_outbound_queue_callback && (shared_memory_chunk != nullptr))
            this->m_service_outbound_queue_callback();

        return true;
    }

    void MeshSharedMemoryRelayHandler::relay_reassembled_shared_memory_message(Message const &reassembled_message, MeshRelayDecision const &relay_decision, uint64_t const sequence_number, ReliabilityMode const reliability_mode)
    {
        if (!relay_decision.has_local_shared_memory_peers || !relay_decision.can_support_shared_memory || relay_decision.target_local_shared_memory_peers.empty() || (this->m_context.shared_memory_manager() == nullptr) || ((reassembled_message.payload_size > 0) && (reassembled_message.payload == nullptr)) || is_node_identifier_empty(reassembled_message.source_node_identifier) || (sequence_number == 0))
            return;

        std::vector<NodeIdentifier> active_shared_memory_targets;
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            active_shared_memory_targets.reserve(relay_decision.target_local_shared_memory_peers.size());
            for (NodeIdentifier const &target_peer_identifier : relay_decision.target_local_shared_memory_peers)
            {
                if (is_node_identifier_empty(target_peer_identifier) || (target_peer_identifier == reassembled_message.source_node_identifier))
                    continue;
                PeerSession *const target_session = this->m_session_store.find_by_identifier_locked(target_peer_identifier);
                if (target_session != nullptr)
                {
                    if (!target_session->is_handshake_completed() || !target_session->is_local_shared_memory() || (!reassembled_message.subject.empty() ? !target_session->limit().passing.is_allowed(reassembled_message.subject) : (target_session->limit().passing.has_restrictions() || target_session->limit().passing.is_strict())) || target_session->is_sequence_dropped(reassembled_message.source_node_identifier, sequence_number))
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
        if (active_shared_memory_targets.empty())
            return;

        bool relay_queued = false;

        auto const optional_offset = this->m_context.shared_memory_manager()->write_payload(reassembled_message.source_node_identifier, sequence_number, reassembled_message.payload.get(), reassembled_message.payload_size, active_shared_memory_targets, this->m_context.now());

        if (optional_offset.has_value())
        {
            auto shared_memory_descriptor = this->create_shared_memory_descriptor(sequence_number, optional_offset.value(), reassembled_message.payload_size, reassembled_message.subject, reassembled_message.timestamp_milliseconds, reassembled_message.source_node_identifier, reliability_mode);
            if (shared_memory_descriptor != nullptr)
            {
                if (this->m_outbound_queue.push(shared_memory_descriptor))
                {
                    relay_queued = true;
                    if (this->m_service_outbound_queue_callback)
                        this->m_service_outbound_queue_callback();
                }
                else
                {
                    this->m_context.shared_memory_manager()->rollback_payload(reassembled_message.source_node_identifier, sequence_number);
                }
            }
            else
            {
                this->m_context.shared_memory_manager()->rollback_payload(reassembled_message.source_node_identifier, sequence_number);
            }
        }

        if (!relay_queued && (reliability_mode == ReliabilityMode::RELIABLE))
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            auto deferred_storage = (((reassembled_message.payload_size > 0) && (reassembled_message.payload != nullptr)) ? std::make_shared<std::vector<uint8_t>>(reassembled_message.payload.get(), (reassembled_message.payload.get() + reassembled_message.payload_size)) : std::make_shared<std::vector<uint8_t>>());

            MeshPendingReliableRelay pending_relay;
            pending_relay.source_identifier = reassembled_message.source_node_identifier;
            pending_relay.sequence_number = sequence_number;
            pending_relay.subject = reassembled_message.subject;
            pending_relay.origin_timestamp_milliseconds = reassembled_message.timestamp_milliseconds;
            pending_relay.deferred_payload_storage = std::move(deferred_storage);
            pending_relay.needs_shared_memory_write = true;
            pending_relay.deferred_shared_memory_target_peers = std::move(active_shared_memory_targets);
            pending_relay.creation_time = this->m_context.now();
            this->m_relay_tracker.add_relay(std::move(pending_relay));
        }
    }

    std::shared_ptr<MessageDescriptor> MeshSharedMemoryRelayHandler::create_shared_memory_descriptor(uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string const &subject, int64_t const timestamp_milliseconds, NodeIdentifier const &source_identifier, ReliabilityMode const reliability_mode, MessageDescriptor::TargetFilter const filter)
    {
        if (this->m_descriptor_pool == nullptr)
            return nullptr;
        proto::MeshFrame frame;
        NodeIdentifier const effective_source_identifier = (is_node_identifier_empty(source_identifier) ? this->m_context.node_identifier_bytes() : source_identifier);
        frame.set_source_universally_unique_identifier(effective_source_identifier.data(), effective_source_identifier.size());

        frame.set_mode(((reliability_mode == ReliabilityMode::RELIABLE) ? proto::ReliabilityMode::RELIABLE : proto::ReliabilityMode::UNRELIABLE));

        proto::DataFrame *data_frame = frame.mutable_data();
        data_frame->set_sequence_number(sequence_number);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(1);
        data_frame->set_subject(subject);
        data_frame->set_timestamp_milliseconds(timestamp_milliseconds);
        data_frame->set_shared_memory_offset(shared_memory_offset);
        data_frame->set_shared_memory_length(payload_length);

        std::size_t const protobuf_size = frame.ByteSizeLong();
        std::size_t const varint_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
        std::size_t const total_wire_length = (varint_length + protobuf_size);

        SlotDescriptor slot = this->m_context.arena().acquire_slot(total_wire_length + LIBWEBSOCKETS_PRE_PADDING);
        if (!slot.is_valid())
            return nullptr;

        uint8_t *slot_buffer = slot.buffer_pointer();
        uint8_t *wire_destination = (slot_buffer + LIBWEBSOCKETS_PRE_PADDING);
        variable_length_integer_codec::encode_uint32(wire_destination, static_cast<uint32_t>(protobuf_size));

        uint8_t *protobuf_destination = (wire_destination + varint_length);
        frame.SerializeToArray(protobuf_destination, static_cast<int>(protobuf_size));

        auto descriptor = this->m_descriptor_pool->acquire_descriptor(std::move(slot), nullptr, LIBWEBSOCKETS_PRE_PADDING, total_wire_length, varint_length, protobuf_size, sequence_number, 0, 1, reliability_mode, this->m_context.now(), true, subject, effective_source_identifier);

        if (descriptor != nullptr)
            descriptor->set_target_filter(filter);

        return descriptor;
    }

    uint64_t MeshSharedMemoryRelayHandler::total_shared_memory_messages_received() const noexcept
    {
        return this->m_total_shared_memory_messages_received.load(std::memory_order_relaxed);
    }
} // namespace sss::communication
