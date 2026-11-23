#include "messaging/mesh_ingress_dispatcher.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <libwebsockets.h>

#include "utility/node_identifier_utility.hpp"
#include "utility/variable_length_integer_codec.hpp"

namespace
{
    /**
     * @brief Buffer capacity in bytes for formatted peer IPv4 or IPv6 address strings.
     */
    constexpr std::size_t PEER_STRING_BUFFER_SIZE = 128;

    /**
     * @brief Maximum permitted wire byte length for a peer handshake frame.
     */
    constexpr std::size_t MAXIMUM_HANDSHAKE_BYTES = 1024;

    /**
     * @brief Zero-copy leading pre-padding bytes required by libwebsockets ahead of payload data.
     */
    constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = LWS_PRE;

    /**
     * @brief Character length of the "::ffff:" IPv4-mapped IPv6 address prefix.
     */
    constexpr std::size_t IPV4_MAPPED_IPV6_PREFIX_LENGTH = 7;
} // namespace

namespace sss::communication
{
    MeshIngressDispatcher::MeshIngressDispatcher(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, StreamFrameDecoder &stream_frame_decoder, CentralRegistry &central_registry, SequenceCacheTable &drop_table, SequenceCacheTable &deduplication_cache, ReassemblyManager &reassembly_manager, MeshRelayRouter &relay_router, InboundMessageSink message_sink, HandshakeCallback send_handshake_callback, ConnectionDestroyCallback connection_destroy_callback, DropCallbackAttachment attach_drop_callback, SubjectLookupCallback lookup_subject_callback, InboundCapacityQuery capacity_query)
        : m_context(context),
          m_reactor(reactor),
          m_session_store(session_store),
          m_stream_frame_decoder(stream_frame_decoder),
          m_drop_sequence_cache(drop_table),
          m_deduplication_sequence_cache(deduplication_cache),
          m_reassembly_manager(reassembly_manager),
          m_relay_router(relay_router),
          m_message_sink(std::move(message_sink)),
          m_attach_drop_callback(std::move(attach_drop_callback)),
          m_lookup_subject_callback(std::move(lookup_subject_callback)),
          m_capacity_query(std::move(capacity_query)),
          m_handshake_coordinator(context, reactor, session_store, central_registry, std::move(send_handshake_callback), std::move(connection_destroy_callback), this->m_attach_drop_callback, this->m_lookup_subject_callback)
    {
    }

    void MeshIngressDispatcher::handle_incoming_payload(struct lws *websocket_instance, uint8_t const *inbound_payload, std::size_t const payload_length)
    {
        if ((websocket_instance == nullptr) || (inbound_payload == nullptr) || (payload_length == 0))
            return;

        struct lws *session_websocket_instance = nullptr;
        PeerSession *session = nullptr;
        std::vector<std::pair<Message, struct lws *>> completed_messages_to_deliver;
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            session = this->m_session_store.resolve_session_locked(websocket_instance, session_websocket_instance);
            if (session == nullptr)
            {
                char peer_name[PEER_STRING_BUFFER_SIZE] = {0};
                if (this->m_reactor.is_active_handle(session_websocket_instance))
                    lws_get_peer_simple(session_websocket_instance, peer_name, sizeof(peer_name));
                std::string peer_address_string = peer_name;
                if (peer_address_string.rfind("::ffff:", 0) == 0)
                    peer_address_string = peer_address_string.substr(IPV4_MAPPED_IPV6_PREFIX_LENGTH);
                auto new_session = std::make_unique<PeerSession>(session_websocket_instance, peer_address_string, false, this->m_context.configuration().maximum_pending_packets_per_peer(), PeerLimit{}, this->m_context.configuration().reliable_stream_pool_size());
                if (this->m_attach_drop_callback)
                    this->m_attach_drop_callback(new_session.get());
                session = this->m_session_store.insert_locked(session_websocket_instance, std::move(new_session));
            }

            std::size_t const maximum_allowed_frame_bytes = (std::max<std::size_t>(this->m_context.configuration().buffer_size_bytes(), MAXIMUM_HANDSHAKE_BYTES) + StreamFrameDecoder::DEFAULT_SAFETY_MARGIN_BYTES);

            auto terminate_violating_session = [this, websocket_instance, session_websocket_instance]()
            {
                this->disconnect_and_destroy_streams(session_websocket_instance, websocket_instance);
            };

            session->decode_inbound_stream(
                this->m_stream_frame_decoder, websocket_instance, session_websocket_instance, inbound_payload, payload_length, maximum_allowed_frame_bytes,
                [this, websocket_instance, session_websocket_instance, &completed_messages_to_deliver](uint8_t const *frame_payload_pointer, std::size_t const frame_payload_length, uint8_t const *raw_wire_pointer, std::size_t const raw_wire_length, std::size_t const prefix_bytes) -> bool
                {
                    PeerSession *const target_session = this->m_session_store.find_locked(session_websocket_instance);
                    if (target_session == nullptr)
                        return false;

                    if (!this->process_incoming_frame(session_websocket_instance, target_session, frame_payload_pointer, frame_payload_length, raw_wire_pointer, raw_wire_length, prefix_bytes, websocket_instance, completed_messages_to_deliver))
                        return false;

                    return (this->m_session_store.find_locked(session_websocket_instance) != nullptr);
                },
                terminate_violating_session);
        }

        for (auto &message_delivery_entry : completed_messages_to_deliver)
            if (this->m_message_sink)
                this->m_message_sink(std::move(message_delivery_entry.first), message_delivery_entry.second);
    }

    bool MeshIngressDispatcher::process_incoming_frame(struct lws *websocket_instance, PeerSession *session, uint8_t const *raw_frame_bytes, std::size_t const frame_length, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const bytes_consumed, struct lws *stream_websocket_instance)
    {
        std::vector<std::pair<Message, struct lws *>> completed_messages_to_deliver;
        bool const success = this->process_incoming_frame(websocket_instance, session, raw_frame_bytes, frame_length, raw_wire_bytes, wire_bytes_length, bytes_consumed, stream_websocket_instance, completed_messages_to_deliver);

        for (auto &message_delivery_entry : completed_messages_to_deliver)
            if (this->m_message_sink)
                this->m_message_sink(std::move(message_delivery_entry.first), message_delivery_entry.second);

        return success;
    }

    bool MeshIngressDispatcher::process_incoming_frame(struct lws *websocket_instance, PeerSession *session, uint8_t const *raw_frame_bytes, std::size_t const frame_length, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const bytes_consumed, struct lws *stream_websocket_instance, std::vector<std::pair<Message, struct lws *>> &completed_messages_to_deliver)
    {
        if ((raw_frame_bytes == nullptr) || (frame_length == 0))
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        proto::MeshFrame mesh_frame;
        if (!mesh_frame.ParseFromArray(raw_frame_bytes, static_cast<int>(frame_length)))
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        if (mesh_frame.source_universally_unique_identifier().size() != NODE_IDENTIFIER_BYTE_LENGTH)
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        NodeIdentifier source_identifier{};
        std::memcpy(source_identifier.data(), mesh_frame.source_universally_unique_identifier().data(), NODE_IDENTIFIER_BYTE_LENGTH);
        if (is_node_identifier_empty(source_identifier))
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        if (mesh_frame.has_handshake())
            return this->m_handshake_coordinator.handle_handshake(websocket_instance, stream_websocket_instance, session, source_identifier, mesh_frame, wire_bytes_length);

        // Non-handshake frames require completed handshake
        if ((session == nullptr) || !session->is_handshake_completed())
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        if (mesh_frame.has_acknowledgment())
        {
            // Release this peer's read lease on our local shared memory segment and advance any blocked reliable relays.
            uint64_t const acknowledged_sequence = mesh_frame.acknowledgment().sequence_number();
            if (acknowledged_sequence == 0)
                return true;
            if (this->m_context.shared_memory_manager() != nullptr)
            {
                NodeIdentifier origin_identifier = this->m_context.node_identifier_bytes();
                if (mesh_frame.acknowledgment().has_origin_universally_unique_identifier() && (mesh_frame.acknowledgment().origin_universally_unique_identifier().size() == NODE_IDENTIFIER_BYTE_LENGTH))
                    std::memcpy(origin_identifier.data(), mesh_frame.acknowledgment().origin_universally_unique_identifier().data(), NODE_IDENTIFIER_BYTE_LENGTH);
                NodeIdentifier const peer_identifier = ((!is_node_identifier_empty(session->remote_identifier())) ? session->remote_identifier() : source_identifier);
                this->m_context.shared_memory_manager()->acknowledge_payload(origin_identifier, acknowledged_sequence, peer_identifier);
                this->m_relay_router.drain_pending_reliable_relays();
            }
            return true;
        }

        if (mesh_frame.has_data())
        {
            auto const &data_frame = mesh_frame.data();
            uint64_t const sequence_number = data_frame.sequence_number();
            uint32_t const chunk_index = data_frame.chunk_index();
            uint32_t const total_chunks = data_frame.total_chunks();
            ReliabilityMode const chunk_mode = ((mesh_frame.mode() == proto::ReliabilityMode::RELIABLE) ? ReliabilityMode::RELIABLE : ReliabilityMode::UNRELIABLE);
            struct lws *effective_stream = ((stream_websocket_instance != nullptr) ? stream_websocket_instance : websocket_instance);
            bool const is_shared_memory_frame = ((data_frame.has_shared_memory_offset() && data_frame.has_shared_memory_length()) || (data_frame.has_shared_memory_length() && (data_frame.shared_memory_length() > 0)));

            // Acknowledge invalid shared memory frames immediately so the sender never leaks its shared memory lease.
            if ((sequence_number == 0) || (total_chunks == 0) || (chunk_index >= total_chunks) || (total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE))
            {
                if (is_shared_memory_frame && (sequence_number != 0))
                    this->m_relay_router.send_acknowledgment(websocket_instance, sequence_number, source_identifier);
                return true;
            }

            if ((chunk_index == 0) || is_shared_memory_frame)
            {
                if (!data_frame.has_subject() || data_frame.subject().empty() || (data_frame.subject().size() > MAXIMUM_SUBJECT_LENGTH))
                {
                    if (is_shared_memory_frame)
                    {
                        this->m_relay_router.send_acknowledgment(websocket_instance, sequence_number, source_identifier);
                    }
                    else
                    {
                        if (chunk_mode == ReliabilityMode::UNRELIABLE)
                            this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
                        this->m_reassembly_manager.evict_sequence(source_identifier, sequence_number);
                        this->m_reassembly_manager.purge_strict_sequence(source_identifier, sequence_number);
                    }
                    return true;
                }
            }
            else if (data_frame.has_subject())
            {
                return true;
            }

            if (this->m_drop_sequence_cache.contains(source_identifier, sequence_number) || ((session != nullptr) && session->is_sequence_dropped(source_identifier, sequence_number)))
            {
                if (is_shared_memory_frame)
                    this->m_relay_router.send_acknowledgment(websocket_instance, sequence_number, source_identifier);
                else
                    this->m_reassembly_manager.purge_strict_sequence(source_identifier, sequence_number);
                return true;
            }

            std::optional<std::string> resolved_incoming_subject;
            if ((chunk_index == 0) || is_shared_memory_frame)
                resolved_incoming_subject = data_frame.subject();
            else
                resolved_incoming_subject = this->m_reassembly_manager.get_subject(source_identifier, sequence_number);

            if (session != nullptr)
            {
                if (resolved_incoming_subject.has_value())
                {
                    if (!session->limit().incoming.is_allowed(resolved_incoming_subject.value()))
                    {
                        // Filtered or duplicate shared memory notifications must still return an ACK to release the sender's lease.
                        if (is_shared_memory_frame)
                        {
                            this->m_relay_router.send_acknowledgment(websocket_instance, sequence_number, source_identifier);
                            return true;
                        }
                        if (chunk_index == 0)
                        {
                            bool another_peer_allows_subject = false;
                            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
                            for (auto const &[other_websocket_instance, other_session] : this->m_session_store.sessions())
                            {
                                if ((other_websocket_instance != websocket_instance) && other_session && other_session->is_handshake_completed() && ((session == nullptr) || (other_session->endpoint_identifier() != session->endpoint_identifier())) && other_session->limit().incoming.is_allowed(resolved_incoming_subject.value()))
                                {
                                    another_peer_allows_subject = true;
                                    break;
                                }
                            }
                            if (!another_peer_allows_subject)
                            {
                                this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
                                this->m_reassembly_manager.evict_sequence(source_identifier, sequence_number);
                                this->m_reassembly_manager.purge_strict_sequence(source_identifier, sequence_number);
                            }
                            else if (session != nullptr)
                            {
                                session->record_dropped_sequence(source_identifier, sequence_number);
                            }
                        }
                        else if (session != nullptr)
                        {
                            session->record_dropped_sequence(source_identifier, sequence_number);
                        }
                        return true;
                    }
                }
                else if (session->limit().incoming.has_restrictions() && session->limit().incoming.is_strict())
                {
                    return true;
                }
            }

            // Under arena saturation, discard unassociated or unallocatable unreliable chunks before touching reassembly state.
            if (!is_shared_memory_frame && (chunk_mode == ReliabilityMode::UNRELIABLE) && this->m_context.configuration().enable_ingress_saturation_drop() && (this->m_context.arena().saturation_ratio() >= this->m_context.configuration().ingress_saturation_drop_threshold()))
            {
                if ((chunk_index > 0) && !this->m_reassembly_manager.has_context(source_identifier, sequence_number))
                    return true;
                if ((chunk_index == 0) && (this->m_context.arena().available_slots() == 0) && (this->m_context.arena().current_heap_overflow_bytes() >= this->m_context.arena().maximum_heap_overflow_bytes()))
                {
                    this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
                    this->m_reassembly_manager.purge_strict_sequence(source_identifier, sequence_number);
                    return true;
                }
            }

            if (!is_shared_memory_frame && !this->m_reassembly_manager.validate_chunk_consistency(source_identifier, sequence_number, chunk_index, total_chunks, data_frame.payload().size(), chunk_mode))
            {
                this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
                return true;
            }

            if (this->m_deduplication_sequence_cache.contains_or_insert(source_identifier, sequence_number, chunk_index))
            {
                if (is_shared_memory_frame)
                    this->m_relay_router.send_acknowledgment(websocket_instance, sequence_number, source_identifier);
                return true;
            }

            EndpointIdentifier const ingress_endpoint = (session ? session->endpoint_identifier() : EndpointIdentifier::INVALID);
            bool const is_strict_active = this->is_strict_passing_active("");
            bool const has_known_subject = ((chunk_index == 0) || this->m_reassembly_manager.get_subject(source_identifier, sequence_number).has_value());

            // In strict passing mode, hold continuation chunks until chunk 0 arrives and reveals the message subject.
            if ((chunk_index > 0) && !is_shared_memory_frame && is_strict_active && !has_known_subject)
            {
                if ((raw_wire_bytes == nullptr) || (wire_bytes_length == 0) || (bytes_consumed >= wire_bytes_length))
                    return false;

                StrictPendingChunk pending_chunk;
                pending_chunk.chunk_index = chunk_index;
                pending_chunk.total_chunks = total_chunks;
                pending_chunk.raw_wire_length = wire_bytes_length;
                pending_chunk.frame_length = frame_length;
                pending_chunk.bytes_consumed = bytes_consumed;
                pending_chunk.ingress_websocket_instance = websocket_instance;
                pending_chunk.ingress_endpoint = ingress_endpoint;
                pending_chunk.arrival_time = this->m_context.now();
                pending_chunk.chunk_mode = chunk_mode;

                SlotDescriptor slot = this->m_context.arena().acquire_slot(wire_bytes_length + LIBWEBSOCKETS_PRE_PADDING);
                if (slot.is_valid())
                {
                    uint8_t *slot_buffer = slot.buffer_pointer();
                    uint8_t *wire_destination = (slot_buffer + LIBWEBSOCKETS_PRE_PADDING);
                    std::memcpy(wire_destination, raw_wire_bytes, wire_bytes_length);
                    pending_chunk.wire_slot = std::move(slot);
                }
                else
                {
                    pending_chunk.fallback_wire_storage.assign(raw_wire_bytes, (raw_wire_bytes + wire_bytes_length));
                }

                auto const buffer_result = this->m_reassembly_manager.buffer_strict_chunk(source_identifier, sequence_number, std::move(pending_chunk));

                if (buffer_result == StrictBufferResult::BUFFERED_WITH_BACKPRESSURE)
                {
                    if (chunk_mode == ReliabilityMode::RELIABLE)
                    {
                        if (session != nullptr)
                            session->set_ingress_paused(true);
                        else if (websocket_instance != nullptr)
                            this->m_reactor.pause_stream(websocket_instance);
                    }
                }
                else if (buffer_result == StrictBufferResult::INCONSISTENT_SEQUENCE)
                {
                    this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
                    this->m_reassembly_manager.evict_sequence(source_identifier, sequence_number);
                    return true;
                }
                else if (buffer_result == StrictBufferResult::CAPACITY_EXCEEDED)
                {
                    if (chunk_mode == ReliabilityMode::UNRELIABLE)
                        this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
                    return true;
                }
            }

            MeshRelayDecision const relay_decision = this->m_relay_router.evaluate_relay_targets(ingress_endpoint, source_identifier, sequence_number, resolved_incoming_subject.value_or(""));

            if (is_shared_memory_frame)
                return this->m_relay_router.handle_shared_memory_frame(websocket_instance, session, mesh_frame, data_frame, stream_websocket_instance, relay_decision);

            this->m_relay_router.relay_wire_frame(websocket_instance, mesh_frame, data_frame, raw_wire_bytes, wire_bytes_length, bytes_consumed, relay_decision);

            // Once chunk 0 establishes the subject, either purge or sort-and-release any buffered strict continuation chunks.
            if ((chunk_index == 0) && data_frame.has_subject())
            {
                bool subject_allowed_on_any_strict_peer = false;
                std::vector<StrictPendingChunk> buffered_chunks;
                {
                    std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
                    for (auto const &[target_websocket_instance, target_session] : this->m_session_store.sessions())
                    {
                        if (target_session && target_session->is_handshake_completed() && (target_session->endpoint_identifier() != ingress_endpoint) && (target_session->limit().passing.is_strict() || target_session->limit().passing.has_restrictions()) && (target_session->remote_identifier() != source_identifier) && target_session->limit().passing.is_allowed(data_frame.subject()))
                        {
                            subject_allowed_on_any_strict_peer = true;
                            break;
                        }
                    }

                    if (!subject_allowed_on_any_strict_peer && this->is_strict_passing_active_locked(""))
                        this->m_reassembly_manager.purge_strict_sequence(source_identifier, sequence_number);
                    else
                        buffered_chunks = this->m_reassembly_manager.take_strict_sequence(source_identifier, sequence_number);
                }

                if (!buffered_chunks.empty())
                {
                    std::sort(buffered_chunks.begin(), buffered_chunks.end(),
                              [](StrictPendingChunk const &first, StrictPendingChunk const &second)
                              {
                                  return (first.chunk_index < second.chunk_index);
                              });

                    for (auto &buffered_chunk : buffered_chunks)
                    {
                        uint8_t const *wire_data = (buffered_chunk.wire_slot.is_valid() ? (buffered_chunk.wire_slot.buffer_pointer() + LIBWEBSOCKETS_PRE_PADDING) : buffered_chunk.fallback_wire_storage.data());

                        if ((wire_data == nullptr) || (buffered_chunk.raw_wire_length <= buffered_chunk.bytes_consumed))
                            continue;

                        proto::MeshFrame buffered_frame;
                        std::size_t const buffered_protobuf_offset = buffered_chunk.bytes_consumed;
                        std::size_t const buffered_protobuf_length = (buffered_chunk.raw_wire_length - buffered_chunk.bytes_consumed);
                        if (buffered_frame.ParseFromArray((wire_data + buffered_protobuf_offset), static_cast<int>(buffered_protobuf_length)))
                        {
                            auto const &buffered_data = buffered_frame.data();
                            MeshRelayDecision buffered_decision = this->m_relay_router.evaluate_relay_targets(buffered_chunk.ingress_endpoint, source_identifier, sequence_number, data_frame.subject());
                            std::vector<EndpointIdentifier> strict_remote_endpoints;
                            {
                                std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
                                for (EndpointIdentifier const target_endpoint : buffered_decision.remote_endpoint_targets)
                                {
                                    auto target_peer = this->m_session_store.find_locked(target_endpoint);
                                    if ((target_peer != nullptr) && (target_peer->limit().passing.has_restrictions() || target_peer->limit().passing.is_strict()))
                                        strict_remote_endpoints.push_back(target_endpoint);
                                }
                            }
                            buffered_decision.remote_endpoint_targets = std::move(strict_remote_endpoints);
                            buffered_decision.has_remote_peers = !buffered_decision.remote_endpoint_targets.empty();
                            this->m_relay_router.relay_wire_frame(buffered_chunk.ingress_websocket_instance, buffered_frame, buffered_data, wire_data, buffered_chunk.raw_wire_length, buffered_chunk.bytes_consumed, buffered_decision);
                        }
                    }
                }
            }

            std::optional<std::string> optional_subject;
            if ((chunk_index == 0) && data_frame.has_subject())
                optional_subject = data_frame.subject();

            bool const can_accept = (!this->m_capacity_query || this->m_capacity_query());
            bool accepted = false;
            auto const &payload_string = data_frame.payload();
            auto reassembly_result = this->m_reassembly_manager.process_chunk(source_identifier, sequence_number, chunk_index, total_chunks, reinterpret_cast<uint8_t const *>(payload_string.data()), payload_string.size(), optional_subject, chunk_mode, data_frame.timestamp_milliseconds(), effective_stream, accepted, this->m_context.now(), can_accept);

            if (reassembly_result.has_value())
            {
                if (relay_decision.has_local_shared_memory_peers)
                    this->m_relay_router.relay_reassembled_shared_memory_message(reassembly_result.value(), relay_decision, sequence_number, chunk_mode);

                completed_messages_to_deliver.emplace_back(std::move(reassembly_result.value()), effective_stream);
            }
            else if (this->m_reassembly_manager.has_pending_assemblies())
            {
                if (session != nullptr)
                    session->set_ingress_paused(true);
                else if (effective_stream != nullptr)
                    this->m_reactor.pause_stream(effective_stream);
            }
            else if (!accepted)
            {
                if (chunk_mode == ReliabilityMode::UNRELIABLE)
                    this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
                if (!relay_decision.has_remote_peers && !relay_decision.has_local_shared_memory_peers)
                    this->m_deduplication_sequence_cache.remove(source_identifier, sequence_number, chunk_index);
            }
        }

        return true;
    }

    bool MeshIngressDispatcher::is_strict_passing_active(std::string const &subject) const
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        return this->is_strict_passing_active_locked(subject);
    }

    bool MeshIngressDispatcher::is_strict_passing_active_locked(std::string const &subject) const
    {
        for (auto const &[connection_websocket_instance, session] : this->m_session_store.sessions())
        {
            if (session && (session->limit().passing.is_strict() || session->limit().passing.has_restrictions()))
            {
                if (subject.empty() || !session->limit().passing.is_allowed(subject))
                    return true;
            }
        }
        return false;
    }

    void MeshIngressDispatcher::disconnect_and_destroy_streams(struct lws *primary_websocket_instance, struct lws *secondary_websocket_instance)
    {
        this->m_handshake_coordinator.disconnect_and_destroy_streams(primary_websocket_instance, secondary_websocket_instance);
    }
} // namespace sss::communication
