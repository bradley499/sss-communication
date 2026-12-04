#include "mesh/peer_transmitter.hpp"

#include "common/message_descriptor.hpp"
#include "network/network_reactor.hpp"
#include "shared_memory/shared_memory_manager.hpp"
#include "shared_memory/shared_memory_signal_channel.hpp"

#include <algorithm>
#include <memory>
#include <optional>
#include <utility>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Maximum number of reliable chunks pumped per writable event.
         */
        constexpr std::size_t RELIABLE_BATCH_CHUNK_LIMIT = 8;

        /**
         * @brief Maximum number of unreliable chunks pumped per writable event.
         */
        constexpr std::size_t UNRELIABLE_BATCH_CHUNK_LIMIT = 32;

        /**
         * @brief Check whether a wire chunk transmits over a dedicated reliable child stream.
         * @param descriptor Chunk descriptor to inspect.
         * @param session Owning peer session.
         * @returns True if the descriptor requires a reliable stream lane.
         */
        bool is_reliable_stream_chunk(MessageDescriptor const &descriptor, PeerSession const &session) noexcept
        {
            return ((descriptor.reliability_mode() == ReliabilityMode::RELIABLE) && session.is_handshake_completed() && (descriptor.sequence_number() > 0));
        }
    } // namespace

    PeerTransmitter::PeerTransmitter(TransportServices &context, PeerTable &session_store, MeshConnectionHost *const connection_host)
        : m_context(context),
          m_session_store(session_store),
          m_connection_host(connection_host),
          m_pending_acknowledgments()
    {
    }

    void PeerTransmitter::pump_peer_transmission(core::TransportHandle const websocket_instance)
    {
        if (websocket_instance == core::TransportHandle::INVALID)
            return;

        core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
        PeerSession *session = this->m_session_store.resolve_session(websocket_instance, session_websocket_instance);
        if ((session == nullptr) || session->empty())
            return;

        std::optional<std::size_t> const triggered_lane_index = ((websocket_instance != session_websocket_instance) ? session->find_lane_index_by_stream(websocket_instance) : std::nullopt);

        std::size_t batch_count = 0;
        bool control_channel_stalled = false;
        std::vector<std::size_t> stalled_lanes;
        std::vector<std::size_t> pumped_lanes_this_round;
        bool use_triggered_lane_first = triggered_lane_index.has_value();

        while (!session->empty())
        {
            std::shared_ptr<MessageDescriptor> first_control_chunk = nullptr;
            bool front_is_eligible_control = false;
            bool checked_front = false;
            std::shared_ptr<MessageDescriptor> triggered_lane_chunk = nullptr;
            std::shared_ptr<MessageDescriptor> first_unpumped_lane_chunk = nullptr;
            std::size_t first_unpumped_lane_index = 0;
            std::shared_ptr<MessageDescriptor> first_fallback_lane_chunk = nullptr;
            std::size_t first_fallback_lane_index = 0;

            session->for_each_queued_chunk(
                [session, control_channel_stalled, use_triggered_lane_first, &triggered_lane_index, &stalled_lanes, &pumped_lanes_this_round, &first_control_chunk, &front_is_eligible_control, &checked_front, &triggered_lane_chunk, &first_unpumped_lane_chunk, &first_unpumped_lane_index, &first_fallback_lane_chunk, &first_fallback_lane_index](std::shared_ptr<MessageDescriptor> const &candidate)
                {
                    if (!candidate)
                    {
                        checked_front = true;
                        return;
                    }

                    if (!is_reliable_stream_chunk(*candidate, *session))
                    {
                        if (!control_channel_stalled)
                        {
                            if (!checked_front)
                                front_is_eligible_control = true;
                            if (first_control_chunk == nullptr)
                                first_control_chunk = candidate;
                        }
                        checked_front = true;
                        return;
                    }

                    checked_front = true;

                    std::size_t const lane_index = session->resolve_lane_index(*candidate);
                    if (std::find(stalled_lanes.begin(), stalled_lanes.end(), lane_index) != stalled_lanes.end())
                        return;

                    ReliableStreamLane const &lane = session->reliable_stream_lane(lane_index);
                    bool const lane_eligible = ((lane.active_sequence_number == 0) || ((lane.active_sequence_number == candidate->sequence_number()) && (lane.active_source_identifier == candidate->source_node_identifier())));
                    if (!lane_eligible)
                        return;

                    if (use_triggered_lane_first && (triggered_lane_chunk == nullptr) && (lane_index == triggered_lane_index.value()))
                        triggered_lane_chunk = candidate;

                    if ((first_unpumped_lane_chunk == nullptr) && (std::find(pumped_lanes_this_round.begin(), pumped_lanes_this_round.end(), lane_index) == pumped_lanes_this_round.end()))
                    {
                        first_unpumped_lane_chunk = candidate;
                        first_unpumped_lane_index = lane_index;
                    }

                    if (first_fallback_lane_chunk == nullptr)
                    {
                        first_fallback_lane_chunk = candidate;
                        first_fallback_lane_index = lane_index;
                    }
                });

            std::shared_ptr<MessageDescriptor> selected_chunk = nullptr;
            bool selected_is_reliable_lane = false;
            std::size_t selected_lane_index = 0;

            if (use_triggered_lane_first && (triggered_lane_chunk != nullptr))
            {
                selected_chunk = triggered_lane_chunk;
                selected_is_reliable_lane = true;
                selected_lane_index = triggered_lane_index.value();
            }
            else if (front_is_eligible_control)
            {
                selected_chunk = first_control_chunk;
                selected_is_reliable_lane = false;
            }
            else if (first_unpumped_lane_chunk != nullptr)
            {
                selected_chunk = first_unpumped_lane_chunk;
                selected_is_reliable_lane = true;
                selected_lane_index = first_unpumped_lane_index;
            }
            else if (first_fallback_lane_chunk != nullptr)
            {
                pumped_lanes_this_round.clear();
                selected_chunk = first_fallback_lane_chunk;
                selected_is_reliable_lane = true;
                selected_lane_index = first_fallback_lane_index;
            }
            else if (first_control_chunk != nullptr)
            {
                selected_chunk = first_control_chunk;
                selected_is_reliable_lane = false;
            }

            use_triggered_lane_first = false;

            if (!selected_chunk)
                break;

            std::size_t const maximum_batch_count = ((selected_chunk->reliability_mode() == ReliabilityMode::UNRELIABLE) ? UNRELIABLE_BATCH_CHUNK_LIMIT : RELIABLE_BATCH_CHUNK_LIMIT);
            if (batch_count >= maximum_batch_count)
                break;

            core::TransportHandle write_target = session_websocket_instance;
            std::optional<std::size_t> cursor_lane = std::nullopt;
            if (selected_is_reliable_lane)
            {
                ReliableStreamLane const &lane = session->reliable_stream_lane(selected_lane_index);
                core::TransportHandle stream = lane.stream_handle;
                if ((stream == core::TransportHandle::INVALID) && this->m_context.reactor().is_active_handle(session_websocket_instance))
                {
                    stream = this->m_context.reactor().create_unidirectional_stream(session_websocket_instance);
                    if (stream != core::TransportHandle::INVALID)
                        session->attach_lane_stream(selected_lane_index, stream);
                }
                if (stream == core::TransportHandle::INVALID)
                {
                    stalled_lanes.push_back(selected_lane_index);
                    this->m_context.reactor().request_write(session_websocket_instance);
                    continue;
                }
                if (lane.active_sequence_number == 0)
                    session->bind_lane_sequence(selected_lane_index, selected_chunk->sequence_number(), selected_chunk->source_node_identifier());
                cursor_lane = selected_lane_index;
                session->bind_active_chunk(selected_chunk.get(), cursor_lane);
                write_target = stream;
            }
            else
            {
                session->bind_active_chunk(selected_chunk.get());
            }

            std::size_t const bytes_already_sent = session->active_chunk_bytes_sent(cursor_lane);
            if (bytes_already_sent >= selected_chunk->wire_length())
            {
                session->reset_active_chunk_bytes_sent(cursor_lane);

                MessageDescriptor const *const target_pointer = selected_chunk.get();
                session->pop_first_matching(
                    [target_pointer](std::shared_ptr<MessageDescriptor> const &queued_chunk)
                    {
                        return (queued_chunk.get() == target_pointer);
                    });

                if (selected_is_reliable_lane && selected_chunk->is_terminal_chunk())
                    session->release_lane_sequence(selected_lane_index);
                continue;
            }

            uint8_t const *const buffer_pointer = (selected_chunk->wire_pointer() + bytes_already_sent);
            std::size_t const remaining_bytes = (selected_chunk->wire_length() - bytes_already_sent);

            if (selected_is_reliable_lane && this->m_context.reactor().is_active_handle(write_target))
            {
                int const available_credit = this->m_context.reactor().stream_tx_credit(write_target);
                if (available_credit <= 0)
                {
                    stalled_lanes.push_back(selected_lane_index);
                    this->m_context.reactor().request_write(write_target);
                    continue;
                }
            }

            int const written_bytes = this->m_context.reactor().write_wire_data(write_target, buffer_pointer, remaining_bytes, false);
            if (written_bytes < 0)
            {
                if (write_target != session_websocket_instance)
                {
                    session->nullify_stream_references(write_target);
                    this->m_context.reactor().disconnect(write_target);
                }
                else
                {
                    this->m_context.reactor().disconnect(session_websocket_instance);
                    if (this->m_connection_host != nullptr)
                        this->m_connection_host->on_transport_connection_closed(session_websocket_instance);
                    session = nullptr;
                }
                break;
            }

            if (static_cast<std::size_t>(written_bytes) < remaining_bytes)
            {
                session->advance_active_chunk_bytes_sent(static_cast<std::size_t>(written_bytes), cursor_lane);
                if (selected_is_reliable_lane)
                    stalled_lanes.push_back(selected_lane_index);
                else
                    control_channel_stalled = true;
                continue;
            }

            session->reset_active_chunk_bytes_sent(cursor_lane);

            MessageDescriptor const *const target_pointer = selected_chunk.get();
            session->pop_first_matching(
                [target_pointer](std::shared_ptr<MessageDescriptor> const &queued_chunk)
                {
                    return (queued_chunk.get() == target_pointer);
                });

            ++batch_count;
            if (selected_is_reliable_lane)
            {
                if (std::find(pumped_lanes_this_round.begin(), pumped_lanes_this_round.end(), selected_lane_index) == pumped_lanes_this_round.end())
                    pumped_lanes_this_round.push_back(selected_lane_index);
                if (selected_chunk->is_terminal_chunk())
                    session->release_lane_sequence(selected_lane_index);
            }
        }

        if ((session != nullptr) && !session->empty())
            session->request_write();
    }

    bool PeerTransmitter::send_shared_memory_signal_to_peer(PeerSession *const target_session, NodeIdentifier const &target_peer_identifier, SharedMemorySignalPacket const &packet)
    {
        SharedMemorySignalChannel *const signal_channel = this->m_context.shared_memory_signal_channel();
        SharedMemoryManager *const shared_memory_manager = this->m_context.shared_memory_manager();
        bool const channel_valid = ((signal_channel != nullptr) && signal_channel->is_valid());

        if (!channel_valid)
        {
            if ((target_session != nullptr) && target_session->enqueue_pending_shared_memory_signal(packet))
                return true;

            if (shared_memory_manager != nullptr)
                shared_memory_manager->acknowledge_payload(packet.origin_node_identifier, packet.sequence_number, target_peer_identifier);
            return false;
        }

        SharedMemorySignalSendResult const send_result = signal_channel->send_packet(target_peer_identifier, packet);
        if (send_result == SharedMemorySignalSendResult::SENT)
            return true;

        if (send_result == SharedMemorySignalSendResult::WOULD_BLOCK)
        {
            if ((target_session != nullptr) && target_session->enqueue_pending_shared_memory_signal(packet))
                return true;

            if (shared_memory_manager != nullptr)
                shared_memory_manager->acknowledge_payload(packet.origin_node_identifier, packet.sequence_number, target_peer_identifier);
            return false;
        }

        if ((send_result == SharedMemorySignalSendResult::PEER_UNAVAILABLE) && (target_session != nullptr))
            target_session->set_is_local_shared_memory(false);

        if (shared_memory_manager != nullptr)
            shared_memory_manager->acknowledge_payload(packet.origin_node_identifier, packet.sequence_number, target_peer_identifier);
        return false;
    }

    void PeerTransmitter::dispatch_shared_memory_signal(NodeIdentifier const &origin_identifier, uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string_view const subject, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, std::vector<NodeIdentifier> const &target_peers)
    {
        if (target_peers.empty())
            return;

        SharedMemorySignalPacket const packet = SharedMemorySignalChannel::make_notification_packet(this->m_context.node_identifier_bytes(), origin_identifier, sequence_number, shared_memory_offset, static_cast<uint64_t>(payload_length), subject, reliability_mode, static_cast<uint64_t>(timestamp_milliseconds));

        for (NodeIdentifier const &target_peer_identifier : target_peers)
        {
            PeerSession *const target_session = this->m_session_store.find_by_identifier(target_peer_identifier);
            (void)this->send_shared_memory_signal_to_peer(target_session, target_peer_identifier, packet);
        }
    }

    void PeerTransmitter::service_shared_memory_signals()
    {
        SharedMemorySignalChannel *const signal_channel = this->m_context.shared_memory_signal_channel();
        if ((signal_channel == nullptr) || !signal_channel->is_valid())
            return;

        SharedMemoryManager *const shared_memory_manager = this->m_context.shared_memory_manager();

        for (std::unique_ptr<PeerSession> const &session : this->m_session_store.sessions())
        {
            if (!session || !session->is_handshake_completed() || !session->has_pending_shared_memory_signals())
                continue;

            NodeIdentifier const target_peer_identifier = session->remote_identifier();
            (void)session->drain_pending_shared_memory_signals(
                [signal_channel, shared_memory_manager, &target_peer_identifier, &session](SharedMemorySignalPacket const &packet) -> SharedMemorySignalSendResult
                {
                    SharedMemorySignalSendResult const result = signal_channel->send_packet(target_peer_identifier, packet);
                    if ((result != SharedMemorySignalSendResult::SENT) && (result != SharedMemorySignalSendResult::WOULD_BLOCK))
                    {
                        if (result == SharedMemorySignalSendResult::PEER_UNAVAILABLE)
                            session->set_is_local_shared_memory(false);
                        if (shared_memory_manager != nullptr)
                            shared_memory_manager->acknowledge_payload(packet.origin_node_identifier, packet.sequence_number, target_peer_identifier);
                    }
                    return result;
                });
        }
    }

    void PeerTransmitter::send_acknowledgment(core::TransportHandle const websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier)
    {
        if ((websocket_instance == core::TransportHandle::INVALID) || (sequence_number == 0))
            return;

        core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
        PeerSession *const target_session = this->m_session_store.resolve_session(websocket_instance, session_websocket_instance);
        if (target_session == nullptr)
            return;

        NodeIdentifier const effective_origin = (!core::is_node_identifier_empty(origin_identifier) ? origin_identifier : target_session->remote_identifier());
        NodeIdentifier const &target_peer_identifier = target_session->remote_identifier();

        SharedMemorySignalChannel *const signal_channel = this->m_context.shared_memory_signal_channel();
        if ((signal_channel == nullptr) || !signal_channel->is_valid() || core::is_node_identifier_empty(target_peer_identifier))
        {
            this->record_pending_acknowledgment(session_websocket_instance, core::EndpointIdentifier::INVALID, sequence_number, effective_origin, this->m_context.now());
            return;
        }

        SharedMemorySignalSendResult const send_result = signal_channel->send_acknowledgment(target_peer_identifier, effective_origin, sequence_number);
        if (send_result == SharedMemorySignalSendResult::WOULD_BLOCK)
            this->record_pending_acknowledgment(session_websocket_instance, core::EndpointIdentifier::INVALID, sequence_number, effective_origin, this->m_context.now());
    }

    void PeerTransmitter::retry_pending_acknowledgments()
    {
        if (this->m_pending_acknowledgments.empty())
            return;

        std::vector<MeshPendingAcknowledgment> current_pending = std::move(this->m_pending_acknowledgments);
        this->m_pending_acknowledgments.clear();

        for (MeshPendingAcknowledgment const &pending_acknowledgment : current_pending)
        {
            if (pending_acknowledgment.websocket_instance != core::TransportHandle::INVALID)
            {
                this->send_acknowledgment(pending_acknowledgment.websocket_instance, pending_acknowledgment.sequence_number, pending_acknowledgment.origin_identifier);
            }
            else if (pending_acknowledgment.endpoint_identifier != core::EndpointIdentifier::INVALID)
            {
                PeerSession *const target_session = this->m_session_store.find(pending_acknowledgment.endpoint_identifier);
                if ((target_session != nullptr) && (target_session->transport_handle() != core::TransportHandle::INVALID))
                    this->send_acknowledgment(target_session->transport_handle(), pending_acknowledgment.sequence_number, pending_acknowledgment.origin_identifier);
            }
        }
    }

    void PeerTransmitter::purge_peer_acknowledgments(core::TransportHandle const websocket_instance, std::vector<core::TransportHandle> const &active_stream_handles, NodeIdentifier const &disconnected_identifier)
    {
        auto matches_handle = [websocket_instance, &active_stream_handles](core::TransportHandle const candidate) noexcept -> bool
        {
            if (candidate == core::TransportHandle::INVALID)
                return false;
            return ((candidate == websocket_instance) || (std::find(active_stream_handles.begin(), active_stream_handles.end(), candidate) != active_stream_handles.end()));
        };

        auto const acknowledgment_iterator = std::remove_if(this->m_pending_acknowledgments.begin(), this->m_pending_acknowledgments.end(),
                                                            [&matches_handle, &disconnected_identifier](MeshPendingAcknowledgment const &pending_acknowledgment)
                                                            {
                                                                if (pending_acknowledgment.websocket_instance != core::TransportHandle::INVALID)
                                                                    return matches_handle(pending_acknowledgment.websocket_instance);
                                                                if (!core::is_node_identifier_empty(disconnected_identifier) && (pending_acknowledgment.origin_identifier == disconnected_identifier))
                                                                    return true;
                                                                return false;
                                                            });
        this->m_pending_acknowledgments.erase(acknowledgment_iterator, this->m_pending_acknowledgments.end());
    }

    std::vector<MeshPendingAcknowledgment> &PeerTransmitter::pending_acknowledgments() noexcept
    {
        return this->m_pending_acknowledgments;
    }

    std::vector<MeshPendingAcknowledgment> const &PeerTransmitter::pending_acknowledgments() const noexcept
    {
        return this->m_pending_acknowledgments;
    }

    void PeerTransmitter::record_pending_acknowledgment(core::TransportHandle const websocket_instance, core::EndpointIdentifier const endpoint_identifier, uint64_t const sequence_number, NodeIdentifier const &origin_identifier, std::chrono::steady_clock::time_point const timestamp)
    {
        if ((sequence_number == 0) || core::is_node_identifier_empty(origin_identifier))
            return;

        for (MeshPendingAcknowledgment const &existing : this->m_pending_acknowledgments)
            if ((existing.websocket_instance == websocket_instance) && (existing.endpoint_identifier == endpoint_identifier) && (existing.sequence_number == sequence_number) && (existing.origin_identifier == origin_identifier))
                return;

        this->m_pending_acknowledgments.push_back(MeshPendingAcknowledgment{websocket_instance, endpoint_identifier, sequence_number, origin_identifier, timestamp});
    }
} // namespace sss::communication
