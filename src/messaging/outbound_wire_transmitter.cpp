#include "messaging/outbound_wire_transmitter.hpp"

#include <libwebsockets.h>

#include <algorithm>
#include <cstdint>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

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
         * @brief Check whether a message descriptor transmits over a dedicated reliable child stream.
         * @param descriptor Chunk descriptor to inspect.
         * @param session Owning peer session.
         * @returns True if the descriptor requires a reliable stream lane.
         */
        bool is_reliable_stream_chunk(MessageDescriptor const &descriptor, PeerSession const &session) noexcept
        {
            return ((descriptor.reliability_mode() == ReliabilityMode::RELIABLE) && session.is_handshake_completed() && (descriptor.sequence_number() > 0));
        }
    } // namespace

    OutboundWireTransmitter::OutboundWireTransmitter(NetworkReactor &reactor, PeerSessionStore &session_store, std::function<void(struct lws *)> connection_destroy_callback)
        : m_reactor(reactor),
          m_session_store(session_store),
          m_connection_destroy_callback(std::move(connection_destroy_callback))
    {
    }

    void OutboundWireTransmitter::pump_peer_transmission(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        std::unique_lock<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());

        struct lws *session_websocket_instance = nullptr;
        PeerSession *session = this->m_session_store.resolve_session_locked(websocket_instance, session_websocket_instance);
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
                        return;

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

            struct lws *write_target = session_websocket_instance;
            if (selected_is_reliable_lane)
            {
                ReliableStreamLane const &lane = session->reliable_stream_lane(selected_lane_index);
                struct lws *stream = lane.stream_websocket_instance;
                if ((stream == nullptr) && this->m_reactor.is_active_handle(session_websocket_instance))
                {
                    stream = lws_wt_create_stream(session_websocket_instance, 1);
                    if (stream != nullptr)
                    {
                        this->m_reactor.register_active_handle(stream);
                        session->attach_lane_stream(selected_lane_index, stream);
                    }
                }
                if (stream == nullptr)
                {
                    stalled_lanes.push_back(selected_lane_index);
                    this->m_reactor.request_write(session_websocket_instance);
                    continue;
                }
                if (lane.active_sequence_number == 0)
                    session->bind_lane_sequence(selected_lane_index, selected_chunk->sequence_number(), selected_chunk->source_node_identifier());
                session->bind_lane_chunk(selected_lane_index, selected_chunk.get());
                write_target = stream;
            }
            else
            {
                session->bind_active_chunk(selected_chunk.get());
            }

            std::size_t const bytes_already_sent = (selected_is_reliable_lane ? session->lane_chunk_bytes_sent(selected_lane_index) : session->active_chunk_bytes_sent());
            if (bytes_already_sent >= selected_chunk->wire_length())
            {
                if (selected_is_reliable_lane)
                    session->reset_lane_chunk_bytes_sent(selected_lane_index);
                else
                    session->reset_active_chunk_bytes_sent();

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

            // NetworkReactor::write_wire_data relies on LWS_PRE bytes ahead of wire_pointer() so partial writes can resume directly from the descriptor buffer.
            uint8_t const *buffer_pointer = (selected_chunk->wire_pointer() + bytes_already_sent);
            std::size_t const remaining_bytes = (selected_chunk->wire_length() - bytes_already_sent);

            if (selected_is_reliable_lane && this->m_reactor.is_active_handle(write_target))
            {
                int const available_credit = lws_wsi_tx_credit(write_target, LWSTXCR_US_TO_PEER, 0);
                if (available_credit <= 0)
                {
                    stalled_lanes.push_back(selected_lane_index);
                    this->m_reactor.request_write(write_target);
                    continue;
                }
            }

            // Keep reliable lane child streams persistently open without sending FIN between messages.
            int const written_bytes = this->m_reactor.write_wire_data(write_target, buffer_pointer, remaining_bytes, false);

            if (written_bytes < 0)
            {
                if (write_target != session_websocket_instance)
                {
                    session->nullify_stream_references(write_target);
                    this->m_reactor.disconnect(write_target);
                }
                else
                {
                    this->m_reactor.disconnect(session_websocket_instance);
                    if (this->m_connection_destroy_callback)
                        this->m_connection_destroy_callback(session_websocket_instance);
                    session = nullptr;
                }
                break;
            }

            // Record partial write progress on this lane/channel and allow other unstalled lanes to continue draining.
            if (static_cast<std::size_t>(written_bytes) < remaining_bytes)
            {
                if (selected_is_reliable_lane)
                {
                    session->advance_lane_chunk_bytes_sent(selected_lane_index, static_cast<std::size_t>(written_bytes));
                    stalled_lanes.push_back(selected_lane_index);
                }
                else
                {
                    session->advance_active_chunk_bytes_sent(static_cast<std::size_t>(written_bytes));
                    control_channel_stalled = true;
                }
                continue;
            }

            if (selected_is_reliable_lane)
                session->reset_lane_chunk_bytes_sent(selected_lane_index);
            else
                session->reset_active_chunk_bytes_sent();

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
} // namespace sss::communication
