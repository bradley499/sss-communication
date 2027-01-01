#include "network/peer_session.hpp"

#include "core_types.hpp"
#include "hash_utility.hpp"
#include "network/network_reactor.hpp"

#include <algorithm>
#include <limits>
#include <utility>

namespace sss::communication
{
    PeerSession::PeerSession(core::TransportHandle const transport_handle, std::string const &peer_address, bool const is_outbound, std::size_t const maximum_pending_frames, PeerLimit const &limit, std::size_t const reliable_stream_pool_size, NetworkReactor *const reactor, std::atomic<std::size_t> *const connected_peers_counter, PeerSequenceDropObserver *const drop_observer)
        : m_transport_handle(transport_handle),
          m_endpoint_identifier(core::EndpointIdentifier::INVALID),
          m_reactor(reactor),
          m_connected_peers_counter(connected_peers_counter),
          m_drop_observer(drop_observer),
          m_reliable_stream_lanes(((reliable_stream_pool_size == 0) ? 1 : reliable_stream_pool_size), ReliableStreamLane{core::TransportHandle::INVALID, 0, NodeIdentifier{}, false, StreamWriteCursor{nullptr, 0}}),
          m_control_write_cursor{nullptr, 0},
          m_outbound_queue(),
          m_pending_shared_memory_signals(std::nullopt),
          m_maximum_pending_frames(maximum_pending_frames),
          m_dropped_sequences(),
          m_remote_identifier(),
          m_peer_address(peer_address),
          m_is_handshake_completed(false),
          m_last_handshake_sent_time(),
          m_is_outbound(is_outbound),
          m_is_local_shared_memory(false),
          m_limit(limit)
    {
        this->m_dropped_sequences.reserve(DEFAULT_DROPPED_SEQUENCE_HISTORY_LIMIT);
    }

    PeerSession::~PeerSession()
    {
        if (this->m_is_handshake_completed && (this->m_connected_peers_counter != nullptr))
            this->m_connected_peers_counter->fetch_sub(1U, std::memory_order_release);

        if (this->m_reactor != nullptr)
        {
            for (ReliableStreamLane &lane : this->m_reliable_stream_lanes)
            {
                if ((lane.stream_handle != core::TransportHandle::INVALID) && (lane.stream_handle != this->m_transport_handle))
                {
                    this->m_reactor->disconnect(lane.stream_handle);
                    lane.stream_handle = core::TransportHandle::INVALID;
                }
            }
        }
    }

    PeerSession::PeerSession(PeerSession &&other) noexcept
        : m_transport_handle(other.m_transport_handle),
          m_endpoint_identifier(other.m_endpoint_identifier),
          m_reactor(other.m_reactor),
          m_connected_peers_counter(other.m_connected_peers_counter),
          m_drop_observer(other.m_drop_observer),
          m_reliable_stream_lanes(std::move(other.m_reliable_stream_lanes)),
          m_control_write_cursor(other.m_control_write_cursor),
          m_outbound_queue(std::move(other.m_outbound_queue)),
          m_pending_shared_memory_signals(std::move(other.m_pending_shared_memory_signals)),
          m_maximum_pending_frames(other.m_maximum_pending_frames),
          m_dropped_sequences(std::move(other.m_dropped_sequences)),
          m_remote_identifier(std::move(other.m_remote_identifier)),
          m_peer_address(std::move(other.m_peer_address)),
          m_is_handshake_completed(other.m_is_handshake_completed),
          m_last_handshake_sent_time(other.m_last_handshake_sent_time),
          m_is_outbound(other.m_is_outbound),
          m_is_local_shared_memory(other.m_is_local_shared_memory),
          m_limit(std::move(other.m_limit))
    {
        other.m_transport_handle = core::TransportHandle::INVALID;
        other.m_endpoint_identifier = core::EndpointIdentifier::INVALID;
        other.m_reactor = nullptr;
        other.m_connected_peers_counter = nullptr;
        other.m_drop_observer = nullptr;
        other.m_reliable_stream_lanes.clear();
        other.m_control_write_cursor = StreamWriteCursor{nullptr, 0};
        other.m_pending_shared_memory_signals.reset();
        other.m_maximum_pending_frames = 0;
        other.m_dropped_sequences.clear();
        other.m_remote_identifier.fill(0);
        other.m_is_handshake_completed = false;
        other.m_is_outbound = false;
        other.m_is_local_shared_memory = false;
    }

    PeerSession &PeerSession::operator=(PeerSession &&other) noexcept
    {
        if (this != &other)
        {
            if (this->m_is_handshake_completed && (this->m_connected_peers_counter != nullptr))
                this->m_connected_peers_counter->fetch_sub(1U, std::memory_order_release);

            if (this->m_reactor != nullptr)
            {
                for (ReliableStreamLane &lane : this->m_reliable_stream_lanes)
                {
                    if ((lane.stream_handle != core::TransportHandle::INVALID) && (lane.stream_handle != this->m_transport_handle))
                    {
                        this->m_reactor->disconnect(lane.stream_handle);
                        lane.stream_handle = core::TransportHandle::INVALID;
                    }
                }
            }

            this->m_transport_handle = other.m_transport_handle;
            this->m_endpoint_identifier = other.m_endpoint_identifier;
            this->m_reactor = other.m_reactor;
            this->m_connected_peers_counter = other.m_connected_peers_counter;
            this->m_drop_observer = other.m_drop_observer;
            this->m_reliable_stream_lanes = std::move(other.m_reliable_stream_lanes);
            this->m_control_write_cursor = other.m_control_write_cursor;
            this->m_outbound_queue = std::move(other.m_outbound_queue);
            this->m_pending_shared_memory_signals = std::move(other.m_pending_shared_memory_signals);
            this->m_maximum_pending_frames = other.m_maximum_pending_frames;
            this->m_dropped_sequences = std::move(other.m_dropped_sequences);
            this->m_remote_identifier = std::move(other.m_remote_identifier);
            this->m_peer_address = std::move(other.m_peer_address);
            this->m_is_handshake_completed = other.m_is_handshake_completed;
            this->m_last_handshake_sent_time = other.m_last_handshake_sent_time;
            this->m_is_outbound = other.m_is_outbound;
            this->m_is_local_shared_memory = other.m_is_local_shared_memory;
            this->m_limit = std::move(other.m_limit);

            other.m_transport_handle = core::TransportHandle::INVALID;
            other.m_endpoint_identifier = core::EndpointIdentifier::INVALID;
            other.m_reactor = nullptr;
            other.m_connected_peers_counter = nullptr;
            other.m_drop_observer = nullptr;
            other.m_reliable_stream_lanes.clear();
            other.m_control_write_cursor = StreamWriteCursor{nullptr, 0};
            other.m_pending_shared_memory_signals.reset();
            other.m_maximum_pending_frames = 0;
            other.m_dropped_sequences.clear();
            other.m_remote_identifier.fill(0);
            other.m_is_handshake_completed = false;
            other.m_is_outbound = false;
            other.m_is_local_shared_memory = false;
        }
        return *this;
    }

    void PeerSession::bind_transport_services(NetworkReactor *const reactor, std::atomic<std::size_t> *const connected_peers_counter) noexcept
    {
        if (this->m_connected_peers_counter != connected_peers_counter)
        {
            if (this->m_is_handshake_completed && (this->m_connected_peers_counter != nullptr))
                this->m_connected_peers_counter->fetch_sub(1U, std::memory_order_release);

            this->m_connected_peers_counter = connected_peers_counter;

            if (this->m_is_handshake_completed && (this->m_connected_peers_counter != nullptr))
                this->m_connected_peers_counter->fetch_add(1U, std::memory_order_release);
        }

        this->m_reactor = reactor;
    }

    void PeerSession::set_drop_observer(PeerSequenceDropObserver *const observer) noexcept
    {
        this->m_drop_observer = observer;
    }

    void PeerSession::reset_control_cursor_if_matching(MessageDescriptor const *const chunk_pointer) noexcept
    {
        if ((chunk_pointer != nullptr) && (this->m_control_write_cursor.active_chunk_pointer == chunk_pointer))
        {
            this->m_control_write_cursor.active_chunk_pointer = nullptr;
            this->m_control_write_cursor.bytes_sent = 0;
        }
    }

    StreamWriteCursor *PeerSession::resolve_write_cursor(std::optional<std::size_t> const lane_index) noexcept
    {
        if (!lane_index.has_value())
            return &this->m_control_write_cursor;

        if (lane_index.value() >= this->m_reliable_stream_lanes.size())
            return nullptr;

        return &this->m_reliable_stream_lanes[lane_index.value()].write_cursor;
    }

    StreamWriteCursor const *PeerSession::resolve_write_cursor(std::optional<std::size_t> const lane_index) const noexcept
    {
        if (!lane_index.has_value())
            return &this->m_control_write_cursor;

        if (lane_index.value() >= this->m_reliable_stream_lanes.size())
            return nullptr;

        return &this->m_reliable_stream_lanes[lane_index.value()].write_cursor;
    }

    void PeerSession::abort_active_sequence_lanes(uint64_t const sequence_number, NodeIdentifier const &source_identifier) noexcept
    {
        bool matched_any_lane = false;
        for (std::size_t lane_index = 0; lane_index < this->m_reliable_stream_lanes.size(); ++lane_index)
        {
            ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
            if ((lane.active_sequence_number == sequence_number) && (lane.active_source_identifier == source_identifier))
            {
                if ((lane.stream_handle != core::TransportHandle::INVALID) && (lane.stream_handle != this->m_transport_handle) && (this->m_reactor != nullptr))
                    this->m_reactor->disconnect(lane.stream_handle);

                this->clear_lane_stream(lane_index);
                matched_any_lane = true;
            }
        }

        if (matched_any_lane)
        {
            MessageDescriptor const *const active_chunk = this->m_control_write_cursor.active_chunk_pointer;
            if ((this->m_reliable_stream_lanes.size() == 1) || ((active_chunk != nullptr) && (active_chunk->sequence_number() == sequence_number) && (active_chunk->source_node_identifier() == source_identifier)))
                this->m_control_write_cursor = StreamWriteCursor{nullptr, 0};
        }
    }

    void PeerSession::purge_aborted_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        if ((sequence_number == 0) || core::is_node_identifier_empty(source_identifier))
            return;

        this->m_outbound_queue.remove_if(
            [this, &source_identifier, sequence_number](std::shared_ptr<MessageDescriptor> const &queued_chunk)
            {
                if (queued_chunk == nullptr)
                    return false;

                bool const matches = ((source_identifier == queued_chunk->source_node_identifier()) && (queued_chunk->sequence_number() == sequence_number));
                if (matches)
                    this->reset_control_cursor_if_matching(queued_chunk.get());
                return matches;
            });
    }

    void PeerSession::evict_stagnant_unreliable_chunks(uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time)
    {
        std::vector<DroppedReliableSequence> stagnant_sequences;
        this->m_outbound_queue.remove_if(
            [this, current_time, stagnation_timeout_milliseconds, &stagnant_sequences](std::shared_ptr<MessageDescriptor> const &queued_chunk)
            {
                if ((queued_chunk != nullptr) && (queued_chunk->reliability_mode() == ReliabilityMode::UNRELIABLE))
                {
                    auto const elapsed_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>((current_time - queued_chunk->creation_time())).count();
                    if (elapsed_milliseconds >= stagnation_timeout_milliseconds)
                    {
                        if (queued_chunk->sequence_number() != 0)
                        {
                            bool const already_recorded = std::any_of(stagnant_sequences.begin(), stagnant_sequences.end(),
                                                                      [&queued_chunk](DroppedReliableSequence const &item)
                                                                      {
                                                                          return ((item.sequence_number == queued_chunk->sequence_number()) && (item.source_identifier == queued_chunk->source_node_identifier()));
                                                                      });
                            if (!already_recorded)
                                stagnant_sequences.push_back(DroppedReliableSequence{queued_chunk->source_node_identifier(), queued_chunk->sequence_number()});
                        }
                        this->reset_control_cursor_if_matching(queued_chunk.get());
                        return true;
                    }
                }
                return false;
            });

        for (DroppedReliableSequence const &stagnant_sequence : stagnant_sequences)
            this->record_dropped_sequence(stagnant_sequence.source_identifier, stagnant_sequence.sequence_number);

        if (!stagnant_sequences.empty())
        {
            this->m_outbound_queue.remove_if(
                [this, &stagnant_sequences](std::shared_ptr<MessageDescriptor> const &queued_chunk)
                {
                    if ((queued_chunk == nullptr) || (queued_chunk->sequence_number() == 0))
                        return false;

                    for (DroppedReliableSequence const &stagnant_sequence : stagnant_sequences)
                    {
                        if ((stagnant_sequence.source_identifier == queued_chunk->source_node_identifier()) && (stagnant_sequence.sequence_number == queued_chunk->sequence_number()))
                        {
                            this->reset_control_cursor_if_matching(queued_chunk.get());
                            return true;
                        }
                    }
                    return false;
                });
        }
    }

    bool PeerSession::enqueue_chunk(std::shared_ptr<MessageDescriptor> const &chunk, bool const drop_stagnant_enabled, uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time)
    {
        if (chunk == nullptr)
            return false;

        if ((chunk->sequence_number() != 0) && this->is_sequence_dropped(chunk->source_node_identifier(), chunk->sequence_number()))
            return false;

        if (this->m_outbound_queue.size() >= this->m_maximum_pending_frames)
        {
            if (drop_stagnant_enabled)
            {
                this->evict_stagnant_unreliable_chunks(stagnation_timeout_milliseconds, current_time);
                if ((chunk->sequence_number() != 0) && this->is_sequence_dropped(chunk->source_node_identifier(), chunk->sequence_number()))
                    return false;
            }

            if (this->m_outbound_queue.size() >= this->m_maximum_pending_frames)
            {
                if (chunk->sequence_number() != 0)
                {
                    this->record_dropped_sequence(chunk->source_node_identifier(), chunk->sequence_number());
                    this->purge_aborted_sequence(chunk->source_node_identifier(), chunk->sequence_number());
                    this->abort_active_sequence_lanes(chunk->sequence_number(), chunk->source_node_identifier());
                }
                if (!this->m_outbound_queue.empty())
                    this->request_write();
                return false;
            }
        }

        this->m_outbound_queue.push_back(chunk);
        return true;
    }

    bool PeerSession::enqueue_sequence_atomic(std::vector<std::shared_ptr<MessageDescriptor>> const &chunks, bool const drop_stagnant_enabled, uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time)
    {
        if (chunks.empty())
            return true;

        std::shared_ptr<MessageDescriptor> const &lead_chunk = chunks.front();
        if (lead_chunk == nullptr)
            return false;

        uint64_t const sequence_number = lead_chunk->sequence_number();
        NodeIdentifier const &source_identifier = lead_chunk->source_node_identifier();

        if ((sequence_number != 0) && this->is_sequence_dropped(source_identifier, sequence_number))
            return false;

        bool const needs_eviction = ((chunks.size() > this->m_maximum_pending_frames) || (this->m_outbound_queue.size() > (this->m_maximum_pending_frames - chunks.size())));
        if (needs_eviction)
        {
            if (drop_stagnant_enabled)
            {
                this->evict_stagnant_unreliable_chunks(stagnation_timeout_milliseconds, current_time);
                if ((sequence_number != 0) && this->is_sequence_dropped(source_identifier, sequence_number))
                    return false;
            }

            bool const still_saturated = ((chunks.size() > this->m_maximum_pending_frames) || (this->m_outbound_queue.size() > (this->m_maximum_pending_frames - chunks.size())));
            if (still_saturated)
            {
                if (sequence_number != 0)
                {
                    this->record_dropped_sequence(source_identifier, sequence_number);
                    this->purge_aborted_sequence(source_identifier, sequence_number);
                    this->abort_active_sequence_lanes(sequence_number, source_identifier);
                }
                if (!this->m_outbound_queue.empty())
                    this->request_write();
                return false;
            }
        }

        for (std::shared_ptr<MessageDescriptor> const &chunk : chunks)
        {
            if (chunk == nullptr)
                continue;
            this->m_outbound_queue.push_back(chunk);
        }
        return true;
    }

    std::shared_ptr<MessageDescriptor> PeerSession::pop_next_chunk()
    {
        this->m_control_write_cursor = StreamWriteCursor{nullptr, 0};
        if (this->m_outbound_queue.empty())
            return nullptr;
        return this->m_outbound_queue.pop_front();
    }

    std::shared_ptr<MessageDescriptor> PeerSession::peek_next_chunk() const
    {
        if (this->m_outbound_queue.empty())
            return nullptr;
        return this->m_outbound_queue.front();
    }

    std::shared_ptr<MessageDescriptor> PeerSession::peek_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier) const
    {
        if ((sequence_number == 0) || core::is_node_identifier_empty(source_identifier))
            return nullptr;

        return this->m_outbound_queue
            .find_first_if(
                [sequence_number, &source_identifier](std::shared_ptr<MessageDescriptor> const &queued_chunk)
                {
                    if (queued_chunk == nullptr)
                        return false;
                    return ((source_identifier == queued_chunk->source_node_identifier()) && (queued_chunk->sequence_number() == sequence_number));
                })
            .value_or(nullptr);
    }

    std::shared_ptr<MessageDescriptor> PeerSession::pop_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier)
    {
        if ((sequence_number == 0) || core::is_node_identifier_empty(source_identifier))
            return nullptr;

        std::optional<std::shared_ptr<MessageDescriptor>> optional_chunk = this->m_outbound_queue.pop_first_if(
            [sequence_number, &source_identifier](std::shared_ptr<MessageDescriptor> const &queued_chunk)
            {
                if (queued_chunk == nullptr)
                    return false;
                return ((source_identifier == queued_chunk->source_node_identifier()) && (queued_chunk->sequence_number() == sequence_number));
            });

        if (!optional_chunk.has_value())
            return nullptr;

        this->reset_control_cursor_if_matching(optional_chunk.value().get());
        return std::move(optional_chunk.value());
    }

    bool PeerSession::enqueue_pending_shared_memory_signal(SharedMemorySignalPacket const &packet)
    {
        if (!this->m_pending_shared_memory_signals.has_value())
        {
            std::size_t const bounded_capacity = std::max<std::size_t>(MINIMUM_CIRCULAR_QUEUE_CAPACITY, std::min<std::size_t>(this->m_maximum_pending_frames, MAXIMUM_PENDING_SHARED_MEMORY_SIGNALS));
            this->m_pending_shared_memory_signals.emplace(bounded_capacity);
        }

        return this->m_pending_shared_memory_signals.value().try_emplace_back(packet);
    }

    bool PeerSession::has_pending_shared_memory_signals() const noexcept
    {
        return (this->m_pending_shared_memory_signals.has_value() && !this->m_pending_shared_memory_signals.value().empty());
    }

    std::size_t PeerSession::pending_count() const noexcept
    {
        return this->m_outbound_queue.size();
    }

    std::size_t PeerSession::maximum_pending_frames() const noexcept
    {
        return this->m_maximum_pending_frames;
    }

    bool PeerSession::contains_chunk(std::shared_ptr<MessageDescriptor> const &chunk) const noexcept
    {
        if (chunk == nullptr)
            return false;

        return this->m_outbound_queue
            .find_first_if(
                [&chunk](std::shared_ptr<MessageDescriptor> const &candidate)
                {
                    return (candidate == chunk);
                })
            .has_value();
    }

    bool PeerSession::has_pending_handshake() const noexcept
    {
        std::shared_ptr<MessageDescriptor> const peeked = this->peek_next_chunk();
        return ((peeked != nullptr) && (peeked->sequence_number() == 0));
    }

    bool PeerSession::empty() const noexcept
    {
        return this->m_outbound_queue.empty();
    }

    core::TransportHandle PeerSession::transport_handle() const noexcept
    {
        return this->m_transport_handle;
    }

    core::EndpointIdentifier PeerSession::endpoint_identifier() const noexcept
    {
        return this->m_endpoint_identifier;
    }

    void PeerSession::set_endpoint_identifier(core::EndpointIdentifier const endpoint_identifier) noexcept
    {
        this->m_endpoint_identifier = endpoint_identifier;
    }

    std::size_t PeerSession::reliable_stream_pool_size() const noexcept
    {
        return (this->m_reliable_stream_lanes.empty() ? 1 : this->m_reliable_stream_lanes.size());
    }

    ReliableStreamLane const &PeerSession::reliable_stream_lane(std::size_t const lane_index) const noexcept
    {
        static ReliableStreamLane const empty_lane{core::TransportHandle::INVALID, 0, NodeIdentifier{}, false, StreamWriteCursor{nullptr, 0}};
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return empty_lane;
        return this->m_reliable_stream_lanes[lane_index];
    }

    std::optional<std::size_t> PeerSession::find_lane_index_by_stream(core::TransportHandle const stream_handle) const noexcept
    {
        if (stream_handle == core::TransportHandle::INVALID)
            return std::nullopt;

        for (std::size_t lane_index = 0; lane_index < this->m_reliable_stream_lanes.size(); ++lane_index)
            if (this->m_reliable_stream_lanes[lane_index].stream_handle == stream_handle)
                return lane_index;

        return std::nullopt;
    }

    std::optional<std::size_t> PeerSession::find_lane_index_by_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier) const noexcept
    {
        if (sequence_number == 0)
            return std::nullopt;

        for (std::size_t lane_index = 0; lane_index < this->m_reliable_stream_lanes.size(); ++lane_index)
            if ((this->m_reliable_stream_lanes[lane_index].active_sequence_number == sequence_number) && (this->m_reliable_stream_lanes[lane_index].active_source_identifier == source_identifier))
                return lane_index;

        return std::nullopt;
    }

    std::size_t PeerSession::resolve_lane_index(MessageDescriptor const &chunk) const noexcept
    {
        std::size_t const pool_size = this->m_reliable_stream_lanes.size();
        if (pool_size <= 1)
            return 0;

        std::optional<std::size_t> const bound_lane = this->find_lane_index_by_sequence(chunk.sequence_number(), chunk.source_node_identifier());
        if (bound_lane.has_value())
            return bound_lane.value();

        uint64_t const subject_hash = chunk.subject_hash();
        if (subject_hash != 0ULL)
            return static_cast<std::size_t>((subject_hash % pool_size));

        std::size_t fallback_hash = 0;
        for (uint8_t const identifier_byte : chunk.source_node_identifier())
            core::hash_utility::hash_combine(fallback_hash, static_cast<std::size_t>(identifier_byte));
        core::hash_utility::hash_combine(fallback_hash, static_cast<std::size_t>(chunk.sequence_number()));
        return (fallback_hash % pool_size);
    }

    bool PeerSession::owns_stream(core::TransportHandle const stream_handle) const noexcept
    {
        return this->find_lane_index_by_stream(stream_handle).has_value();
    }

    std::vector<core::TransportHandle> PeerSession::active_stream_handles() const
    {
        std::vector<core::TransportHandle> handles;
        for (ReliableStreamLane const &lane : this->m_reliable_stream_lanes)
            if ((lane.stream_handle != core::TransportHandle::INVALID) && (std::find(handles.begin(), handles.end(), lane.stream_handle) == handles.end()))
                handles.push_back(lane.stream_handle);
        return handles;
    }

    void PeerSession::attach_lane_stream(std::size_t const lane_index, core::TransportHandle const stream_handle) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        this->m_reliable_stream_lanes[lane_index].stream_handle = stream_handle;
    }

    bool PeerSession::has_active_bulk_lane() const noexcept
    {
        for (ReliableStreamLane const &lane : this->m_reliable_stream_lanes)
            if ((lane.active_sequence_number != 0) && lane.active_sequence_is_bulk)
                return true;

        return false;
    }

    void PeerSession::bind_lane_sequence(std::size_t const lane_index, uint64_t const sequence_number, NodeIdentifier const &source_identifier, bool const is_bulk) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;

        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        lane.active_sequence_number = sequence_number;
        lane.active_source_identifier = source_identifier;
        lane.active_sequence_is_bulk = is_bulk;
        lane.write_cursor = StreamWriteCursor{nullptr, 0};
    }

    void PeerSession::release_lane_sequence(std::size_t const lane_index) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;

        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        lane.active_sequence_number = 0;
        lane.active_source_identifier.fill(0);
        lane.active_sequence_is_bulk = false;
        lane.write_cursor = StreamWriteCursor{nullptr, 0};
    }

    void PeerSession::clear_lane_stream(std::size_t const lane_index) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;

        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        lane.stream_handle = core::TransportHandle::INVALID;
        lane.active_sequence_number = 0;
        lane.active_source_identifier.fill(0);
        lane.active_sequence_is_bulk = false;
        lane.write_cursor = StreamWriteCursor{nullptr, 0};
    }

    void PeerSession::bind_active_chunk(MessageDescriptor const *const chunk_pointer, std::optional<std::size_t> const lane_index) noexcept
    {
        StreamWriteCursor *const cursor = this->resolve_write_cursor(lane_index);
        if ((cursor != nullptr) && (cursor->active_chunk_pointer != chunk_pointer))
        {
            cursor->active_chunk_pointer = chunk_pointer;
            cursor->bytes_sent = 0;
        }
    }

    std::size_t PeerSession::active_chunk_bytes_sent(std::optional<std::size_t> const lane_index) const noexcept
    {
        StreamWriteCursor const *const cursor = this->resolve_write_cursor(lane_index);
        return ((cursor != nullptr) ? cursor->bytes_sent : 0);
    }

    void PeerSession::advance_active_chunk_bytes_sent(std::size_t const byte_count, std::optional<std::size_t> const lane_index) noexcept
    {
        StreamWriteCursor *const cursor = this->resolve_write_cursor(lane_index);
        if (cursor == nullptr)
            return;

        std::size_t const maximum_allowed = std::numeric_limits<std::size_t>::max();
        if (byte_count > (maximum_allowed - cursor->bytes_sent))
            cursor->bytes_sent = maximum_allowed;
        else
            cursor->bytes_sent += byte_count;
    }

    void PeerSession::reset_active_chunk_bytes_sent(std::optional<std::size_t> const lane_index) noexcept
    {
        StreamWriteCursor *const cursor = this->resolve_write_cursor(lane_index);
        if (cursor != nullptr)
        {
            cursor->active_chunk_pointer = nullptr;
            cursor->bytes_sent = 0;
        }
    }

    NodeIdentifier const &PeerSession::remote_identifier() const noexcept
    {
        return this->m_remote_identifier;
    }

    void PeerSession::set_remote_identifier(NodeIdentifier const &identifier)
    {
        this->m_remote_identifier = identifier;
    }

    std::string const &PeerSession::peer_address() const noexcept
    {
        return this->m_peer_address;
    }

    void PeerSession::set_peer_address(std::string const &address)
    {
        this->m_peer_address = address;
    }

    bool PeerSession::is_handshake_completed() const noexcept
    {
        return this->m_is_handshake_completed;
    }

    void PeerSession::set_handshake_completed(bool const completed) noexcept
    {
        if (this->m_is_handshake_completed != completed)
        {
            this->m_is_handshake_completed = completed;
            if (this->m_connected_peers_counter != nullptr)
            {
                if (completed)
                    this->m_connected_peers_counter->fetch_add(1U, std::memory_order_release);
                else
                    this->m_connected_peers_counter->fetch_sub(1U, std::memory_order_release);
            }
        }
    }

    std::chrono::steady_clock::time_point PeerSession::last_handshake_sent_time() const noexcept
    {
        return this->m_last_handshake_sent_time;
    }

    void PeerSession::set_last_handshake_sent_time(std::chrono::steady_clock::time_point const sent_time) noexcept
    {
        this->m_last_handshake_sent_time = sent_time;
    }

    bool PeerSession::is_outbound() const noexcept
    {
        return this->m_is_outbound;
    }

    bool PeerSession::is_local_shared_memory() const noexcept
    {
        return this->m_is_local_shared_memory;
    }

    void PeerSession::set_is_local_shared_memory(bool const is_local) noexcept
    {
        this->m_is_local_shared_memory = is_local;
    }

    void PeerSession::nullify_stream_references(core::TransportHandle const stream_handle) noexcept
    {
        if (stream_handle == core::TransportHandle::INVALID)
            return;

        bool matched_any_lane = false;
        for (std::size_t lane_index = 0; lane_index < this->m_reliable_stream_lanes.size(); ++lane_index)
        {
            ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
            if (lane.stream_handle == stream_handle)
            {
                uint64_t const aborted_sequence_number = lane.active_sequence_number;
                NodeIdentifier const aborted_source_identifier = lane.active_source_identifier;
                this->clear_lane_stream(lane_index);
                matched_any_lane = true;

                if (aborted_sequence_number != 0)
                {
                    MessageDescriptor const *const active_chunk = this->m_control_write_cursor.active_chunk_pointer;
                    if ((this->m_reliable_stream_lanes.size() == 1) || ((active_chunk != nullptr) && (active_chunk->sequence_number() == aborted_sequence_number) && (active_chunk->source_node_identifier() == aborted_source_identifier)))
                        this->m_control_write_cursor = StreamWriteCursor{nullptr, 0};

                    this->record_dropped_sequence(aborted_source_identifier, aborted_sequence_number);
                    this->purge_aborted_sequence(aborted_source_identifier, aborted_sequence_number);
                }
            }
        }

        if (matched_any_lane && !this->m_outbound_queue.empty())
            this->request_write();
    }

    void PeerSession::request_write() noexcept
    {
        if (this->m_reactor == nullptr)
            return;

        if (this->m_transport_handle != core::TransportHandle::INVALID)
            this->m_reactor->request_write(this->m_transport_handle);

        std::vector<core::TransportHandle> notified_streams;
        for (ReliableStreamLane const &lane : this->m_reliable_stream_lanes)
        {
            if ((lane.stream_handle != core::TransportHandle::INVALID) && (lane.stream_handle != this->m_transport_handle) && (std::find(notified_streams.begin(), notified_streams.end(), lane.stream_handle) == notified_streams.end()))
            {
                notified_streams.push_back(lane.stream_handle);
                this->m_reactor->request_write(lane.stream_handle);
            }
        }
    }

    void PeerSession::set_ingress_paused(bool const paused)
    {
        if (this->m_reactor == nullptr)
            return;

        for (core::TransportHandle const child_stream : this->active_stream_handles())
            if (child_stream != this->m_transport_handle)
                (paused ? this->m_reactor->pause_stream(child_stream) : this->m_reactor->resume_stream(child_stream));

        if (this->m_transport_handle != core::TransportHandle::INVALID)
            (paused ? this->m_reactor->pause_stream(this->m_transport_handle) : this->m_reactor->resume_stream(this->m_transport_handle));
    }

    PeerLimit const &PeerSession::limit() const noexcept
    {
        return this->m_limit;
    }

    void PeerSession::set_limit(PeerLimit const &limit) noexcept
    {
        this->m_limit = limit;
    }

    void PeerSession::record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        if ((sequence_number == 0) || core::is_node_identifier_empty(source_identifier))
            return;

        if (this->m_drop_observer != nullptr)
            this->m_drop_observer->on_sequence_dropped(this->m_transport_handle, source_identifier, sequence_number);

        bool const already_present = this->is_sequence_dropped(source_identifier, sequence_number);
        if (!already_present)
        {
            while (this->m_dropped_sequences.size() >= DEFAULT_DROPPED_SEQUENCE_HISTORY_LIMIT)
                this->m_dropped_sequences.erase(this->m_dropped_sequences.begin());

            this->m_dropped_sequences.push_back(DroppedReliableSequence{source_identifier, sequence_number});
        }
    }

    bool PeerSession::is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        if ((sequence_number == 0) || core::is_node_identifier_empty(source_identifier) || this->m_dropped_sequences.empty())
            return false;

        return (std::find_if(this->m_dropped_sequences.begin(), this->m_dropped_sequences.end(),
                             [&source_identifier, sequence_number](DroppedReliableSequence const &entry)
                             {
                                 return ((entry.source_identifier == source_identifier) && (entry.sequence_number == sequence_number));
                             }) != this->m_dropped_sequences.end());
    }
} // namespace sss::communication
