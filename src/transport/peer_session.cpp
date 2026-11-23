#include "transport/peer_session.hpp"
#include "transport/stream_frame_decoder.hpp"
#include "utility/hash_utility.hpp"

#include <libwebsockets.h>

#include <algorithm>
#include <limits>
#include <utility>

namespace sss::communication
{
    PeerSession::PeerSession(struct lws *websocket_instance, std::string const &peer_address, bool is_outbound, std::size_t maximum_pending_frames, PeerLimit const &limit, std::size_t reliable_stream_pool_size)
        : m_websocket_instance(websocket_instance),
          m_endpoint_identifier(EndpointIdentifier::INVALID),
          m_reliable_stream_lanes(((reliable_stream_pool_size == 0) ? 1 : reliable_stream_pool_size), ReliableStreamLane{nullptr, 0, NodeIdentifier{}, nullptr, 0}),
          m_remote_identifier(),
          m_peer_address(peer_address),
          m_is_handshake_completed(false),
          m_last_handshake_sent_time(),
          m_is_outbound(is_outbound),
          m_is_local_shared_memory(false),
          m_transmission_queue(maximum_pending_frames),
          m_inbound_buffer(),
          m_limit(limit),
          m_on_mutation_callback(nullptr),
          m_dropped_sequence_tracker(DroppedSequenceTracker::DEFAULT_CAPACITY_LIMIT),
          m_write_notifier(nullptr),
          m_stream_pause_controller(nullptr),
          m_stream_disconnect_controller(nullptr)
    {
    }

    PeerSession::~PeerSession()
    {
        if (this->m_stream_disconnect_controller)
        {
            for (ReliableStreamLane &lane : this->m_reliable_stream_lanes)
            {
                if ((lane.stream_websocket_instance != nullptr) && (lane.stream_websocket_instance != this->m_websocket_instance))
                {
                    this->m_stream_disconnect_controller(lane.stream_websocket_instance);
                    lane.stream_websocket_instance = nullptr;
                }
            }
        }
    }

    PeerSession::PeerSession(PeerSession &&other) noexcept
        : m_websocket_instance(other.m_websocket_instance),
          m_endpoint_identifier(other.m_endpoint_identifier),
          m_reliable_stream_lanes(std::move(other.m_reliable_stream_lanes)),
          m_remote_identifier(std::move(other.m_remote_identifier)),
          m_peer_address(std::move(other.m_peer_address)),
          m_is_handshake_completed(other.m_is_handshake_completed),
          m_last_handshake_sent_time(other.m_last_handshake_sent_time),
          m_is_outbound(other.m_is_outbound),
          m_is_local_shared_memory(other.m_is_local_shared_memory),
          m_transmission_queue(std::move(other.m_transmission_queue)),
          m_inbound_buffer(std::move(other.m_inbound_buffer)),
          m_limit(std::move(other.m_limit)),
          m_on_mutation_callback(std::move(other.m_on_mutation_callback)),
          m_dropped_sequence_tracker(std::move(other.m_dropped_sequence_tracker)),
          m_write_notifier(std::move(other.m_write_notifier)),
          m_stream_pause_controller(std::move(other.m_stream_pause_controller)),
          m_stream_disconnect_controller(std::move(other.m_stream_disconnect_controller))
    {
        other.m_websocket_instance = nullptr;
        other.m_endpoint_identifier = EndpointIdentifier::INVALID;
        other.m_reliable_stream_lanes.clear();
        other.m_remote_identifier.fill(0);
        other.m_is_handshake_completed = false;
        other.m_is_outbound = false;
        other.m_is_local_shared_memory = false;
        other.m_on_mutation_callback = nullptr;
        other.m_write_notifier = nullptr;
        other.m_stream_pause_controller = nullptr;
        other.m_stream_disconnect_controller = nullptr;
    }

    PeerSession &PeerSession::operator=(PeerSession &&other) noexcept
    {
        if (this != &other)
        {
            if (this->m_stream_disconnect_controller)
            {
                for (ReliableStreamLane &lane : this->m_reliable_stream_lanes)
                {
                    if ((lane.stream_websocket_instance != nullptr) && (lane.stream_websocket_instance != this->m_websocket_instance))
                    {
                        this->m_stream_disconnect_controller(lane.stream_websocket_instance);
                        lane.stream_websocket_instance = nullptr;
                    }
                }
            }

            this->m_websocket_instance = other.m_websocket_instance;
            this->m_endpoint_identifier = other.m_endpoint_identifier;
            this->m_reliable_stream_lanes = std::move(other.m_reliable_stream_lanes);
            this->m_remote_identifier = std::move(other.m_remote_identifier);
            this->m_peer_address = std::move(other.m_peer_address);
            this->m_is_handshake_completed = other.m_is_handshake_completed;
            this->m_last_handshake_sent_time = other.m_last_handshake_sent_time;
            this->m_is_outbound = other.m_is_outbound;
            this->m_is_local_shared_memory = other.m_is_local_shared_memory;
            this->m_transmission_queue = std::move(other.m_transmission_queue);
            this->m_inbound_buffer = std::move(other.m_inbound_buffer);
            this->m_limit = std::move(other.m_limit);
            this->m_on_mutation_callback = std::move(other.m_on_mutation_callback);
            this->m_dropped_sequence_tracker = std::move(other.m_dropped_sequence_tracker);
            this->m_write_notifier = std::move(other.m_write_notifier);
            this->m_stream_pause_controller = std::move(other.m_stream_pause_controller);
            this->m_stream_disconnect_controller = std::move(other.m_stream_disconnect_controller);

            other.m_websocket_instance = nullptr;
            other.m_endpoint_identifier = EndpointIdentifier::INVALID;
            other.m_reliable_stream_lanes.clear();
            other.m_remote_identifier.fill(0);
            other.m_is_handshake_completed = false;
            other.m_is_outbound = false;
            other.m_is_local_shared_memory = false;
            other.m_on_mutation_callback = nullptr;
            other.m_write_notifier = nullptr;
            other.m_stream_pause_controller = nullptr;
            other.m_stream_disconnect_controller = nullptr;
        }
        return *this;
    }

    void PeerSession::evict_stagnant_unreliable_chunks(uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time)
    {
        this->m_transmission_queue.evict_stagnant_unreliable_chunks(stagnation_timeout_milliseconds, current_time,
                                                                    [this](NodeIdentifier const &source_identifier, uint64_t const sequence_number)
                                                                    {
                                                                        this->record_dropped_sequence(source_identifier, sequence_number);
                                                                    });
    }

    bool PeerSession::enqueue_chunk(std::shared_ptr<MessageDescriptor> const &chunk, bool drop_stagnant_enabled, uint32_t stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point current_time)
    {
        bool const enqueued = this->m_transmission_queue.enqueue_chunk(
            chunk, drop_stagnant_enabled, stagnation_timeout_milliseconds, current_time,
            [this](NodeIdentifier const &source_identifier, uint64_t const sequence_number)
            {
                return this->is_sequence_dropped(source_identifier, sequence_number);
            },
            [this](NodeIdentifier const &source_identifier, uint64_t const sequence_number)
            {
                this->record_dropped_sequence(source_identifier, sequence_number);
            },
            [this](uint64_t const sequence_number, NodeIdentifier const &source_identifier)
            {
                bool matched_any_lane = false;
                for (std::size_t lane_index = 0; lane_index < this->m_reliable_stream_lanes.size(); ++lane_index)
                {
                    ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
                    if ((lane.active_sequence_number == sequence_number) && (lane.active_source_identifier == source_identifier))
                    {
                        if ((lane.stream_websocket_instance != nullptr) && (lane.stream_websocket_instance != this->m_websocket_instance) && this->m_stream_disconnect_controller)
                            this->m_stream_disconnect_controller(lane.stream_websocket_instance);
                        this->clear_lane_stream(lane_index);
                        matched_any_lane = true;
                    }
                }
                if (matched_any_lane)
                {
                    MessageDescriptor const *const active_queue_chunk = this->m_transmission_queue.active_chunk_pointer();
                    if ((this->m_reliable_stream_lanes.size() == 1) || ((active_queue_chunk != nullptr) && (active_queue_chunk->sequence_number() == sequence_number) && (active_queue_chunk->source_node_identifier() == source_identifier)))
                        this->m_transmission_queue.reset_active_chunk_bytes_sent();
                }
            });

        if (!enqueued && !this->m_transmission_queue.empty())
            this->request_write();

        return enqueued;
    }

    std::shared_ptr<MessageDescriptor> PeerSession::pop_next_chunk()
    {
        return this->m_transmission_queue.pop_next_chunk();
    }

    std::shared_ptr<MessageDescriptor> PeerSession::peek_next_chunk() const
    {
        return this->m_transmission_queue.peek_next_chunk();
    }

    std::shared_ptr<MessageDescriptor> PeerSession::peek_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier) const
    {
        return this->m_transmission_queue.peek_chunk_for_sequence(sequence_number, source_identifier);
    }

    std::shared_ptr<MessageDescriptor> PeerSession::pop_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier)
    {
        return this->m_transmission_queue.pop_chunk_for_sequence(sequence_number, source_identifier);
    }

    std::size_t PeerSession::pending_count() const noexcept
    {
        return this->m_transmission_queue.pending_count();
    }

    std::size_t PeerSession::maximum_pending_frames() const noexcept
    {
        return this->m_transmission_queue.maximum_pending_frames();
    }

    std::shared_ptr<std::atomic<uint32_t>> const &PeerSession::pending_count_tracker() const noexcept
    {
        return this->m_transmission_queue.pending_count_tracker();
    }

    bool PeerSession::contains_chunk(std::shared_ptr<MessageDescriptor> const &chunk) const noexcept
    {
        return this->m_transmission_queue.contains_chunk(chunk);
    }

    bool PeerSession::has_pending_handshake() const noexcept
    {
        auto const peeked = this->m_transmission_queue.peek_next_chunk();
        return ((peeked != nullptr) && (peeked->sequence_number() == 0));
    }

    bool PeerSession::empty() const noexcept
    {
        return this->m_transmission_queue.empty();
    }

    struct lws *PeerSession::websocket_instance() const noexcept
    {
        return this->m_websocket_instance;
    }

    EndpointIdentifier PeerSession::endpoint_identifier() const noexcept
    {
        return this->m_endpoint_identifier;
    }

    void PeerSession::set_endpoint_identifier(EndpointIdentifier const endpoint_identifier) noexcept
    {
        this->m_endpoint_identifier = endpoint_identifier;
        if (this->m_on_mutation_callback)
            this->m_on_mutation_callback();
    }

    struct lws *PeerSession::active_stream_websocket_instance() const noexcept
    {
        if (this->m_reliable_stream_lanes.empty())
            return nullptr;
        return this->m_reliable_stream_lanes.front().stream_websocket_instance;
    }

    uint64_t PeerSession::active_stream_sequence_number() const noexcept
    {
        if (this->m_reliable_stream_lanes.empty())
            return 0;
        return this->m_reliable_stream_lanes.front().active_sequence_number;
    }

    NodeIdentifier const &PeerSession::active_stream_source_identifier() const noexcept
    {
        static NodeIdentifier const empty_identifier{};
        if (this->m_reliable_stream_lanes.empty())
            return empty_identifier;
        return this->m_reliable_stream_lanes.front().active_source_identifier;
    }

    void PeerSession::attach_active_stream(struct lws *stream_websocket_instance, uint64_t const sequence_number, NodeIdentifier const &source_identifier) noexcept
    {
        if (this->m_reliable_stream_lanes.empty())
            return;
        this->attach_lane_stream(0, stream_websocket_instance);
        this->bind_lane_sequence(0, sequence_number, source_identifier);
        this->m_transmission_queue.reset_active_chunk_bytes_sent();
    }

    void PeerSession::clear_active_stream() noexcept
    {
        if (this->m_reliable_stream_lanes.empty())
            return;
        this->clear_lane_stream(0);
        this->m_transmission_queue.reset_active_chunk_bytes_sent();
    }

    std::size_t PeerSession::reliable_stream_pool_size() const noexcept
    {
        return (this->m_reliable_stream_lanes.empty() ? 1 : this->m_reliable_stream_lanes.size());
    }

    ReliableStreamLane const &PeerSession::reliable_stream_lane(std::size_t const lane_index) const noexcept
    {
        static ReliableStreamLane const empty_lane{nullptr, 0, NodeIdentifier{}, nullptr, 0};
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return empty_lane;
        return this->m_reliable_stream_lanes[lane_index];
    }

    std::optional<std::size_t> PeerSession::find_lane_index_by_stream(struct lws *stream_websocket_instance) const noexcept
    {
        if (stream_websocket_instance == nullptr)
            return std::nullopt;

        for (std::size_t lane_index = 0; lane_index < this->m_reliable_stream_lanes.size(); ++lane_index)
            if (this->m_reliable_stream_lanes[lane_index].stream_websocket_instance == stream_websocket_instance)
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
            hash_utility::hash_combine(fallback_hash, static_cast<std::size_t>(identifier_byte));
        hash_utility::hash_combine(fallback_hash, static_cast<std::size_t>(chunk.sequence_number()));
        return (fallback_hash % pool_size);
    }

    bool PeerSession::owns_stream(struct lws *stream_websocket_instance) const noexcept
    {
        return this->find_lane_index_by_stream(stream_websocket_instance).has_value();
    }

    std::vector<struct lws *> PeerSession::active_stream_handles() const
    {
        std::vector<struct lws *> handles;
        for (ReliableStreamLane const &lane : this->m_reliable_stream_lanes)
            if ((lane.stream_websocket_instance != nullptr) && (std::find(handles.begin(), handles.end(), lane.stream_websocket_instance) == handles.end()))
                handles.push_back(lane.stream_websocket_instance);
        return handles;
    }

    void PeerSession::attach_lane_stream(std::size_t const lane_index, struct lws *stream_websocket_instance) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        this->m_reliable_stream_lanes[lane_index].stream_websocket_instance = stream_websocket_instance;
    }

    void PeerSession::bind_lane_sequence(std::size_t const lane_index, uint64_t const sequence_number, NodeIdentifier const &source_identifier) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        lane.active_sequence_number = sequence_number;
        lane.active_source_identifier = source_identifier;
        lane.active_chunk_pointer = nullptr;
        lane.active_chunk_bytes_sent = 0;
    }

    void PeerSession::release_lane_sequence(std::size_t const lane_index) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        lane.active_sequence_number = 0;
        lane.active_source_identifier.fill(0);
        lane.active_chunk_pointer = nullptr;
        lane.active_chunk_bytes_sent = 0;
    }

    void PeerSession::clear_lane_stream(std::size_t const lane_index) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        lane.stream_websocket_instance = nullptr;
        lane.active_sequence_number = 0;
        lane.active_source_identifier.fill(0);
        lane.active_chunk_pointer = nullptr;
        lane.active_chunk_bytes_sent = 0;
    }

    void PeerSession::bind_lane_chunk(std::size_t const lane_index, MessageDescriptor const *chunk_pointer) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        if (lane.active_chunk_pointer != chunk_pointer)
        {
            lane.active_chunk_pointer = chunk_pointer;
            lane.active_chunk_bytes_sent = 0;
        }
    }

    std::size_t PeerSession::lane_chunk_bytes_sent(std::size_t const lane_index) const noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return 0;
        return this->m_reliable_stream_lanes[lane_index].active_chunk_bytes_sent;
    }

    void PeerSession::advance_lane_chunk_bytes_sent(std::size_t const lane_index, std::size_t const byte_count) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        std::size_t const maximum_allowed = std::numeric_limits<std::size_t>::max();
        if (byte_count > (maximum_allowed - lane.active_chunk_bytes_sent))
            lane.active_chunk_bytes_sent = maximum_allowed;
        else
            lane.active_chunk_bytes_sent += byte_count;
    }

    void PeerSession::reset_lane_chunk_bytes_sent(std::size_t const lane_index) noexcept
    {
        if (lane_index >= this->m_reliable_stream_lanes.size())
            return;
        ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
        lane.active_chunk_bytes_sent = 0;
        lane.active_chunk_pointer = nullptr;
    }

    void PeerSession::bind_active_chunk(MessageDescriptor const *chunk_pointer) noexcept
    {
        this->m_transmission_queue.bind_active_chunk(chunk_pointer);
    }

    std::size_t PeerSession::active_chunk_bytes_sent() const noexcept
    {
        return this->m_transmission_queue.active_chunk_bytes_sent();
    }

    void PeerSession::advance_active_chunk_bytes_sent(std::size_t const byte_count) noexcept
    {
        this->m_transmission_queue.advance_active_chunk_bytes_sent(byte_count);
    }

    void PeerSession::reset_active_chunk_bytes_sent() noexcept
    {
        this->m_transmission_queue.reset_active_chunk_bytes_sent();
    }

    NodeIdentifier const &PeerSession::remote_identifier() const noexcept
    {
        return this->m_remote_identifier;
    }

    void PeerSession::set_remote_identifier(NodeIdentifier const &identifier)
    {
        this->m_remote_identifier = identifier;
        if (this->m_on_mutation_callback)
            this->m_on_mutation_callback();
    }

    std::string const &PeerSession::peer_address() const noexcept
    {
        return this->m_peer_address;
    }

    void PeerSession::set_peer_address(std::string const &address)
    {
        this->m_peer_address = address;
        if (this->m_on_mutation_callback)
            this->m_on_mutation_callback();
    }

    bool PeerSession::is_handshake_completed() const noexcept
    {
        return this->m_is_handshake_completed;
    }

    void PeerSession::set_handshake_completed(bool const completed) noexcept
    {
        this->m_is_handshake_completed = completed;
        if (this->m_on_mutation_callback)
            this->m_on_mutation_callback();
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
        if (this->m_on_mutation_callback)
            this->m_on_mutation_callback();
    }

    void PeerSession::nullify_stream_references(struct lws *stream_websocket_instance) noexcept
    {
        if (stream_websocket_instance == nullptr)
            return;

        bool matched_any_lane = false;
        for (std::size_t lane_index = 0; lane_index < this->m_reliable_stream_lanes.size(); ++lane_index)
        {
            ReliableStreamLane &lane = this->m_reliable_stream_lanes[lane_index];
            if (lane.stream_websocket_instance == stream_websocket_instance)
            {
                uint64_t const aborted_sequence_number = lane.active_sequence_number;
                NodeIdentifier const aborted_source_identifier = lane.active_source_identifier;
                this->clear_lane_stream(lane_index);
                matched_any_lane = true;

                if (aborted_sequence_number != 0)
                {
                    MessageDescriptor const *const active_queue_chunk = this->m_transmission_queue.active_chunk_pointer();
                    if ((this->m_reliable_stream_lanes.size() == 1) || ((active_queue_chunk != nullptr) && (active_queue_chunk->sequence_number() == aborted_sequence_number) && (active_queue_chunk->source_node_identifier() == aborted_source_identifier)))
                        this->m_transmission_queue.reset_active_chunk_bytes_sent();
                    this->record_dropped_sequence(aborted_source_identifier, aborted_sequence_number);
                    this->m_transmission_queue.purge_aborted_sequence(aborted_source_identifier, aborted_sequence_number);
                }
            }
        }

        if (matched_any_lane && !this->m_transmission_queue.empty())
            this->request_write();
    }

    void PeerSession::set_write_notifier(std::function<void(struct lws *)> notifier) noexcept
    {
        this->m_write_notifier = std::move(notifier);
    }

    void PeerSession::set_stream_pause_controller(std::function<void(struct lws *, bool)> controller) noexcept
    {
        this->m_stream_pause_controller = std::move(controller);
    }

    void PeerSession::set_stream_disconnect_controller(std::function<void(struct lws *)> disconnect_controller) noexcept
    {
        this->m_stream_disconnect_controller = std::move(disconnect_controller);
    }

    void PeerSession::request_write() noexcept
    {
        if (!this->m_write_notifier)
            return;

        if (this->m_websocket_instance != nullptr)
            this->m_write_notifier(this->m_websocket_instance);

        std::vector<struct lws *> notified_streams;
        for (ReliableStreamLane const &lane : this->m_reliable_stream_lanes)
        {
            if ((lane.stream_websocket_instance != nullptr) && (lane.stream_websocket_instance != this->m_websocket_instance) && (std::find(notified_streams.begin(), notified_streams.end(), lane.stream_websocket_instance) == notified_streams.end()))
            {
                notified_streams.push_back(lane.stream_websocket_instance);
                this->m_write_notifier(lane.stream_websocket_instance);
            }
        }
    }

    void PeerSession::set_ingress_paused(bool const paused)
    {
        if (!this->m_stream_pause_controller)
            return;

        for (struct lws *const child_stream : this->active_stream_handles())
            if (child_stream != this->m_websocket_instance)
                this->m_stream_pause_controller(child_stream, paused);

        if (this->m_websocket_instance != nullptr)
            this->m_stream_pause_controller(this->m_websocket_instance, paused);
    }

    bool PeerSession::decode_inbound_stream(StreamFrameDecoder &decoder, struct lws *websocket_instance, struct lws *session_websocket_instance, uint8_t const *inbound_data, std::size_t const payload_length, std::size_t const maximum_allowed_frame_bytes, StreamFrameDecoder::FrameHandler const &frame_handler, StreamFrameDecoder::ViolationHandler const &violation_handler)
    {
        return decoder.decode_payload(websocket_instance, session_websocket_instance, this->m_inbound_buffer, inbound_data, payload_length, maximum_allowed_frame_bytes, frame_handler, violation_handler);
    }

    std::size_t PeerSession::inbound_buffer_size() const noexcept
    {
        return this->m_inbound_buffer.size();
    }

    PeerLimit const &PeerSession::limit() const noexcept
    {
        return this->m_limit;
    }

    void PeerSession::set_limit(PeerLimit const &limit) noexcept
    {
        this->m_limit = limit;
        if (this->m_on_mutation_callback)
            this->m_on_mutation_callback();
    }

    void PeerSession::set_on_mutation_callback(std::function<void()> callback) noexcept
    {
        this->m_on_mutation_callback = std::move(callback);
    }

    void PeerSession::set_sequence_drop_callback(std::function<void(NodeIdentifier const &, uint64_t const)> callback) noexcept
    {
        this->m_dropped_sequence_tracker.set_drop_callback(std::move(callback));
    }

    void PeerSession::record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        this->m_dropped_sequence_tracker.record_dropped_sequence(source_identifier, sequence_number);
    }

    bool PeerSession::is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        return this->m_dropped_sequence_tracker.is_sequence_dropped(source_identifier, sequence_number);
    }
} // namespace sss::communication
