#include "messaging/reliable_relay_tracker.hpp"
#include "utility/node_identifier_utility.hpp"

#include <algorithm>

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
            for (auto const &existing_chunk : chunk_descriptors)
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

    ReliableRelayTracker::ReliableRelayTracker()
        : m_pending_relays(),
          m_pending_acknowledgments()
    {
    }

    std::vector<MeshPendingReliableRelay> &ReliableRelayTracker::pending_relays() noexcept
    {
        return this->m_pending_relays;
    }

    std::vector<MeshPendingReliableRelay> const &ReliableRelayTracker::pending_relays() const noexcept
    {
        return this->m_pending_relays;
    }

    std::vector<MeshPendingAcknowledgment> &ReliableRelayTracker::pending_acknowledgments() noexcept
    {
        return this->m_pending_acknowledgments;
    }

    void ReliableRelayTracker::add_relay(MeshPendingReliableRelay relay)
    {
        if ((relay.sequence_number == 0) || is_node_identifier_empty(relay.source_identifier))
            return;

        auto const null_iterator = std::remove(relay.pending_peers.begin(), relay.pending_peers.end(), nullptr);
        relay.pending_peers.erase(null_iterator, relay.pending_peers.end());

        for (auto peer_iterator = relay.pending_peers.begin(); peer_iterator != relay.pending_peers.end(); ++peer_iterator)
        {
            auto const duplicate_iterator = std::remove(std::next(peer_iterator), relay.pending_peers.end(), *peer_iterator);
            relay.pending_peers.erase(duplicate_iterator, relay.pending_peers.end());
        }

        auto const empty_target_iterator = std::remove_if(relay.deferred_shared_memory_target_peers.begin(), relay.deferred_shared_memory_target_peers.end(),
                                                          [](NodeIdentifier const &target_peer)
                                                          {
                                                              return is_node_identifier_empty(target_peer);
                                                          });
        relay.deferred_shared_memory_target_peers.erase(empty_target_iterator, relay.deferred_shared_memory_target_peers.end());

        for (auto target_iterator = relay.deferred_shared_memory_target_peers.begin(); target_iterator != relay.deferred_shared_memory_target_peers.end(); ++target_iterator)
        {
            auto const duplicate_target_iterator = std::remove(std::next(target_iterator), relay.deferred_shared_memory_target_peers.end(), *target_iterator);
            relay.deferred_shared_memory_target_peers.erase(duplicate_target_iterator, relay.deferred_shared_memory_target_peers.end());
        }

        if (relay.needs_shared_memory_write && relay.deferred_shared_memory_target_peers.empty())
            relay.needs_shared_memory_write = false;

        if (relay.pending_peers.empty() && !relay.needs_shared_memory_write && (relay.source_websocket_instance == nullptr) && (relay.deferred_acknowledgment_peer == nullptr))
            return;

        MeshPendingReliableRelay *existing_relay = this->find_relay(relay.source_identifier, relay.sequence_number);
        if (existing_relay != nullptr)
        {
            if ((existing_relay->source_websocket_instance == nullptr) && (relay.source_websocket_instance != nullptr))
                existing_relay->source_websocket_instance = relay.source_websocket_instance;
            if ((existing_relay->deferred_acknowledgment_peer == nullptr) && (relay.deferred_acknowledgment_peer != nullptr))
                existing_relay->deferred_acknowledgment_peer = relay.deferred_acknowledgment_peer;
            if (existing_relay->subject.empty() && !relay.subject.empty())
                existing_relay->subject = std::move(relay.subject);
            if ((existing_relay->origin_timestamp_milliseconds == 0) && (relay.origin_timestamp_milliseconds != 0))
                existing_relay->origin_timestamp_milliseconds = relay.origin_timestamp_milliseconds;
            if (relay.needs_shared_memory_write)
            {
                existing_relay->needs_shared_memory_write = true;
                for (NodeIdentifier const &target_peer : relay.deferred_shared_memory_target_peers)
                    if (!is_node_identifier_empty(target_peer) && (std::find(existing_relay->deferred_shared_memory_target_peers.begin(), existing_relay->deferred_shared_memory_target_peers.end(), target_peer) == existing_relay->deferred_shared_memory_target_peers.end()))
                        existing_relay->deferred_shared_memory_target_peers.push_back(target_peer);
            }
            if ((existing_relay->deferred_payload_storage == nullptr) && (relay.deferred_payload_storage != nullptr))
                existing_relay->deferred_payload_storage = std::move(relay.deferred_payload_storage);
            for (auto const &chunk : relay.chunk_descriptors)
                insert_chunk_descriptor_ordered(existing_relay->chunk_descriptors, chunk);
            for (struct lws *peer_instance : relay.pending_peers)
                if ((peer_instance != nullptr) && (std::find(existing_relay->pending_peers.begin(), existing_relay->pending_peers.end(), peer_instance) == existing_relay->pending_peers.end()))
                    existing_relay->pending_peers.push_back(peer_instance);
            return;
        }

        std::vector<std::shared_ptr<MessageDescriptor>> ordered_chunks;
        ordered_chunks.reserve(relay.chunk_descriptors.size());
        for (auto const &chunk : relay.chunk_descriptors)
            insert_chunk_descriptor_ordered(ordered_chunks, chunk);
        relay.chunk_descriptors = std::move(ordered_chunks);

        this->m_pending_relays.push_back(std::move(relay));
    }

    MeshPendingReliableRelay *ReliableRelayTracker::find_relay(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return nullptr;

        for (auto &relay_entry : this->m_pending_relays)
            if ((relay_entry.source_identifier == source_identifier) && (relay_entry.sequence_number == sequence_number))
                return &relay_entry;
        return nullptr;
    }

    void ReliableRelayTracker::record_or_update_pending_chunk(std::shared_ptr<MessageDescriptor> const &chunk_descriptor, struct lws *connection_websocket_instance, std::chrono::steady_clock::time_point const creation_time)
    {
        if (!chunk_descriptor || (connection_websocket_instance == nullptr) || (chunk_descriptor->sequence_number() == 0) || is_node_identifier_empty(chunk_descriptor->source_node_identifier()))
            return;

        MeshPendingReliableRelay *existing_relay = this->find_relay(chunk_descriptor->source_node_identifier(), chunk_descriptor->sequence_number());

        if (existing_relay != nullptr)
        {
            if (existing_relay->subject.empty() && !chunk_descriptor->subject().empty())
                existing_relay->subject = chunk_descriptor->subject();
            insert_chunk_descriptor_ordered(existing_relay->chunk_descriptors, chunk_descriptor);
            if (std::find(existing_relay->pending_peers.begin(), existing_relay->pending_peers.end(), connection_websocket_instance) == existing_relay->pending_peers.end())
                existing_relay->pending_peers.push_back(connection_websocket_instance);
        }
        else
        {
            MeshPendingReliableRelay pending_relay;
            pending_relay.source_websocket_instance = nullptr;
            pending_relay.source_identifier = chunk_descriptor->source_node_identifier();
            pending_relay.sequence_number = chunk_descriptor->sequence_number();
            pending_relay.subject = chunk_descriptor->subject();
            pending_relay.chunk_descriptors.push_back(chunk_descriptor);
            pending_relay.pending_peers.push_back(connection_websocket_instance);
            pending_relay.creation_time = creation_time;
            this->add_relay(std::move(pending_relay));
        }
    }

    void ReliableRelayTracker::record_acknowledgment(struct lws *websocket_instance, uint64_t sequence_number, NodeIdentifier const &origin_identifier, std::chrono::steady_clock::time_point timestamp)
    {
        if ((websocket_instance == nullptr) || (sequence_number == 0) || is_node_identifier_empty(origin_identifier))
            return;

        for (MeshPendingAcknowledgment const &existing_acknowledgment : this->m_pending_acknowledgments)
            if ((existing_acknowledgment.websocket_instance == websocket_instance) && (existing_acknowledgment.sequence_number == sequence_number) && (existing_acknowledgment.origin_identifier == origin_identifier))
                return;
        this->m_pending_acknowledgments.push_back(MeshPendingAcknowledgment{websocket_instance, EndpointIdentifier::INVALID, sequence_number, origin_identifier, timestamp});
    }

    void ReliableRelayTracker::record_acknowledgment(EndpointIdentifier const endpoint_identifier, uint64_t sequence_number, NodeIdentifier const &origin_identifier, std::chrono::steady_clock::time_point timestamp)
    {
        if ((endpoint_identifier == EndpointIdentifier::INVALID) || (endpoint_identifier == EndpointIdentifier::LOCAL_NODE) || (sequence_number == 0) || is_node_identifier_empty(origin_identifier))
            return;

        for (MeshPendingAcknowledgment const &existing_acknowledgment : this->m_pending_acknowledgments)
            if ((existing_acknowledgment.endpoint_identifier == endpoint_identifier) && (existing_acknowledgment.sequence_number == sequence_number) && (existing_acknowledgment.origin_identifier == origin_identifier))
                return;
        this->m_pending_acknowledgments.push_back(MeshPendingAcknowledgment{nullptr, endpoint_identifier, sequence_number, origin_identifier, timestamp});
    }

    std::vector<MeshPendingAcknowledgment> ReliableRelayTracker::pop_pending_acknowledgments()
    {
        std::vector<MeshPendingAcknowledgment> drained_acknowledgments = std::move(this->m_pending_acknowledgments);
        this->m_pending_acknowledgments.clear();
        return drained_acknowledgments;
    }

    void ReliableRelayTracker::purge_peer_references(struct lws *websocket_instance, std::function<bool(struct lws *)> const &is_matching, NodeIdentifier const &disconnected_identifier)
    {
        auto const matcher = (is_matching ? is_matching : [websocket_instance](struct lws *candidate)
        {
            return ((candidate != nullptr) && (candidate == websocket_instance));
        });

        auto acknowledgment_iterator = std::remove_if(this->m_pending_acknowledgments.begin(), this->m_pending_acknowledgments.end(),
                                                      [&matcher, &disconnected_identifier](MeshPendingAcknowledgment const &pending_acknowledgment)
                                                      {
                                                          if (pending_acknowledgment.websocket_instance != nullptr)
                                                              return matcher(pending_acknowledgment.websocket_instance);
                                                          if (!is_node_identifier_empty(disconnected_identifier) && (pending_acknowledgment.origin_identifier == disconnected_identifier))
                                                              return true;
                                                          return false;
                                                      });
        this->m_pending_acknowledgments.erase(acknowledgment_iterator, this->m_pending_acknowledgments.end());

        for (auto &pending_relay : this->m_pending_relays)
        {
            if ((pending_relay.source_websocket_instance != nullptr) && ((pending_relay.source_websocket_instance == websocket_instance) || matcher(pending_relay.source_websocket_instance)))
                pending_relay.source_websocket_instance = nullptr;
            if ((pending_relay.deferred_acknowledgment_peer != nullptr) && ((pending_relay.deferred_acknowledgment_peer == websocket_instance) || matcher(pending_relay.deferred_acknowledgment_peer)))
                pending_relay.deferred_acknowledgment_peer = nullptr;

            auto peer_position = std::remove_if(pending_relay.pending_peers.begin(), pending_relay.pending_peers.end(), matcher);
            pending_relay.pending_peers.erase(peer_position, pending_relay.pending_peers.end());

            if (pending_relay.pending_peers.empty() && !pending_relay.needs_shared_memory_write)
            {
                pending_relay.chunk_descriptors.clear();
                pending_relay.deferred_payload_storage.reset();
            }

            if (!is_node_identifier_empty(disconnected_identifier))
            {
                auto target_peer_position = std::remove(pending_relay.deferred_shared_memory_target_peers.begin(), pending_relay.deferred_shared_memory_target_peers.end(), disconnected_identifier);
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

    void ReliableRelayTracker::evict_expired_relays(std::chrono::steady_clock::time_point current_time, uint32_t timeout_milliseconds, std::function<void(MeshPendingReliableRelay &)> const &on_expired_callback)
    {
        for (auto relay_iterator = this->m_pending_relays.begin(); relay_iterator != this->m_pending_relays.end();)
        {
            auto const elapsed_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>((current_time - relay_iterator->creation_time)).count();
            if (elapsed_milliseconds >= timeout_milliseconds)
            {
                if (on_expired_callback)
                    on_expired_callback(*relay_iterator);
                relay_iterator = this->m_pending_relays.erase(relay_iterator);
            }
            else
            {
                ++relay_iterator;
            }
        }
    }

    void ReliableRelayTracker::prune_dropped_sequence_peer(NodeIdentifier const &source_identifier, uint64_t const sequence_number, struct lws *websocket_instance)
    {
        if ((websocket_instance == nullptr) || (sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return;

        for (auto &pending_relay : this->m_pending_relays)
        {
            if ((pending_relay.source_identifier == source_identifier) && (pending_relay.sequence_number == sequence_number))
            {
                auto peer_iterator = std::find(pending_relay.pending_peers.begin(), pending_relay.pending_peers.end(), websocket_instance);
                if (peer_iterator != pending_relay.pending_peers.end())
                {
                    pending_relay.pending_peers.erase(peer_iterator);
                    if (pending_relay.pending_peers.empty() && !pending_relay.needs_shared_memory_write)
                    {
                        pending_relay.chunk_descriptors.clear();
                        pending_relay.deferred_payload_storage.reset();
                        pending_relay.deferred_acknowledgment_peer = nullptr;
                    }
                }
                break;
            }
        }
    }

    std::size_t ReliableRelayTracker::relay_count() const noexcept
    {
        return this->m_pending_relays.size();
    }

    std::size_t ReliableRelayTracker::acknowledgment_count() const noexcept
    {
        return this->m_pending_acknowledgments.size();
    }

    void ReliableRelayTracker::clear() noexcept
    {
        this->m_pending_relays.clear();
        this->m_pending_acknowledgments.clear();
    }
} // namespace sss::communication
