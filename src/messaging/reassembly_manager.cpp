#include "messaging/reassembly_manager.hpp"
#include "utility/node_identifier_utility.hpp"

#include <algorithm>
#include <cstring>

namespace sss::communication
{
    bool operator<(ReassemblyKey const &left, ReassemblyKey const &right) noexcept
    {
        if (left.source_identifier < right.source_identifier)
            return true;
        if (right.source_identifier < left.source_identifier)
            return false;
        return (left.sequence_number < right.sequence_number);
    }

    bool operator==(ReassemblyKey const &left, ReassemblyKey const &right) noexcept
    {
        return ((left.sequence_number == right.sequence_number) && (left.source_identifier == right.source_identifier));
    }

    ReassemblyManager::ReassemblyManager(MemoryArena &arena, uint32_t maximum_orphaned_chunks, uint32_t unreliable_timeout_milliseconds, uint32_t reliable_timeout_milliseconds, uint32_t inline_chunk_threshold, uint32_t context_pool_capacity, std::size_t maximum_message_size_bytes, SequenceCacheTable *drop_table)
        : m_arena(arena),
          m_maximum_orphaned_chunks_per_peer(maximum_orphaned_chunks),
          m_unreliable_reassembly_timeout_milliseconds(unreliable_timeout_milliseconds),
          m_reliable_reassembly_timeout_milliseconds(reliable_timeout_milliseconds),
          m_inline_chunk_threshold(inline_chunk_threshold),
          m_maximum_message_size_bytes(maximum_message_size_bytes),
          m_drop_sequence_cache(drop_table),
          m_mutex(),
          m_chunk_pool(arena, arena.slot_size_bytes()),
          m_context_pool(arena, context_pool_capacity),
          m_reassembly_map(),
          m_pending_drained_message(),
          m_completion_hook(nullptr),
          m_strict_buffer(context_pool_capacity)
    {
        if (drop_table != nullptr)
            this->m_strict_buffer.set_drop_sequence_cache(drop_table);
    }

    ReassemblyManager::~ReassemblyManager()
    {
        this->clear();
    }

    std::size_t ReassemblyManager::count_orphaned_chunks(NodeIdentifier const &source_identifier) const noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        return this->count_orphaned_chunks_locked(source_identifier);
    }

    std::size_t ReassemblyManager::count_orphaned_chunks_locked(NodeIdentifier const &source_identifier) const noexcept
    {
        InlineNodeIdentifier const inline_identifier(source_identifier);
        std::size_t orphan_count = 0;
        for (auto const &[context_key, reassembly_context] : this->m_reassembly_map)
            if ((context_key.source_identifier == inline_identifier) && reassembly_context && !reassembly_context->has_chunk_zero())
                orphan_count += reassembly_context->received_chunks_count();
        return orphan_count;
    }

    void ReassemblyManager::evict_oldest_for_peer(NodeIdentifier const &source_identifier)
    {
        InlineNodeIdentifier const inline_identifier(source_identifier);
        auto oldest_unreliable_iterator = this->m_reassembly_map.end();
        std::chrono::steady_clock::time_point earliest_unreliable_time = std::chrono::steady_clock::time_point::max();
        auto oldest_reliable_iterator = this->m_reassembly_map.end();
        std::chrono::steady_clock::time_point earliest_reliable_time = std::chrono::steady_clock::time_point::max();

        for (auto map_iterator = this->m_reassembly_map.begin(); map_iterator != this->m_reassembly_map.end(); ++map_iterator)
        {
            if ((map_iterator->first.source_identifier == inline_identifier) && map_iterator->second && !map_iterator->second->has_chunk_zero())
            {
                if (map_iterator->second->reliability_mode() == ReliabilityMode::UNRELIABLE)
                {
                    if (map_iterator->second->creation_time() < earliest_unreliable_time)
                    {
                        earliest_unreliable_time = map_iterator->second->creation_time();
                        oldest_unreliable_iterator = map_iterator;
                    }
                }
                else if (map_iterator->second->creation_time() < earliest_reliable_time)
                {
                    earliest_reliable_time = map_iterator->second->creation_time();
                    oldest_reliable_iterator = map_iterator;
                }
            }
        }

        auto target_iterator = ((oldest_unreliable_iterator != this->m_reassembly_map.end()) ? oldest_unreliable_iterator : oldest_reliable_iterator);

        if (target_iterator != this->m_reassembly_map.end())
        {
            if (this->m_drop_sequence_cache != nullptr)
                this->m_drop_sequence_cache->insert(source_identifier, target_iterator->first.sequence_number);
            this->m_context_pool.release_context(target_iterator->second);
            this->m_reassembly_map.erase(target_iterator);
        }
    }

    std::optional<Message> ReassemblyManager::process_chunk(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, uint8_t const *payload_data, std::size_t payload_size, std::optional<std::string> const &subject, ReliabilityMode reliability_mode, int64_t timestamp_milliseconds, struct lws *stream_websocket_instance, bool &accepted, std::chrono::steady_clock::time_point current_time, bool const can_accept_completed)
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        accepted = false;

        // Chunk index out of range, zero total chunks, or excessive chunk count rejection
        if ((total_chunks == 0) || (chunk_index >= total_chunks) || (total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE))
            return std::nullopt;

        InlineNodeIdentifier const inline_identifier(source_identifier);
        ReassemblyKey const reassembly_key{inline_identifier, sequence_number};
        auto context_iterator = this->m_reassembly_map.find(reassembly_key);

        // Continuation chunk consistency: total chunks and reliability mode mismatch check
        if (context_iterator != this->m_reassembly_map.end())
        {
            if ((context_iterator->second->total_chunks() != total_chunks) || (context_iterator->second->reliability_mode() != reliability_mode))
            {
                this->m_context_pool.release_context(context_iterator->second);
                this->m_reassembly_map.erase(context_iterator);
                return std::nullopt;
            }
        }

        // Chunk zero subject validation and continuation chunk subject prohibition
        if (chunk_index == 0)
        {
            if (!subject.has_value() || subject.value().empty() || (subject.value().size() > MAXIMUM_SUBJECT_LENGTH))
            {
                if (context_iterator != this->m_reassembly_map.end())
                {
                    this->m_context_pool.release_context(context_iterator->second);
                    this->m_reassembly_map.erase(context_iterator);
                }
                return std::nullopt;
            }
        }
        else if (subject.has_value())
        {
            return std::nullopt;
        }

        // Orphaned continuation chunk cap check
        if (context_iterator == this->m_reassembly_map.end())
        {
            if (chunk_index > 0)
            {
                std::size_t const current_orphans = this->count_orphaned_chunks_locked(source_identifier);
                if (current_orphans >= this->m_maximum_orphaned_chunks_per_peer)
                    this->evict_oldest_for_peer(source_identifier);
            }

            ReassemblyContext *new_context = this->m_context_pool.acquire_context(&this->m_chunk_pool, sequence_number, total_chunks, reliability_mode, stream_websocket_instance, this->m_inline_chunk_threshold, this->m_maximum_message_size_bytes, current_time);
            if (new_context == nullptr)
                return std::nullopt;
            context_iterator = this->m_reassembly_map.emplace(reassembly_key, new_context).first;
        }

        bool const chunk_valid = context_iterator->second->add_chunk(chunk_index, payload_data, payload_size, subject, timestamp_milliseconds);
        if (!chunk_valid)
        {
            this->m_context_pool.release_context(context_iterator->second);
            this->m_reassembly_map.erase(context_iterator);
            return std::nullopt;
        }

        accepted = true;

        if (context_iterator->second->is_complete())
        {
            if (!can_accept_completed && (reliability_mode == ReliabilityMode::RELIABLE))
                return std::nullopt;

            auto completed_message = context_iterator->second->assemble(this->m_arena, source_identifier);
            if (!completed_message.has_value())
            {
                if (reliability_mode == ReliabilityMode::RELIABLE)
                    return std::nullopt;
                this->m_context_pool.release_context(context_iterator->second);
                this->m_reassembly_map.erase(context_iterator);
                accepted = false;
                return std::nullopt;
            }
            this->m_context_pool.release_context(context_iterator->second);
            this->m_reassembly_map.erase(context_iterator);
            return completed_message;
        }

        return std::nullopt;
    }

    void ReassemblyManager::evict_expired(std::vector<struct lws *> &expired_streams, std::chrono::steady_clock::time_point current_time)
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        auto map_iterator = this->m_reassembly_map.begin();

        while (map_iterator != this->m_reassembly_map.end())
        {
            auto *reassembly_context = map_iterator->second;
            if (reassembly_context != nullptr)
            {
                auto const elapsed_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>((current_time - reassembly_context->creation_time())).count();

                if (reassembly_context->reliability_mode() == ReliabilityMode::UNRELIABLE)
                {
                    if (elapsed_milliseconds >= this->m_unreliable_reassembly_timeout_milliseconds)
                    {
                        if (this->m_drop_sequence_cache != nullptr)
                        {
                            NodeIdentifier const source_node_identifier = map_iterator->first.source_identifier.to_node_identifier();
                            this->m_drop_sequence_cache->insert(source_node_identifier, map_iterator->first.sequence_number);
                        }
                        this->m_context_pool.release_context(reassembly_context);
                        map_iterator = this->m_reassembly_map.erase(map_iterator);
                        continue;
                    }
                }
                else // RELIABLE
                    if (elapsed_milliseconds >= this->m_reliable_reassembly_timeout_milliseconds)
                    {
                        if (this->m_drop_sequence_cache != nullptr)
                        {
                            NodeIdentifier const source_node_identifier = map_iterator->first.source_identifier.to_node_identifier();
                            this->m_drop_sequence_cache->insert(source_node_identifier, map_iterator->first.sequence_number);
                        }
                        if (reassembly_context->stream_websocket_instance() != nullptr)
                        {
                            struct lws *stream_instance = reassembly_context->stream_websocket_instance();
                            if (std::find(expired_streams.begin(), expired_streams.end(), stream_instance) == expired_streams.end())
                                expired_streams.push_back(stream_instance);
                        }
                        this->m_context_pool.release_context(reassembly_context);
                        map_iterator = this->m_reassembly_map.erase(map_iterator);
                        continue;
                    }
            }
            ++map_iterator;
        }

        this->m_strict_buffer.evict_expired(current_time, this->m_reliable_reassembly_timeout_milliseconds, this->m_unreliable_reassembly_timeout_milliseconds,
                                            [this](NodeIdentifier const &source_identifier, uint64_t const sequence_number)
                                            {
                                                if (this->m_drop_sequence_cache != nullptr)
                                                    this->m_drop_sequence_cache->insert(source_identifier, sequence_number);
                                            });
    }

    void ReassemblyManager::drain_completed_assemblies(MessageDeliveryConsumer const &consumer, std::size_t const maximum_assemblies)
    {
        if ((maximum_assemblies == 0) || !consumer)
            return;

        /**
         * @brief Notification record for a newly assembled deferred message.
         */
        struct CompletedRelayNotification
        {
            /**
             * @brief Reassembled message instance.
             */
            Message message{};

            /**
             * @brief Logical sequence number of the message.
             */
            uint64_t sequence_number{0};

            /**
             * @brief Transmission reliability mode of the message.
             */
            ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

            /**
             * @brief Associated ingress stream WebSocket instance pointer.
             */
            struct lws *stream_websocket_instance{nullptr};
        };

        std::vector<CompletedRelayNotification> relay_notifications;
        ReassemblyCompletionHook completion_hook_copy;
        {
            std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
            completion_hook_copy = this->m_completion_hook;
            std::size_t drained_count = 0;

            if (this->m_pending_drained_message.has_value())
            {
                Message message_to_deliver = this->m_pending_drained_message.value();
                if (consumer(std::move(message_to_deliver)))
                {
                    this->m_pending_drained_message.reset();
                    ++drained_count;
                }
                else
                {
                    return;
                }
            }

            for (auto map_iterator = this->m_reassembly_map.begin(); map_iterator != this->m_reassembly_map.end();)
            {
                if (drained_count >= maximum_assemblies)
                    break;

                ReassemblyContext *reassembly_context = map_iterator->second;
                if ((reassembly_context != nullptr) && reassembly_context->is_complete())
                {
                    NodeIdentifier const source_node_identifier = map_iterator->first.source_identifier.to_node_identifier();
                    uint64_t const sequence_number = map_iterator->first.sequence_number;
                    ReliabilityMode const reliability_mode = reassembly_context->reliability_mode();
                    struct lws *const stream_websocket_instance = reassembly_context->stream_websocket_instance();

                    auto assembled_message = reassembly_context->assemble(this->m_arena, source_node_identifier);
                    if (assembled_message.has_value())
                    {
                        this->m_context_pool.release_context(reassembly_context);
                        map_iterator = this->m_reassembly_map.erase(map_iterator);

                        if (completion_hook_copy)
                            relay_notifications.push_back(CompletedRelayNotification{assembled_message.value(), sequence_number, reliability_mode, stream_websocket_instance});

                        Message message_to_deliver = std::move(assembled_message.value());
                        Message message_backup = message_to_deliver;
                        if (consumer(std::move(message_to_deliver)))
                        {
                            ++drained_count;
                            continue;
                        }
                        else
                        {
                            this->m_pending_drained_message = std::move(message_backup);
                            break;
                        }
                    }
                    else if (reassembly_context->reliability_mode() == ReliabilityMode::UNRELIABLE)
                    {
                        this->m_context_pool.release_context(reassembly_context);
                        map_iterator = this->m_reassembly_map.erase(map_iterator);
                        continue;
                    }
                }
                ++map_iterator;
            }
        }

        if (completion_hook_copy)
            for (auto const &notification : relay_notifications)
                completion_hook_copy(notification.message, notification.sequence_number, notification.reliability_mode, notification.stream_websocket_instance);
    }

    bool ReassemblyManager::has_pending_assemblies() const noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        if (this->m_pending_drained_message.has_value())
            return true;
        for (auto const &[context_key, reassembly_context] : this->m_reassembly_map)
            if ((reassembly_context != nullptr) && reassembly_context->is_complete())
                return true;
        return false;
    }

    void ReassemblyManager::purge_stream(struct lws *stream_websocket_instance) noexcept
    {
        if (stream_websocket_instance == nullptr)
            return;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        auto map_iterator = this->m_reassembly_map.begin();
        while (map_iterator != this->m_reassembly_map.end())
        {
            if ((map_iterator->second != nullptr) && (map_iterator->second->stream_websocket_instance() == stream_websocket_instance))
            {
                this->m_context_pool.release_context(map_iterator->second);
                map_iterator = this->m_reassembly_map.erase(map_iterator);
            }
            else
            {
                ++map_iterator;
            }
        }

        this->m_strict_buffer.purge_by_ingress_websocket(
            [stream_websocket_instance](struct lws *const websocket_instance)
            {
                return (websocket_instance == stream_websocket_instance);
            });
    }

    std::size_t ReassemblyManager::active_context_count() const noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        return this->m_reassembly_map.size();
    }

    bool ReassemblyManager::has_context(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return false;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        return (this->m_reassembly_map.find(ReassemblyKey{inline_identifier, sequence_number}) != this->m_reassembly_map.end());
    }

    std::optional<std::string> ReassemblyManager::get_subject(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return std::nullopt;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        auto context_iterator = this->m_reassembly_map.find(ReassemblyKey{inline_identifier, sequence_number});
        if ((context_iterator != this->m_reassembly_map.end()) && (context_iterator->second != nullptr) && context_iterator->second->has_chunk_zero())
            return context_iterator->second->subject();
        return std::nullopt;
    }

    void ReassemblyManager::evict_sequence(NodeIdentifier const &source_identifier, uint64_t sequence_number) noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        ReassemblyKey const sequence_key{inline_identifier, sequence_number};
        auto context_iterator = this->m_reassembly_map.find(sequence_key);
        if (context_iterator != this->m_reassembly_map.end())
        {
            if (context_iterator->second != nullptr)
                this->m_context_pool.release_context(context_iterator->second);
            this->m_reassembly_map.erase(context_iterator);
        }
        this->m_strict_buffer.purge_sequence(sequence_key.source_identifier.to_node_identifier(), sequence_key.sequence_number);
    }

    void ReassemblyManager::clear() noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        for (auto &[context_key, reassembly_context] : this->m_reassembly_map)
            if (reassembly_context != nullptr)
                this->m_context_pool.release_context(reassembly_context);
        this->m_reassembly_map.clear();
        this->m_strict_buffer.clear();
        this->m_pending_drained_message.reset();
    }

    StrictBufferResult ReassemblyManager::buffer_strict_chunk(NodeIdentifier const &source_identifier, uint64_t const sequence_number, StrictPendingChunk chunk)
    {
        return this->m_strict_buffer.buffer_chunk(source_identifier, sequence_number, std::move(chunk));
    }

    void ReassemblyManager::purge_strict_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        this->m_strict_buffer.purge_sequence(source_identifier, sequence_number);
    }

    std::vector<StrictPendingChunk> ReassemblyManager::take_strict_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number)
    {
        return this->m_strict_buffer.take_sequence(source_identifier, sequence_number);
    }

    void ReassemblyManager::purge_strict_by_ingress_websocket(std::function<bool(struct lws *)> const &matcher) noexcept
    {
        if (!matcher)
            return;

        this->m_strict_buffer.purge_by_ingress_websocket(matcher);
    }

    bool ReassemblyManager::validate_chunk_consistency(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, std::size_t const payload_size, ReliabilityMode const reliability_mode) noexcept
    {
        if ((total_chunks == 0) || (chunk_index >= total_chunks) || (total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE) || (payload_size > this->m_maximum_message_size_bytes))
            return false;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        ReassemblyKey const reassembly_key{inline_identifier, sequence_number};
        auto context_iterator = this->m_reassembly_map.find(reassembly_key);
        if ((context_iterator != this->m_reassembly_map.end()) && (context_iterator->second != nullptr))
        {
            ReassemblyContext *const context = context_iterator->second;
            bool const metadata_mismatch = ((context->total_chunks() != total_chunks) || (context->reliability_mode() != reliability_mode));
            bool const size_overflow = (!context->has_received_chunk(chunk_index) && (context->total_payload_size() > (this->m_maximum_message_size_bytes - payload_size)));

            if (metadata_mismatch || size_overflow)
            {
                this->m_context_pool.release_context(context);
                this->m_reassembly_map.erase(context_iterator);
                this->m_strict_buffer.purge_sequence(source_identifier, sequence_number);
                return false;
            }
        }

        return true;
    }

    std::size_t ReassemblyManager::strict_pending_sequence_count() const noexcept
    {
        return this->m_strict_buffer.sequence_count();
    }

    void ReassemblyManager::set_completion_hook(ReassemblyCompletionHook completion_hook) noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        this->m_completion_hook = std::move(completion_hook);
    }
} // namespace sss::communication
