#include "messaging/strict_sequence_buffer.hpp"
#include "utility/node_identifier_utility.hpp"

#include <algorithm>
#include <utility>

namespace sss::communication
{
    StrictSequenceBuffer::StrictSequenceBuffer(std::size_t const capacity_limit)
        : m_mutex(),
          m_sequences(),
          m_capacity_limit(capacity_limit),
          m_drop_sequence_cache(nullptr)
    {
    }

    void StrictSequenceBuffer::set_drop_sequence_cache(SequenceCacheTable *cache) noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        this->m_drop_sequence_cache = cache;
    }

    StrictBufferResult StrictSequenceBuffer::buffer_chunk(NodeIdentifier const &source_identifier, uint64_t const sequence_number, StrictPendingChunk chunk)
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier) || (chunk.total_chunks == 0) || (chunk.chunk_index >= chunk.total_chunks))
            return StrictBufferResult::INCONSISTENT_SEQUENCE;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        SequenceKey const key{inline_identifier, sequence_number};

        bool capacity_exceeded = false;
        auto map_iterator = this->m_sequences.find(key);
        if (map_iterator == this->m_sequences.end())
        {
            if (this->m_sequences.size() >= this->m_capacity_limit)
            {
                if (chunk.chunk_mode != ReliabilityMode::RELIABLE)
                    return StrictBufferResult::CAPACITY_EXCEEDED;
                capacity_exceeded = true;
            }
            map_iterator = this->m_sequences.emplace(key, std::vector<StrictPendingChunk>{}).first;
        }
        else
        {
            auto &existing_list = map_iterator->second;
            if (!existing_list.empty())
            {
                if (existing_list.front().total_chunks != chunk.total_chunks)
                {
                    this->m_sequences.erase(map_iterator);
                    return StrictBufferResult::INCONSISTENT_SEQUENCE;
                }
            }

            for (auto const &existing_chunk : existing_list)
                if (existing_chunk.chunk_index == chunk.chunk_index)
                    return StrictBufferResult::BUFFERED;

            if (existing_list.size() >= MAXIMUM_STRICT_CHUNKS_PER_SEQUENCE)
                return StrictBufferResult::CAPACITY_EXCEEDED;
        }

        auto &pending_list = map_iterator->second;
        bool const used_fallback_storage = !chunk.wire_slot.is_valid();
        pending_list.push_back(std::move(chunk));
        if (capacity_exceeded || used_fallback_storage)
            return StrictBufferResult::BUFFERED_WITH_BACKPRESSURE;
        return StrictBufferResult::BUFFERED;
    }

    void StrictSequenceBuffer::purge_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        SequenceKey const key{inline_identifier, sequence_number};
        this->m_sequences.erase(key);
    }

    std::vector<StrictPendingChunk> StrictSequenceBuffer::take_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number)
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return {};

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        SequenceKey const key{inline_identifier, sequence_number};

        auto map_iterator = this->m_sequences.find(key);
        if (map_iterator == this->m_sequences.end())
            return {};

        std::vector<StrictPendingChunk> result = std::move(map_iterator->second);
        this->m_sequences.erase(map_iterator);
        return result;
    }

    void StrictSequenceBuffer::purge_by_ingress_websocket(std::function<bool(struct lws *)> const &matcher) noexcept
    {
        if (!matcher)
            return;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        for (auto map_iterator = this->m_sequences.begin(); map_iterator != this->m_sequences.end();)
        {
            std::vector<StrictPendingChunk> &pending_list = map_iterator->second;
            pending_list.erase(std::remove_if(pending_list.begin(), pending_list.end(),
                                              [&matcher](StrictPendingChunk const &pending_chunk)
                                              {
                                                  return matcher(pending_chunk.ingress_websocket_instance);
                                              }),
                               pending_list.end());

            if (pending_list.empty())
                map_iterator = this->m_sequences.erase(map_iterator);
            else
                ++map_iterator;
        }
    }

    void StrictSequenceBuffer::purge_by_source_identifier(NodeIdentifier const &source_identifier) noexcept
    {
        if (is_node_identifier_empty(source_identifier))
            return;

        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        InlineNodeIdentifier const inline_identifier(source_identifier);
        for (auto map_iterator = this->m_sequences.begin(); map_iterator != this->m_sequences.end();)
            if (map_iterator->first.source_identifier == inline_identifier)
                map_iterator = this->m_sequences.erase(map_iterator);
            else
                ++map_iterator;
    }

    void StrictSequenceBuffer::evict_expired(std::chrono::steady_clock::time_point const current_time, uint32_t const reliable_timeout_milliseconds, uint32_t const unreliable_timeout_milliseconds, std::function<void(NodeIdentifier const &, uint64_t)> const &on_expired_sequence) noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        if (this->m_sequences.empty())
            return;

        for (auto sequence_iterator = this->m_sequences.begin(); sequence_iterator != this->m_sequences.end();)
        {
            bool has_expired_chunks = false;
            for (StrictPendingChunk const &chunk : sequence_iterator->second)
            {
                uint32_t const timeout_threshold = ((chunk.chunk_mode == ReliabilityMode::RELIABLE) ? reliable_timeout_milliseconds : unreliable_timeout_milliseconds);
                auto const elapsed_duration = std::chrono::duration_cast<std::chrono::milliseconds>((current_time - chunk.arrival_time));
                if (elapsed_duration.count() >= static_cast<int64_t>(timeout_threshold))
                {
                    has_expired_chunks = true;
                    break;
                }
            }

            if (has_expired_chunks)
            {
                NodeIdentifier const evicted_source_identifier = sequence_iterator->first.source_identifier.to_node_identifier();
                uint64_t const evicted_sequence_number = sequence_iterator->first.sequence_number;
                if (on_expired_sequence)
                    on_expired_sequence(evicted_source_identifier, evicted_sequence_number);
                else if (this->m_drop_sequence_cache != nullptr)
                    this->m_drop_sequence_cache->insert(evicted_source_identifier, evicted_sequence_number);
                sequence_iterator = this->m_sequences.erase(sequence_iterator);
            }
            else
            {
                ++sequence_iterator;
            }
        }
    }

    std::size_t StrictSequenceBuffer::sequence_count() const noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        return this->m_sequences.size();
    }

    void StrictSequenceBuffer::clear() noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_mutex);
        this->m_sequences.clear();
    }
} // namespace sss::communication
