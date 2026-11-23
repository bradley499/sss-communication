#include "messaging/sequence_cache_table.hpp"

namespace sss::communication
{
    SequenceCacheTable::SequenceCacheTable(std::size_t const capacity)
        : m_capacity(((capacity > 0) ? capacity : 1)),
          m_nodes(((capacity > 0) ? capacity : 1)),
          m_head_index(INVALID_CACHE_INDEX),
          m_tail_index(INVALID_CACHE_INDEX),
          m_free_head_index(0),
          m_lookup_map(),
          m_mutex()
    {
        this->m_lookup_map.reserve(this->m_capacity);
        for (std::size_t node_index = 0; node_index < this->m_capacity; ++node_index)
        {
            this->m_nodes[node_index].previous_index = INVALID_CACHE_INDEX;
            this->m_nodes[node_index].next_index = (((node_index + 1) < this->m_capacity) ? (node_index + 1) : INVALID_CACHE_INDEX);
        }
    }

    void SequenceCacheTable::unlink_node(std::size_t const node_index) noexcept
    {
        std::size_t const previous_index = this->m_nodes[node_index].previous_index;
        std::size_t const next_index = this->m_nodes[node_index].next_index;

        if (previous_index != INVALID_CACHE_INDEX)
            this->m_nodes[previous_index].next_index = next_index;
        else
            this->m_head_index = next_index;

        if (next_index != INVALID_CACHE_INDEX)
            this->m_nodes[next_index].previous_index = previous_index;
        else
            this->m_tail_index = previous_index;

        this->m_nodes[node_index].previous_index = INVALID_CACHE_INDEX;
        this->m_nodes[node_index].next_index = INVALID_CACHE_INDEX;
    }

    void SequenceCacheTable::append_to_tail(std::size_t const node_index) noexcept
    {
        this->m_nodes[node_index].previous_index = this->m_tail_index;
        this->m_nodes[node_index].next_index = INVALID_CACHE_INDEX;

        if (this->m_tail_index != INVALID_CACHE_INDEX)
            this->m_nodes[this->m_tail_index].next_index = node_index;
        else
            this->m_head_index = node_index;

        this->m_tail_index = node_index;
    }

    bool SequenceCacheTable::contains_or_insert(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index)
    {
        std::lock_guard<concurrency::Mutex> cache_lock(this->m_mutex);
        SequenceCacheKey const new_key(source_identifier, sequence_number, chunk_index);
        auto const lookup_iterator = this->m_lookup_map.find(new_key);
        if (lookup_iterator != this->m_lookup_map.end())
            return true;

        std::size_t target_node_index = INVALID_CACHE_INDEX;
        if (this->m_free_head_index != INVALID_CACHE_INDEX)
        {
            target_node_index = this->m_free_head_index;
            this->m_free_head_index = this->m_nodes[target_node_index].next_index;
        }
        else
        {
            target_node_index = this->m_head_index;
            if (target_node_index != INVALID_CACHE_INDEX)
            {
                this->m_lookup_map.erase(this->m_nodes[target_node_index].key);
                this->unlink_node(target_node_index);
            }
        }

        this->m_nodes[target_node_index].key = new_key;
        this->append_to_tail(target_node_index);
        this->m_lookup_map[new_key] = target_node_index;
        return false;
    }

    void SequenceCacheTable::insert(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index)
    {
        this->contains_or_insert(source_identifier, sequence_number, chunk_index);
    }

    bool SequenceCacheTable::contains(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index) const noexcept
    {
        std::lock_guard<concurrency::Mutex> cache_lock(this->m_mutex);
        SequenceCacheKey const target_key(source_identifier, sequence_number, chunk_index);
        return (this->m_lookup_map.find(target_key) != this->m_lookup_map.end());
    }

    void SequenceCacheTable::remove(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index)
    {
        std::lock_guard<concurrency::Mutex> cache_lock(this->m_mutex);
        SequenceCacheKey const target_key(source_identifier, sequence_number, chunk_index);
        auto const lookup_iterator = this->m_lookup_map.find(target_key);
        if (lookup_iterator != this->m_lookup_map.end())
        {
            std::size_t const node_index = lookup_iterator->second;
            this->m_lookup_map.erase(lookup_iterator);
            this->unlink_node(node_index);
            this->m_nodes[node_index].key = SequenceCacheKey{};
            this->m_nodes[node_index].next_index = this->m_free_head_index;
            this->m_free_head_index = node_index;
        }
    }

    std::size_t SequenceCacheTable::size() const noexcept
    {
        std::lock_guard<concurrency::Mutex> cache_lock(this->m_mutex);
        return this->m_lookup_map.size();
    }

    void SequenceCacheTable::clear() noexcept
    {
        std::lock_guard<concurrency::Mutex> cache_lock(this->m_mutex);
        this->m_lookup_map.clear();
        this->m_head_index = INVALID_CACHE_INDEX;
        this->m_tail_index = INVALID_CACHE_INDEX;
        this->m_free_head_index = 0;
        for (std::size_t node_index = 0; node_index < this->m_capacity; ++node_index)
        {
            this->m_nodes[node_index].key = SequenceCacheKey{};
            this->m_nodes[node_index].previous_index = INVALID_CACHE_INDEX;
            this->m_nodes[node_index].next_index = (((node_index + 1) < this->m_capacity) ? (node_index + 1) : INVALID_CACHE_INDEX);
        }
    }
} // namespace sss::communication
