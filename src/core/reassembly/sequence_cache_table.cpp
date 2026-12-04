#include "reassembly/sequence_cache_table.hpp"

#include "public/core_types.hpp"
#include "public/hash_utility.hpp"

#include <algorithm>
#include <functional>
#include <limits>

namespace sss::communication::core
{
    bool SequenceCacheTable::are_keys_equal(CacheKey const &left, CacheKey const &right) noexcept
    {
        return ((left.sequence_number == right.sequence_number) && (left.chunk_index == right.chunk_index) && (left.source_identifier == right.source_identifier));
    }

    std::size_t SequenceCacheTable::compute_key_hash(CacheKey const &key) noexcept
    {
        std::size_t hash_seed = 0;
        uint8_t const *const identifier_bytes = key.source_identifier.data();
        std::size_t const identifier_length = key.source_identifier.size();
        for (std::size_t index = 0; index < identifier_length; ++index)
            hash_utility::hash_combine(hash_seed, static_cast<std::size_t>(identifier_bytes[index]));
        hash_utility::hash_combine(hash_seed, std::hash<uint64_t>{}(key.sequence_number));
        hash_utility::hash_combine(hash_seed, std::hash<uint32_t>{}(key.chunk_index));
        return hash_seed;
    }

    std::size_t SequenceCacheTable::compute_bucket_count(std::size_t const capacity) noexcept
    {
        std::size_t constexpr minimum_buckets = 8;
        std::size_t target_buckets = ((capacity <= (std::numeric_limits<std::size_t>::max() / 2)) ? (capacity * 2) : std::numeric_limits<std::size_t>::max());
        if (target_buckets < minimum_buckets)
            target_buckets = minimum_buckets;

        std::size_t bucket_count = minimum_buckets;
        while ((bucket_count < target_buckets) && (bucket_count <= (std::numeric_limits<std::size_t>::max() / 2)))
            bucket_count <<= 1;
        return bucket_count;
    }

    SequenceCacheTable::SequenceCacheTable(std::size_t const capacity)
        : m_capacity(((capacity > 0) ? capacity : 1)),
          m_nodes(((capacity > 0) ? capacity : 1)),
          m_head_index(INVALID_CACHE_INDEX),
          m_tail_index(INVALID_CACHE_INDEX),
          m_free_head_index(0),
          m_hash_buckets(compute_bucket_count(((capacity > 0) ? capacity : 1)), INVALID_CACHE_INDEX),
          m_active_size(0)
    {
        for (std::size_t node_index = 0; node_index < this->m_capacity; ++node_index)
        {
            this->m_nodes[node_index].previous_index = INVALID_CACHE_INDEX;
            this->m_nodes[node_index].next_index = (((node_index + 1) < this->m_capacity) ? (node_index + 1) : INVALID_CACHE_INDEX);
        }
    }

    std::size_t SequenceCacheTable::find_bucket_locked(CacheKey const &target_key) const noexcept
    {
        if (this->m_hash_buckets.empty())
            return INVALID_CACHE_INDEX;

        std::size_t const bucket_mask = (this->m_hash_buckets.size() - 1);
        std::size_t const key_hash = compute_key_hash(target_key);
        std::size_t bucket_index = (key_hash & bucket_mask);
        for (std::size_t probe_count = 0; probe_count < this->m_hash_buckets.size(); ++probe_count)
        {
            std::size_t const node_index = this->m_hash_buckets[bucket_index];
            if (node_index == INVALID_CACHE_INDEX)
                return INVALID_CACHE_INDEX;
            if (are_keys_equal(this->m_nodes[node_index].key, target_key))
                return bucket_index;
            bucket_index = ((bucket_index + 1) & bucket_mask);
        }
        return INVALID_CACHE_INDEX;
    }

    void SequenceCacheTable::insert_bucket_locked(CacheKey const &new_key, std::size_t const node_index) noexcept
    {
        std::size_t const bucket_mask = (this->m_hash_buckets.size() - 1);
        std::size_t const key_hash = compute_key_hash(new_key);
        std::size_t bucket_index = (key_hash & bucket_mask);
        for (std::size_t probe_count = 0; probe_count < this->m_hash_buckets.size(); ++probe_count)
        {
            if (this->m_hash_buckets[bucket_index] == INVALID_CACHE_INDEX)
            {
                this->m_hash_buckets[bucket_index] = node_index;
                return;
            }
            bucket_index = ((bucket_index + 1) & bucket_mask);
        }
    }

    void SequenceCacheTable::erase_bucket_locked(std::size_t const found_bucket) noexcept
    {
        std::size_t const bucket_mask = (this->m_hash_buckets.size() - 1);
        std::size_t hole_bucket = found_bucket;
        std::size_t scan_bucket = ((hole_bucket + 1) & bucket_mask);
        while (this->m_hash_buckets[scan_bucket] != INVALID_CACHE_INDEX)
        {
            std::size_t const candidate_node_index = this->m_hash_buckets[scan_bucket];
            std::size_t const candidate_hash = compute_key_hash(this->m_nodes[candidate_node_index].key);
            std::size_t const ideal_bucket = (candidate_hash & bucket_mask);
            std::size_t const distance_to_scan = ((scan_bucket - ideal_bucket) & bucket_mask);
            std::size_t const distance_to_hole = ((hole_bucket - ideal_bucket) & bucket_mask);
            if (distance_to_hole < distance_to_scan)
            {
                this->m_hash_buckets[hole_bucket] = candidate_node_index;
                hole_bucket = scan_bucket;
            }
            scan_bucket = ((scan_bucket + 1) & bucket_mask);
        }
        this->m_hash_buckets[hole_bucket] = INVALID_CACHE_INDEX;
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
        CacheKey const new_key{source_identifier, sequence_number, chunk_index};
        if (this->find_bucket_locked(new_key) != INVALID_CACHE_INDEX)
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
                std::size_t const evicted_bucket = this->find_bucket_locked(this->m_nodes[target_node_index].key);
                if (evicted_bucket != INVALID_CACHE_INDEX)
                {
                    this->erase_bucket_locked(evicted_bucket);
                    --this->m_active_size;
                }
                this->unlink_node(target_node_index);
            }
        }

        this->m_nodes[target_node_index].key = new_key;
        this->append_to_tail(target_node_index);
        this->insert_bucket_locked(new_key, target_node_index);
        ++this->m_active_size;
        return false;
    }

    void SequenceCacheTable::insert(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index)
    {
        this->contains_or_insert(source_identifier, sequence_number, chunk_index);
    }

    bool SequenceCacheTable::contains(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index) const noexcept
    {
        CacheKey const target_key{source_identifier, sequence_number, chunk_index};
        return (this->find_bucket_locked(target_key) != INVALID_CACHE_INDEX);
    }

    void SequenceCacheTable::remove(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index)
    {
        CacheKey const target_key{source_identifier, sequence_number, chunk_index};
        std::size_t const found_bucket = this->find_bucket_locked(target_key);
        if (found_bucket != INVALID_CACHE_INDEX)
        {
            std::size_t const node_index = this->m_hash_buckets[found_bucket];
            this->erase_bucket_locked(found_bucket);
            --this->m_active_size;
            this->unlink_node(node_index);
            this->m_nodes[node_index].key = CacheKey{};
            this->m_nodes[node_index].next_index = this->m_free_head_index;
            this->m_free_head_index = node_index;
        }
    }

    std::size_t SequenceCacheTable::size() const noexcept
    {
        return this->m_active_size;
    }

    void SequenceCacheTable::clear() noexcept
    {
        std::fill(this->m_hash_buckets.begin(), this->m_hash_buckets.end(), INVALID_CACHE_INDEX);
        this->m_active_size = 0;
        this->m_head_index = INVALID_CACHE_INDEX;
        this->m_tail_index = INVALID_CACHE_INDEX;
        this->m_free_head_index = 0;
        for (std::size_t node_index = 0; node_index < this->m_capacity; ++node_index)
        {
            this->m_nodes[node_index].key = CacheKey{};
            this->m_nodes[node_index].previous_index = INVALID_CACHE_INDEX;
            this->m_nodes[node_index].next_index = (((node_index + 1) < this->m_capacity) ? (node_index + 1) : INVALID_CACHE_INDEX);
        }
    }
} // namespace sss::communication::core
