#pragma once

#include "messaging/sequence_cache_key.hpp"
#include "utility/concurrency.hpp"
#include <sss/communication/communication.hpp>

#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Bounded least recently used sequence cache table for frame deduplication and drop suppression.
     *
     * Preallocates all storage during construction to guarantee zero heap allocations
     * during runtime insertion and lookup.
     */
    class SequenceCacheTable
    {
    private:
        /**
         * @brief Sentinel constant representing an invalid or non-existent node index.
         */
        static constexpr std::size_t INVALID_CACHE_INDEX = static_cast<std::size_t>(-1);

        /**
         * @brief Internal node within the doubly-linked cache list.
         */
        struct CacheNode
        {
            /**
             * @brief Cached sequence identifier key.
             */
            SequenceCacheKey key;

            /**
             * @brief Index of previous node in chronological order.
             */
            std::size_t previous_index;

            /**
             * @brief Index of next node in chronological order or free list.
             */
            std::size_t next_index;
        };

        /**
         * @brief Maximum capacity of entries retained in the cache.
         */
        std::size_t m_capacity;

        /**
         * @brief Preallocated contiguous node storage for the doubly-linked list.
         */
        std::vector<CacheNode> m_nodes;

        /**
         * @brief Index of the oldest node (head of chronological list).
         */
        std::size_t m_head_index;

        /**
         * @brief Index of the newest node (tail of chronological list).
         */
        std::size_t m_tail_index;

        /**
         * @brief Index of the first available free node in the free list.
         */
        std::size_t m_free_head_index;

        /**
         * @brief Hash map indexing active keys to their node positions.
         */
        std::unordered_map<SequenceCacheKey, std::size_t, SequenceCacheKeyHash> m_lookup_map;

        /**
         * @brief Mutex protecting concurrent cache access.
         */
        mutable concurrency::Mutex m_mutex;

        /**
         * @brief Unlink an active node from the chronological doubly-linked list.
         * @param node_index Index of the node to unlink.
         */
        void unlink_node(std::size_t const node_index) noexcept;

        /**
         * @brief Append a node to the tail of the chronological doubly-linked list.
         * @param node_index Index of the node to append.
         */
        void append_to_tail(std::size_t const node_index) noexcept;

    public:
        /**
         * @brief Construct a sequence cache table with specified maximum capacity.
         * @param capacity Maximum number of entries before oldest entries are overwritten.
         */
        explicit SequenceCacheTable(std::size_t const capacity);

        /**
         * @brief Destructor.
         */
        ~SequenceCacheTable() = default;

        SequenceCacheTable(SequenceCacheTable const &) = delete;
        SequenceCacheTable &operator=(SequenceCacheTable const &) = delete;
        SequenceCacheTable(SequenceCacheTable &&) = delete;
        SequenceCacheTable &operator=(SequenceCacheTable &&) = delete;

        /**
         * @brief Check whether key exists; if not present, insert it into the cache.
         * @param source_identifier Binary identifier of source node.
         * @param sequence_number Logical sequence number.
         * @param chunk_index Index of chunk within message sequence.
         * @returns True if entry already existed in cache, false if newly inserted.
         */
        bool contains_or_insert(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index = 0);

        /**
         * @brief Insert key into cache, overwriting oldest entry if capacity ceiling is reached.
         * @param source_identifier Binary identifier of source node.
         * @param sequence_number Logical sequence number.
         * @param chunk_index Index of chunk within message sequence.
         */
        void insert(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index = 0);

        /**
         * @brief Check whether key exists in cache.
         * @param source_identifier Binary identifier of source node.
         * @param sequence_number Logical sequence number.
         * @param chunk_index Index of chunk within message sequence.
         * @returns True if present in cache, false otherwise.
         */
        [[nodiscard]] bool contains(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index = 0) const noexcept;

        /**
         * @brief Remove key from cache index if present.
         * @param source_identifier Binary identifier of source node.
         * @param sequence_number Logical sequence number.
         * @param chunk_index Index of chunk within message sequence.
         */
        void remove(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index = 0);

        /**
         * @brief Check current count of tracked keys.
         * @returns Number of active entries.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Clear all tracked entries and reset circular buffer cursors.
         */
        void clear() noexcept;
    };
} // namespace sss::communication
