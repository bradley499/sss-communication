#pragma once

#include <sss/communication/communication.hpp>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace sss::communication::core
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
         * @brief Internal key tuple identifying a source node identifier, sequence number, and chunk index.
         */
        struct CacheKey
        {
            /**
             * @brief Binary identifier of the source node.
             */
            NodeIdentifier source_identifier{};

            /**
             * @brief Logical sequence number of the message.
             */
            uint64_t sequence_number{0};

            /**
             * @brief Index of the chunk within the message sequence.
             */
            uint32_t chunk_index{0};
        };

        /**
         * @brief Internal node within the doubly-linked cache list.
         */
        struct CacheNode
        {
            /**
             * @brief Cached sequence identifier key.
             */
            CacheKey key{};

            /**
             * @brief Index of previous node in chronological order.
             */
            std::size_t previous_index{INVALID_CACHE_INDEX};

            /**
             * @brief Index of next node in chronological order or free list.
             */
            std::size_t next_index{INVALID_CACHE_INDEX};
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
         * @brief Preallocated open-addressing bucket array indexing active nodes.
         */
        std::vector<std::size_t> m_hash_buckets;

        /**
         * @brief Current count of active cached sequence entries.
         */
        std::size_t m_active_size;

        /**
         * @brief Compare two cache keys for equality.
         * @param left First cache key.
         * @param right Second cache key.
         * @returns True if all key fields match.
         */
        [[nodiscard]] static bool are_keys_equal(CacheKey const &left, CacheKey const &right) noexcept;

        /**
         * @brief Compute a combined hash code for a cache key.
         * @param key Cache key to hash.
         * @returns Hash code for bucket indexing.
         */
        [[nodiscard]] static std::size_t compute_key_hash(CacheKey const &key) noexcept;

        /**
         * @brief Compute power-of-two hash bucket count for target cache capacity.
         * @param capacity Maximum number of entries cached by the table.
         * @returns Bucket count greater than or equal to twice capacity.
         */
        [[nodiscard]] static std::size_t compute_bucket_count(std::size_t capacity) noexcept;

        /**
         * @brief Find the hash bucket index containing a target key.
         * @param target_key Sequence key to locate.
         * @returns Matching bucket index, or INVALID_CACHE_INDEX if absent.
         */
        [[nodiscard]] std::size_t find_bucket_locked(CacheKey const &target_key) const noexcept;

        /**
         * @brief Insert a node index for a new key into the hash buckets.
         * @param new_key Sequence key to index.
         * @param node_index Index of node storing new_key.
         */
        void insert_bucket_locked(CacheKey const &new_key, std::size_t node_index) noexcept;

        /**
         * @brief Remove the entry at found_bucket using backward-shift deletion.
         * @param found_bucket Bucket index of entry to remove.
         */
        void erase_bucket_locked(std::size_t found_bucket) noexcept;

        /**
         * @brief Unlink an active node from the chronological doubly-linked list.
         * @param node_index Index of the node to unlink.
         */
        void unlink_node(std::size_t node_index) noexcept;

        /**
         * @brief Append a node to the tail of the chronological doubly-linked list.
         * @param node_index Index of the node to append.
         */
        void append_to_tail(std::size_t node_index) noexcept;

    public:
        /**
         * @brief Construct a sequence cache table with specified maximum capacity.
         * @param capacity Maximum number of entries before oldest entries are overwritten.
         */
        explicit SequenceCacheTable(std::size_t capacity);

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
        bool contains_or_insert(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index = 0);

        /**
         * @brief Insert key into cache, overwriting oldest entry if capacity ceiling is reached.
         * @param source_identifier Binary identifier of source node.
         * @param sequence_number Logical sequence number.
         * @param chunk_index Index of chunk within message sequence.
         */
        void insert(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index = 0);

        /**
         * @brief Check whether key exists in cache.
         * @param source_identifier Binary identifier of source node.
         * @param sequence_number Logical sequence number.
         * @param chunk_index Index of chunk within message sequence.
         * @returns True if present in cache, false otherwise.
         */
        [[nodiscard]] bool contains(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index = 0) const noexcept;

        /**
         * @brief Remove key from cache index if present.
         * @param source_identifier Binary identifier of source node.
         * @param sequence_number Logical sequence number.
         * @param chunk_index Index of chunk within message sequence.
         */
        void remove(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index = 0);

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
} // namespace sss::communication::core
