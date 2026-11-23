#pragma once

#include "utility/inline_node_identifier.hpp"

#include <cstddef>
#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Key tuple identifying a sequence number and optional chunk index for a source node.
     */
    class SequenceCacheKey
    {
    public:
        /**
         * @brief Default constructor.
         */
        explicit SequenceCacheKey() noexcept;

        /**
         * @brief Construct sequence cache key from source identifier, sequence number, and optional chunk index.
         * @param source Binary identifier of source node.
         * @param sequence Logical sequence number.
         * @param chunk Index of chunk within message sequence.
         */
        explicit SequenceCacheKey(NodeIdentifier const &source, uint64_t sequence, uint32_t chunk = 0) noexcept;

        /**
         * @brief Destructor.
         */
        ~SequenceCacheKey() = default;

        /**
         * @brief Copy constructor.
         */
        SequenceCacheKey(SequenceCacheKey const &) noexcept = default;

        /**
         * @brief Copy assignment operator.
         */
        SequenceCacheKey &operator=(SequenceCacheKey const &) noexcept = default;

        /**
         * @brief Move constructor.
         */
        SequenceCacheKey(SequenceCacheKey &&) noexcept = default;

        /**
         * @brief Move assignment operator.
         */
        SequenceCacheKey &operator=(SequenceCacheKey &&) noexcept = default;

        /**
         * @brief Equality comparison operator.
         * @param other Target key for comparison.
         * @returns True if identical.
         */
        bool operator==(SequenceCacheKey const &other) const noexcept;

        /**
         * @brief Access the source identifier.
         * @returns Constant reference to inline source identifier.
         */
        [[nodiscard]] InlineNodeIdentifier const &source_identifier() const noexcept;

        /**
         * @brief Retrieve the sequence number.
         * @returns Message sequence number.
         */
        [[nodiscard]] uint64_t sequence_number() const noexcept;

        /**
         * @brief Retrieve the chunk index.
         * @returns Message chunk index.
         */
        [[nodiscard]] uint32_t chunk_index() const noexcept;

    private:
        /**
         * @brief Binary identifier of the source node.
         */
        InlineNodeIdentifier m_source_identifier;

        /**
         * @brief Logical sequence number of the message.
         */
        uint64_t m_sequence_number;

        /**
         * @brief Index of the chunk within the message sequence.
         */
        uint32_t m_chunk_index;
    };

    /**
     * @brief Hash functor for the sequence cache key.
     */
    class SequenceCacheKeyHash
    {
    public:
        /**
         * @brief Compute the hash value of the sequence cache key.
         * @param key Tuple containing node identifier bytes, sequence number, and chunk index.
         * @returns Computed hash code.
         */
        [[nodiscard]] std::size_t operator()(SequenceCacheKey const &key) const noexcept;
    };

} // namespace sss::communication
