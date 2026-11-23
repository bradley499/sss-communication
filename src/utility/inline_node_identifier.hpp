#pragma once

#include <sss/communication/communication.hpp>

#include <array>
#include <cstddef>
#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Maximum binary size of a node identifier supported in inline storage.
     */
    constexpr std::size_t MAXIMUM_INLINE_NODE_IDENTIFIER_SIZE = NODE_IDENTIFIER_BYTE_LENGTH;

    /**
     * @brief Fixed-size inline node identifier to eliminate dynamic heap allocations.
     */
    class InlineNodeIdentifier
    {
    public:
        /**
         * @brief Default constructor initializing empty identifier.
         */
        explicit InlineNodeIdentifier() noexcept;

        /**
         * @brief Construct an inline node identifier from a fixed NodeIdentifier array.
         * @param node_identifier Binary node identifier.
         */
        explicit InlineNodeIdentifier(NodeIdentifier const &node_identifier) noexcept;

        /**
         * @brief Destructor.
         */
        ~InlineNodeIdentifier() = default;

        /**
         * @brief Copy constructor.
         */
        InlineNodeIdentifier(InlineNodeIdentifier const &) noexcept = default;

        /**
         * @brief Copy assignment operator.
         */
        InlineNodeIdentifier &operator=(InlineNodeIdentifier const &) noexcept = default;

        /**
         * @brief Move constructor.
         */
        InlineNodeIdentifier(InlineNodeIdentifier &&) noexcept = default;

        /**
         * @brief Move assignment operator.
         */
        InlineNodeIdentifier &operator=(InlineNodeIdentifier &&) noexcept = default;

        /**
         * @brief Equality comparison for inline identifiers.
         * @param other Target identifier for comparison.
         * @returns True if contents and size match.
         */
        bool operator==(InlineNodeIdentifier const &other) const noexcept;

        /**
         * @brief Less-than comparison for ordered map storage.
         * @param other Target identifier for comparison.
         * @returns True if this identifier is lexicographically less.
         */
        bool operator<(InlineNodeIdentifier const &other) const noexcept;

        /**
         * @brief Access pointer to identifier bytes.
         * @returns Pointer to internal byte storage.
         */
        [[nodiscard]] uint8_t const *data() const noexcept;

        /**
         * @brief Retrieve size in bytes of identifier.
         * @returns Number of valid bytes in storage.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Access internal storage array.
         * @returns Reference to internal array.
         */
        [[nodiscard]] std::array<uint8_t, MAXIMUM_INLINE_NODE_IDENTIFIER_SIZE> const &storage() const noexcept;

        /**
         * @brief Convert inline identifier into a standard NodeIdentifier.
         * @returns Converted NodeIdentifier.
         */
        [[nodiscard]] NodeIdentifier to_node_identifier() const noexcept;

    private:
        /**
         * @brief Storage buffer for binary identifier bytes.
         */
        std::array<uint8_t, MAXIMUM_INLINE_NODE_IDENTIFIER_SIZE> m_identifier_storage;
    };
} // namespace sss::communication
