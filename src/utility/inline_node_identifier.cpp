#include "utility/inline_node_identifier.hpp"

#include <algorithm>
#include <cstring>

namespace sss::communication
{
    InlineNodeIdentifier::InlineNodeIdentifier() noexcept
        : m_identifier_storage()
    {
    }

    InlineNodeIdentifier::InlineNodeIdentifier(NodeIdentifier const &node_identifier) noexcept
        : m_identifier_storage(node_identifier)
    {
    }

    bool InlineNodeIdentifier::operator==(InlineNodeIdentifier const &other) const noexcept
    {
        return (this->m_identifier_storage == other.m_identifier_storage);
    }

    bool InlineNodeIdentifier::operator<(InlineNodeIdentifier const &other) const noexcept
    {
        return (this->m_identifier_storage < other.m_identifier_storage);
    }

    uint8_t const *InlineNodeIdentifier::data() const noexcept
    {
        return this->m_identifier_storage.data();
    }

    std::size_t InlineNodeIdentifier::size() const noexcept
    {
        return MAXIMUM_INLINE_NODE_IDENTIFIER_SIZE;
    }

    std::array<uint8_t, MAXIMUM_INLINE_NODE_IDENTIFIER_SIZE> const &InlineNodeIdentifier::storage() const noexcept
    {
        return this->m_identifier_storage;
    }

    NodeIdentifier InlineNodeIdentifier::to_node_identifier() const noexcept
    {
        return this->m_identifier_storage;
    }

} // namespace sss::communication
