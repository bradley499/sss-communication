#include "messaging/sequence_cache_key.hpp"
#include "utility/hash_utility.hpp"

#include <functional>

namespace sss::communication
{
    SequenceCacheKey::SequenceCacheKey() noexcept
        : m_source_identifier(),
          m_sequence_number(0),
          m_chunk_index(0)
    {
    }

    SequenceCacheKey::SequenceCacheKey(NodeIdentifier const &source, uint64_t const sequence, uint32_t const chunk) noexcept
        : m_source_identifier(source),
          m_sequence_number(sequence),
          m_chunk_index(chunk)
    {
    }

    bool SequenceCacheKey::operator==(SequenceCacheKey const &other) const noexcept
    {
        return ((this->m_sequence_number == other.m_sequence_number) && (this->m_chunk_index == other.m_chunk_index) && (this->m_source_identifier == other.m_source_identifier));
    }

    InlineNodeIdentifier const &SequenceCacheKey::source_identifier() const noexcept
    {
        return this->m_source_identifier;
    }

    uint64_t SequenceCacheKey::sequence_number() const noexcept
    {
        return this->m_sequence_number;
    }

    uint32_t SequenceCacheKey::chunk_index() const noexcept
    {
        return this->m_chunk_index;
    }

    std::size_t SequenceCacheKeyHash::operator()(SequenceCacheKey const &key) const noexcept
    {
        std::size_t hash_seed = 0;
        uint8_t const *identifier_bytes = key.source_identifier().data();
        std::size_t const identifier_length = key.source_identifier().size();
        for (std::size_t index = 0; index < identifier_length; ++index)
            hash_utility::hash_combine(hash_seed, static_cast<std::size_t>(identifier_bytes[index]));
        hash_utility::hash_combine(hash_seed, std::hash<uint64_t>{}(key.sequence_number()));
        hash_utility::hash_combine(hash_seed, std::hash<uint32_t>{}(key.chunk_index()));
        return hash_seed;
    }

} // namespace sss::communication
