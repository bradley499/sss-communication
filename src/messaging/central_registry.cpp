#include "messaging/central_registry.hpp"

#include <algorithm>
#include <cstdint>
#include <vector>

namespace
{
    /**
     * @brief Maximum allowable chunks per logical message sequence (65536).
     */
    constexpr uint32_t MAXIMUM_CHUNKS_PER_SEQUENCE = 65536;
} // namespace

namespace sss::communication
{
    CentralRegistry::CentralRegistry(std::size_t capacity)
        : m_capacity(((capacity > 0) ? capacity : DEFAULT_CENTRAL_REGISTRY_CAPACITY)),
          m_entries(),
          m_mutex()
    {
        this->m_entries.reserve(this->m_capacity);
    }

    CentralRegistry::~CentralRegistry()
    {
    }

    void CentralRegistry::register_sequence(uint64_t const sequence_number, std::vector<std::shared_ptr<MessageDescriptor>> const &chunks, std::function<bool(uint64_t)> const &has_external_references)
    {
        if (sequence_number == 0)
            return;

        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        if ((this->m_entries.find(sequence_number) == this->m_entries.end()) && (this->m_entries.size() >= this->m_capacity))
        {
            for (auto entry_iterator = this->m_entries.begin(); entry_iterator != this->m_entries.end();)
            {
                if (this->m_entries.size() < this->m_capacity)
                    break;

                bool is_referenced_externally = false;
                if (has_external_references && has_external_references(entry_iterator->first))
                {
                    is_referenced_externally = true;
                }
                else
                {
                    for (std::shared_ptr<MessageDescriptor> const &existing_chunk : entry_iterator->second.chunks)
                    {
                        if (existing_chunk && (existing_chunk.use_count() > 1))
                        {
                            is_referenced_externally = true;
                            break;
                        }
                    }
                }
                if (!is_referenced_externally)
                    entry_iterator = this->m_entries.erase(entry_iterator);
                else
                    ++entry_iterator;
            }

            while ((this->m_entries.size() >= this->m_capacity) && !this->m_entries.empty())
            {
                auto oldest_iterator = this->m_entries.begin();
                for (auto candidate_iterator = this->m_entries.begin(); candidate_iterator != this->m_entries.end(); ++candidate_iterator)
                    if (candidate_iterator->first < oldest_iterator->first)
                        oldest_iterator = candidate_iterator;
                this->m_entries.erase(oldest_iterator);
            }
        }

        CentralRegistryEntry &entry = this->m_entries[sequence_number];
        entry.sequence_number = sequence_number;
        entry.chunks.assign(chunks.begin(), chunks.end());
    }

    void CentralRegistry::register_sequence(uint64_t const sequence_number, std::shared_ptr<MessageDescriptor> const &chunk, std::function<bool(uint64_t)> const &has_external_references)
    {
        if (chunk)
            this->register_sequence(sequence_number, std::vector<std::shared_ptr<MessageDescriptor>>{chunk}, has_external_references);
        else
            this->register_sequence(sequence_number, std::vector<std::shared_ptr<MessageDescriptor>>{}, has_external_references);
    }

    bool CentralRegistry::is_full_message(uint64_t const sequence_number) const
    {
        if (sequence_number == 0)
            return false;

        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        auto const entry_iterator = this->m_entries.find(sequence_number);
        if ((entry_iterator == this->m_entries.end()) || entry_iterator->second.chunks.empty())
            return false;

        uint32_t expected_total_chunks = 0;
        bool found_any_chunk = false;
        for (std::shared_ptr<MessageDescriptor> const &chunk : entry_iterator->second.chunks)
        {
            if (chunk)
            {
                expected_total_chunks = chunk->total_chunks();
                found_any_chunk = true;
                break;
            }
        }

        if (!found_any_chunk || (expected_total_chunks == 0) || (expected_total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE))
            return false;

        std::vector<bool> chunk_present(expected_total_chunks, false);
        std::size_t present_count = 0;
        for (std::shared_ptr<MessageDescriptor> const &chunk : entry_iterator->second.chunks)
        {
            if (chunk && (chunk->chunk_index() < expected_total_chunks))
            {
                if (!chunk_present[chunk->chunk_index()])
                {
                    chunk_present[chunk->chunk_index()] = true;
                    ++present_count;
                }
            }
        }
        return (present_count == expected_total_chunks);
    }

    std::vector<std::shared_ptr<MessageDescriptor>> CentralRegistry::get_sequence_chunks(uint64_t const sequence_number) const
    {
        if (sequence_number == 0)
            return {};

        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        auto const entry_iterator = this->m_entries.find(sequence_number);
        if (entry_iterator == this->m_entries.end())
            return {};

        std::vector<std::shared_ptr<MessageDescriptor>> valid_chunks;
        for (std::shared_ptr<MessageDescriptor> const &chunk : entry_iterator->second.chunks)
            if (chunk)
                valid_chunks.push_back(chunk);

        return valid_chunks;
    }

    std::vector<uint64_t> CentralRegistry::active_sequence_numbers() const
    {
        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        std::vector<uint64_t> active_sequences;
        active_sequences.reserve(this->m_entries.size());
        for (auto const &[sequence_number, entry] : this->m_entries)
        {
            (void)entry;
            active_sequences.push_back(sequence_number);
        }

        return active_sequences;
    }

    void CentralRegistry::evict_sequence(uint64_t const sequence_number)
    {
        if (sequence_number == 0)
            return;

        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        this->m_entries.erase(sequence_number);
    }

    bool CentralRegistry::is_saturated() const noexcept
    {
        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        return (this->m_entries.size() >= this->m_capacity);
    }

    void CentralRegistry::evict_unreferenced_sequences(std::function<bool(uint64_t)> const &has_external_references)
    {
        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        for (auto entry_iterator = this->m_entries.begin(); entry_iterator != this->m_entries.end();)
        {
            CentralRegistryEntry const &entry = entry_iterator->second;

            if (has_external_references && has_external_references(entry.sequence_number))
            {
                ++entry_iterator;
                continue;
            }

            bool is_referenced_externally = false;
            for (std::shared_ptr<MessageDescriptor> const &chunk : entry.chunks)
            {
                if (chunk && (chunk.use_count() > 1))
                {
                    is_referenced_externally = true;
                    break;
                }
            }

            if (!is_referenced_externally)
                entry_iterator = this->m_entries.erase(entry_iterator);
            else
                ++entry_iterator;
        }
    }

    void CentralRegistry::clear() noexcept
    {
        std::lock_guard<concurrency::Mutex> registry_lock(this->m_mutex);
        this->m_entries.clear();
    }
} // namespace sss::communication
