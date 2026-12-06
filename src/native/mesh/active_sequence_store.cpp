#include "mesh/active_sequence_store.hpp"

#include "shared_memory/shared_memory_manager.hpp"

#include <algorithm>
#include <utility>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Maximum allowable chunks per logical message sequence (65536).
         */
        constexpr uint32_t MAXIMUM_CHUNKS_PER_SEQUENCE = 65536;
    } // namespace

    ActiveSequenceStore::ActiveSequenceStore(TransportServices &context, std::size_t const maximum_capacity)
        : m_context(context),
          m_capacity(((maximum_capacity > 0) ? maximum_capacity : DEFAULT_ACTIVE_SEQUENCE_CAPACITY)),
          m_entries()
    {
        this->m_entries.reserve(this->m_capacity);
    }

    void ActiveSequenceStore::register_sequence(ActiveSequenceEntry entry)
    {
        if (entry.sequence_number == 0)
            return;

        if ((this->m_entries.find(entry.sequence_number) == this->m_entries.end()) && (this->m_entries.size() >= this->m_capacity))
        {
            this->evict_unreferenced();

            while ((this->m_entries.size() >= this->m_capacity) && !this->m_entries.empty())
            {
                auto oldest_iterator = this->m_entries.begin();
                for (auto candidate_iterator = this->m_entries.begin(); candidate_iterator != this->m_entries.end(); ++candidate_iterator)
                    if (candidate_iterator->first < oldest_iterator->first)
                        oldest_iterator = candidate_iterator;
                this->m_entries.erase(oldest_iterator);
            }
        }

        uint64_t const sequence_number = entry.sequence_number;
        this->m_entries.insert_or_assign(sequence_number, std::move(entry));
    }

    void ActiveSequenceStore::register_sequence(uint64_t const sequence_number, std::vector<std::shared_ptr<MessageDescriptor>> const &chunks)
    {
        if (sequence_number == 0)
            return;

        ActiveSequenceEntry entry;
        entry.sequence_number = sequence_number;
        entry.chunks = chunks;
        for (std::shared_ptr<MessageDescriptor> const &chunk : chunks)
        {
            if (chunk != nullptr)
            {
                entry.source_identifier = chunk->source_node_identifier();
                entry.reliability_mode = chunk->reliability_mode();
                entry.creation_time = chunk->creation_time();
                if (!chunk->subject().empty())
                    entry.subject = chunk->subject();
                break;
            }
        }
        this->register_sequence(std::move(entry));
    }

    bool ActiveSequenceStore::is_complete(uint64_t const sequence_number) const
    {
        if (sequence_number == 0)
            return false;

        auto const entry_iterator = this->m_entries.find(sequence_number);
        if (entry_iterator == this->m_entries.end())
            return false;

        ActiveSequenceEntry const &entry = entry_iterator->second;
        if (entry.chunks.empty())
            return entry.has_shared_memory_payload;

        uint32_t expected_total_chunks = 0;
        bool found_any_chunk = false;
        for (std::shared_ptr<MessageDescriptor> const &chunk : entry.chunks)
        {
            if (chunk != nullptr)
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
        for (std::shared_ptr<MessageDescriptor> const &chunk : entry.chunks)
        {
            if ((chunk != nullptr) && (chunk->chunk_index() < expected_total_chunks) && !chunk_present[chunk->chunk_index()])
            {
                chunk_present[chunk->chunk_index()] = true;
                ++present_count;
            }
        }

        return (present_count == expected_total_chunks);
    }

    void ActiveSequenceStore::evict(uint64_t const sequence_number)
    {
        if (sequence_number != 0)
            this->m_entries.erase(sequence_number);
    }

    void ActiveSequenceStore::evict_unreferenced()
    {
        SharedMemoryManager *const shared_memory_manager = this->m_context.shared_memory_manager();
        NodeIdentifier const &local_identifier = this->m_context.node_identifier_bytes();

        for (auto entry_iterator = this->m_entries.begin(); entry_iterator != this->m_entries.end();)
        {
            ActiveSequenceEntry const &entry = entry_iterator->second;
            bool is_referenced_externally = ((shared_memory_manager != nullptr) && shared_memory_manager->has_active_lease(local_identifier, entry.sequence_number));

            if (!is_referenced_externally)
            {
                for (std::shared_ptr<MessageDescriptor> const &chunk : entry.chunks)
                {
                    if ((chunk != nullptr) && (chunk.use_count() > 1))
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
    }

    void ActiveSequenceStore::clear() noexcept
    {
        this->m_entries.clear();
    }

    std::vector<ActiveSequenceEntry> ActiveSequenceStore::snapshot() const
    {
        std::vector<ActiveSequenceEntry> entries;
        entries.reserve(this->m_entries.size());
        for (auto const &[sequence_number, entry] : this->m_entries)
        {
            (void)sequence_number;
            entries.push_back(entry);
        }

        std::sort(entries.begin(), entries.end(),
                  [](ActiveSequenceEntry const &left, ActiveSequenceEntry const &right) noexcept
                  {
                      return (left.sequence_number < right.sequence_number);
                  });
        return entries;
    }

    std::size_t ActiveSequenceStore::size() const noexcept
    {
        return this->m_entries.size();
    }

    std::size_t ActiveSequenceStore::capacity() const noexcept
    {
        return this->m_capacity;
    }
} // namespace sss::communication
