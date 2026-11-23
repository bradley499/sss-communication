#include "transport/dropped_sequence_tracker.hpp"
#include "utility/node_identifier_utility.hpp"

namespace sss::communication
{
    bool operator==(DroppedReliableSequence const &left, DroppedReliableSequence const &right) noexcept
    {
        return ((left.source_identifier == right.source_identifier) && (left.sequence_number == right.sequence_number));
    }

    DroppedSequenceTracker::DroppedSequenceTracker(std::size_t const capacity_limit)
        : m_dropped_sequences(),
          m_capacity_limit(capacity_limit),
          m_drop_callback(nullptr)
    {
        this->m_dropped_sequences.reserve(this->m_capacity_limit);
    }

    void DroppedSequenceTracker::record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number)
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return;

        if (this->m_drop_callback)
            this->m_drop_callback(source_identifier, sequence_number);

        if (this->m_capacity_limit == 0)
            return;

        DroppedReliableSequence const dropped_sequence{source_identifier, sequence_number};
        if (std::find(this->m_dropped_sequences.begin(), this->m_dropped_sequences.end(), dropped_sequence) == this->m_dropped_sequences.end())
        {
            while ((this->m_dropped_sequences.size() >= this->m_capacity_limit) && !this->m_dropped_sequences.empty())
                this->m_dropped_sequences.erase(this->m_dropped_sequences.begin());
            this->m_dropped_sequences.push_back(dropped_sequence);
        }
    }

    bool DroppedSequenceTracker::is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier) || this->m_dropped_sequences.empty())
            return false;

        return (std::find_if(this->m_dropped_sequences.begin(), this->m_dropped_sequences.end(),
                             [&source_identifier, sequence_number](DroppedReliableSequence const &dropped_sequence)
                             {
                                 return ((dropped_sequence.source_identifier == source_identifier) && (dropped_sequence.sequence_number == sequence_number));
                             }) != this->m_dropped_sequences.end());
    }

    void DroppedSequenceTracker::clear() noexcept
    {
        this->m_dropped_sequences.clear();
    }

    std::size_t DroppedSequenceTracker::size() const noexcept
    {
        return this->m_dropped_sequences.size();
    }

    bool DroppedSequenceTracker::empty() const noexcept
    {
        return this->m_dropped_sequences.empty();
    }

    void DroppedSequenceTracker::set_drop_callback(std::function<void(NodeIdentifier const &, uint64_t const)> callback) noexcept
    {
        this->m_drop_callback = std::move(callback);
    }
} // namespace sss::communication
