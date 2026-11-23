#include "transport/peer_transmission_queue.hpp"

#include <algorithm>
#include <limits>
#include <utility>

#include "utility/node_identifier_utility.hpp"

namespace sss::communication
{
    PeerTransmissionQueue::PeerTransmissionQueue(std::size_t const maximum_pending_frames)
        : m_outbound_queue(),
          m_maximum_pending_frames(maximum_pending_frames),
          m_pending_count(std::make_shared<std::atomic<uint32_t>>(0)),
          m_active_chunk_bytes_sent(0),
          m_active_chunk_pointer(nullptr)
    {
    }

    PeerTransmissionQueue::PeerTransmissionQueue(PeerTransmissionQueue &&other) noexcept
        : m_outbound_queue(std::move(other.m_outbound_queue)),
          m_maximum_pending_frames(other.m_maximum_pending_frames),
          m_pending_count(std::move(other.m_pending_count)),
          m_active_chunk_bytes_sent(other.m_active_chunk_bytes_sent),
          m_active_chunk_pointer(other.m_active_chunk_pointer)
    {
        other.m_outbound_queue.clear();
        other.m_maximum_pending_frames = 0;
        other.m_active_chunk_bytes_sent = 0;
        other.m_active_chunk_pointer = nullptr;
        try
        {
            other.m_pending_count = std::make_shared<std::atomic<uint32_t>>(0);
        }
        catch (...)
        {
            other.m_pending_count = nullptr;
        }
    }

    PeerTransmissionQueue &PeerTransmissionQueue::operator=(PeerTransmissionQueue &&other) noexcept
    {
        if (this != &other)
        {
            if (this->m_pending_count)
                this->m_pending_count->store(0, std::memory_order_release);

            this->m_outbound_queue = std::move(other.m_outbound_queue);
            this->m_maximum_pending_frames = other.m_maximum_pending_frames;
            this->m_pending_count = std::move(other.m_pending_count);
            this->m_active_chunk_bytes_sent = other.m_active_chunk_bytes_sent;
            this->m_active_chunk_pointer = other.m_active_chunk_pointer;

            other.m_outbound_queue.clear();
            other.m_maximum_pending_frames = 0;
            other.m_active_chunk_bytes_sent = 0;
            other.m_active_chunk_pointer = nullptr;
            try
            {
                other.m_pending_count = std::make_shared<std::atomic<uint32_t>>(0);
            }
            catch (...)
            {
                other.m_pending_count = nullptr;
            }
        }
        return *this;
    }

    void PeerTransmissionQueue::sync_pending_count() noexcept
    {
        if (this->m_pending_count)
            this->m_pending_count->store(static_cast<uint32_t>(this->m_outbound_queue.size()), std::memory_order_release);
    }

    std::size_t PeerTransmissionQueue::pending_count() const noexcept
    {
        if (this->m_pending_count)
            return this->m_pending_count->load(std::memory_order_relaxed);
        return this->m_outbound_queue.size();
    }

    std::size_t PeerTransmissionQueue::maximum_pending_frames() const noexcept
    {
        return this->m_maximum_pending_frames;
    }

    bool PeerTransmissionQueue::empty() const noexcept
    {
        return this->m_outbound_queue.empty();
    }

    std::shared_ptr<std::atomic<uint32_t>> const &PeerTransmissionQueue::pending_count_tracker() const noexcept
    {
        return this->m_pending_count;
    }

    void PeerTransmissionQueue::bind_active_chunk(MessageDescriptor const *chunk_pointer) noexcept
    {
        this->m_active_chunk_pointer = chunk_pointer;
    }

    MessageDescriptor const *PeerTransmissionQueue::active_chunk_pointer() const noexcept
    {
        return this->m_active_chunk_pointer;
    }

    std::size_t PeerTransmissionQueue::active_chunk_bytes_sent() const noexcept
    {
        return this->m_active_chunk_bytes_sent;
    }

    void PeerTransmissionQueue::advance_active_chunk_bytes_sent(std::size_t const byte_count) noexcept
    {
        std::size_t const maximum_allowed = std::numeric_limits<std::size_t>::max();
        if (byte_count > (maximum_allowed - this->m_active_chunk_bytes_sent))
            this->m_active_chunk_bytes_sent = maximum_allowed;
        else
            this->m_active_chunk_bytes_sent += byte_count;
    }

    void PeerTransmissionQueue::reset_active_chunk_bytes_sent() noexcept
    {
        this->m_active_chunk_bytes_sent = 0;
        this->m_active_chunk_pointer = nullptr;
    }

    void PeerTransmissionQueue::clear() noexcept
    {
        this->m_outbound_queue.clear();
        this->m_active_chunk_bytes_sent = 0;
        this->m_active_chunk_pointer = nullptr;
        this->sync_pending_count();
    }

    bool PeerTransmissionQueue::contains_chunk(std::shared_ptr<MessageDescriptor> const &chunk) const noexcept
    {
        if (!chunk)
            return false;
        auto optional_chunk = this->m_outbound_queue.find_first_if(
            [&chunk](std::shared_ptr<MessageDescriptor> const &candidate)
            {
                return (candidate == chunk);
            });
        return optional_chunk.has_value();
    }

    std::shared_ptr<MessageDescriptor> PeerTransmissionQueue::pop_next_chunk()
    {
        this->m_active_chunk_bytes_sent = 0;
        this->m_active_chunk_pointer = nullptr;
        if (this->m_outbound_queue.empty())
            return nullptr;
        auto popped_chunk = this->m_outbound_queue.pop_front();
        this->sync_pending_count();
        return popped_chunk;
    }

    std::shared_ptr<MessageDescriptor> PeerTransmissionQueue::peek_next_chunk() const
    {
        if (this->m_outbound_queue.empty())
            return nullptr;
        return this->m_outbound_queue.front();
    }

    std::shared_ptr<MessageDescriptor> PeerTransmissionQueue::peek_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier) const
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return nullptr;

        auto optional_chunk = this->m_outbound_queue.find_first_if(
            [sequence_number, &source_identifier](std::shared_ptr<MessageDescriptor> const &queued_chunk)
            {
                if (!queued_chunk)
                    return false;
                return ((source_identifier == queued_chunk->source_node_identifier()) && (queued_chunk->sequence_number() == sequence_number));
            });
        return optional_chunk.value_or(nullptr);
    }

    std::shared_ptr<MessageDescriptor> PeerTransmissionQueue::pop_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier)
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return nullptr;

        auto optional_chunk = this->m_outbound_queue.pop_first_if(
            [sequence_number, &source_identifier](std::shared_ptr<MessageDescriptor> const &queued_chunk)
            {
                if (!queued_chunk)
                    return false;
                return ((source_identifier == queued_chunk->source_node_identifier()) && (queued_chunk->sequence_number() == sequence_number));
            });

        if (optional_chunk.has_value() && (optional_chunk.value().get() == this->m_active_chunk_pointer))
        {
            this->m_active_chunk_bytes_sent = 0;
            this->m_active_chunk_pointer = nullptr;
        }
        this->sync_pending_count();
        return optional_chunk.value_or(nullptr);
    }

    void PeerTransmissionQueue::evict_stagnant_unreliable_chunks(uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time, std::function<void(NodeIdentifier const &, uint64_t const)> const &on_sequence_dropped)
    {
        std::vector<DroppedSequenceItem> stagnant_sequences;
        this->m_outbound_queue.remove_if(
            [this, current_time, stagnation_timeout_milliseconds, &stagnant_sequences](std::shared_ptr<MessageDescriptor> const &queued_chunk)
            {
                if (queued_chunk && (queued_chunk->reliability_mode() == ReliabilityMode::UNRELIABLE))
                {
                    auto const elapsed_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>((current_time - queued_chunk->creation_time())).count();
                    if (elapsed_milliseconds >= stagnation_timeout_milliseconds)
                    {
                        if (queued_chunk->sequence_number() != 0)
                        {
                            bool const already_recorded = std::any_of(stagnant_sequences.begin(), stagnant_sequences.end(),
                                                                      [&queued_chunk](DroppedSequenceItem const &item)
                                                                      {
                                                                          return ((item.sequence_number == queued_chunk->sequence_number()) && (item.source_identifier == queued_chunk->source_node_identifier()));
                                                                      });
                            if (!already_recorded)
                                stagnant_sequences.push_back({queued_chunk->source_node_identifier(), queued_chunk->sequence_number()});
                        }
                        if (queued_chunk.get() == this->m_active_chunk_pointer)
                        {
                            this->m_active_chunk_bytes_sent = 0;
                            this->m_active_chunk_pointer = nullptr;
                        }
                        return true;
                    }
                }
                return false;
            });

        if (on_sequence_dropped)
            for (DroppedSequenceItem const &stagnant_sequence : stagnant_sequences)
                on_sequence_dropped(stagnant_sequence.source_identifier, stagnant_sequence.sequence_number);

        if (!stagnant_sequences.empty())
        {
            this->m_outbound_queue.remove_if(
                [this, &stagnant_sequences](std::shared_ptr<MessageDescriptor> const &queued_chunk)
                {
                    if (!queued_chunk || (queued_chunk->sequence_number() == 0))
                        return false;
                    for (DroppedSequenceItem const &stagnant_sequence : stagnant_sequences)
                    {
                        if ((stagnant_sequence.source_identifier == queued_chunk->source_node_identifier()) && (stagnant_sequence.sequence_number == queued_chunk->sequence_number()))
                        {
                            if (queued_chunk.get() == this->m_active_chunk_pointer)
                            {
                                this->m_active_chunk_bytes_sent = 0;
                                this->m_active_chunk_pointer = nullptr;
                            }
                            return true;
                        }
                    }
                    return false;
                });
        }
        this->sync_pending_count();
    }

    bool PeerTransmissionQueue::enqueue_chunk(std::shared_ptr<MessageDescriptor> const &chunk, bool const drop_stagnant_enabled, uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time, std::function<bool(NodeIdentifier const &, uint64_t const)> const &is_sequence_dropped, std::function<void(NodeIdentifier const &, uint64_t const)> const &on_sequence_dropped, std::function<void(uint64_t const, NodeIdentifier const &)> const &on_active_stream_abort)
    {
        if (!chunk)
            return false;

        if (chunk->sequence_number() != 0)
        {
            if (is_sequence_dropped && is_sequence_dropped(chunk->source_node_identifier(), chunk->sequence_number()))
                return false;
        }

        if (this->m_outbound_queue.size() >= this->m_maximum_pending_frames)
        {
            if (drop_stagnant_enabled)
            {
                this->evict_stagnant_unreliable_chunks(stagnation_timeout_milliseconds, current_time, on_sequence_dropped);

                if ((chunk->sequence_number() != 0) && is_sequence_dropped && is_sequence_dropped(chunk->source_node_identifier(), chunk->sequence_number()))
                    return false;
            }

            // Fresh frame drop guard: drop incoming frame if queue is still saturated
            if (this->m_outbound_queue.size() >= this->m_maximum_pending_frames)
            {
                if (chunk->sequence_number() != 0)
                {
                    if (on_sequence_dropped)
                        on_sequence_dropped(chunk->source_node_identifier(), chunk->sequence_number());

                    this->m_outbound_queue.remove_if(
                        [this, &chunk](std::shared_ptr<MessageDescriptor> const &queued_chunk)
                        {
                            if (!queued_chunk)
                                return false;
                            bool const matches = ((chunk->source_node_identifier() == queued_chunk->source_node_identifier()) && (queued_chunk->sequence_number() == chunk->sequence_number()));
                            if (matches && (queued_chunk.get() == this->m_active_chunk_pointer))
                            {
                                this->m_active_chunk_bytes_sent = 0;
                                this->m_active_chunk_pointer = nullptr;
                            }
                            return matches;
                        });

                    if (on_active_stream_abort)
                        on_active_stream_abort(chunk->sequence_number(), chunk->source_node_identifier());
                }
                this->sync_pending_count();
                return false;
            }
        }

        this->m_outbound_queue.push_back(chunk);
        this->sync_pending_count();
        return true;
    }

    void PeerTransmissionQueue::purge_aborted_sequence(NodeIdentifier const &aborted_source_identifier, uint64_t const aborted_sequence_number) noexcept
    {
        if ((aborted_sequence_number == 0) || is_node_identifier_empty(aborted_source_identifier))
            return;

        this->m_outbound_queue.remove_if(
            [this, &aborted_source_identifier, aborted_sequence_number](std::shared_ptr<MessageDescriptor> const &queued_chunk)
            {
                if (!queued_chunk)
                    return false;
                bool const matches = ((aborted_source_identifier == queued_chunk->source_node_identifier()) && (queued_chunk->sequence_number() == aborted_sequence_number));
                if (matches && (queued_chunk.get() == this->m_active_chunk_pointer))
                {
                    this->m_active_chunk_bytes_sent = 0;
                    this->m_active_chunk_pointer = nullptr;
                }
                return matches;
            });
        this->sync_pending_count();
    }
} // namespace sss::communication
