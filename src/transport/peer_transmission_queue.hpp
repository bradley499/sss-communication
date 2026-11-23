#pragma once

#include "memory/circular_fifo_queue.hpp"
#include "messaging/message_descriptor.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Structure holding identifier and sequence number for a dropped sequence.
     */
    struct DroppedSequenceItem
    {
        /**
         * @brief Binary originating node identifier.
         */
        NodeIdentifier source_identifier;

        /**
         * @brief Monotonic sequence number dropped.
         */
        uint64_t sequence_number;
    };

    /**
     * @brief Dedicated transmission queue managing outbound chunk descriptors and frame progression.
     */
    class PeerTransmissionQueue
    {
    private:
        /**
         * @brief Circular FIFO queue holding outgoing message chunk descriptors.
         */
        CircularFifoQueue<std::shared_ptr<MessageDescriptor>> m_outbound_queue;

        /**
         * @brief Maximum number of pending message chunks allowed before saturation.
         */
        std::size_t m_maximum_pending_frames;

        /**
         * @brief Shared atomic counter exposing pending chunk count across threads.
         */
        std::shared_ptr<std::atomic<uint32_t>> m_pending_count;

        /**
         * @brief Number of bytes of the active chunk already sent across the transport.
         */
        std::size_t m_active_chunk_bytes_sent;

        /**
         * @brief Pointer to the descriptor currently undergoing partial transmission.
         */
        MessageDescriptor const *m_active_chunk_pointer;

        /**
         * @brief Synchronize the shared atomic counter with the internal queue size.
         */
        void sync_pending_count() noexcept;

    public:
        /**
         * @brief Construct an empty transmission queue with the specified capacity limit.
         * @param maximum_pending_frames Maximum pending chunk capacity.
         */
        explicit PeerTransmissionQueue(std::size_t const maximum_pending_frames);

        /**
         * @brief Destructor.
         */
        ~PeerTransmissionQueue() = default;

        PeerTransmissionQueue(PeerTransmissionQueue const &) = delete;
        PeerTransmissionQueue &operator=(PeerTransmissionQueue const &) = delete;

        /**
         * @brief Move constructor transferring queued state and capacity bounds.
         * @param other Source transmission queue to move from.
         */
        PeerTransmissionQueue(PeerTransmissionQueue &&other) noexcept;
        PeerTransmissionQueue &operator=(PeerTransmissionQueue &&other) noexcept;

        /**
         * @brief Evict stagnant unreliable chunks that have exceeded the timeout threshold.
         * @param stagnation_timeout_milliseconds Maximum age in milliseconds before eviction.
         * @param current_time Current monotonic timestamp.
         * @param on_sequence_dropped Callback invoked for each unique sequence dropped.
         */
        void evict_stagnant_unreliable_chunks(uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time, std::function<void(NodeIdentifier const &, uint64_t const)> const &on_sequence_dropped);

        /**
         * @brief Enqueue a chunk descriptor into the outbound transmission queue.
         * @param chunk Shared pointer to message chunk descriptor.
         * @param drop_stagnant_enabled Flag enabling proactive eviction of stagnant chunks.
         * @param stagnation_timeout_milliseconds Eviction timeout threshold in milliseconds.
         * @param current_time Current monotonic timestamp.
         * @param is_sequence_dropped Predicate checking if sequence has already been dropped.
         * @param on_sequence_dropped Callback recording dropped sequence numbers.
         * @param on_active_stream_abort Callback aborting active streaming connection if sequence matches.
         * @returns True if chunk was queued, false if rejected or dropped under saturation.
         */
        bool enqueue_chunk(std::shared_ptr<MessageDescriptor> const &chunk, bool const drop_stagnant_enabled, uint32_t const stagnation_timeout_milliseconds, std::chrono::steady_clock::time_point const current_time, std::function<bool(NodeIdentifier const &, uint64_t const)> const &is_sequence_dropped, std::function<void(NodeIdentifier const &, uint64_t const)> const &on_sequence_dropped, std::function<void(uint64_t const, NodeIdentifier const &)> const &on_active_stream_abort);

        /**
         * @brief Remove and return the next pending chunk descriptor from the front of the queue.
         * @returns Popped chunk descriptor pointer, or nullptr if queue is empty.
         */
        std::shared_ptr<MessageDescriptor> pop_next_chunk();

        /**
         * @brief Peek at the next pending chunk descriptor without removing it from the queue.
         * @returns Front chunk descriptor pointer, or nullptr if queue is empty.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> peek_next_chunk() const;

        /**
         * @brief Peek at the first queued chunk belonging to a specific logical sequence.
         * @param sequence_number Target sequence number.
         * @param source_identifier Originating node identifier.
         * @returns Chunk descriptor pointer if present, nullptr otherwise.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> peek_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier) const;

        /**
         * @brief Remove and return the first queued chunk belonging to a specific logical sequence.
         * @param sequence_number Target sequence number.
         * @param source_identifier Originating node identifier.
         * @returns Popped chunk descriptor pointer if found, nullptr otherwise.
         */
        std::shared_ptr<MessageDescriptor> pop_chunk_for_sequence(uint64_t const sequence_number, NodeIdentifier const &source_identifier);

        /**
         * @brief Check whether a specific chunk descriptor exists in the outbound queue.
         * @param chunk Target descriptor pointer.
         * @returns True if descriptor is in the queue, false otherwise.
         */
        [[nodiscard]] bool contains_chunk(std::shared_ptr<MessageDescriptor> const &chunk) const noexcept;

        /**
         * @brief Query count of pending chunks in the queue.
         * @returns Current queue size.
         */
        [[nodiscard]] std::size_t pending_count() const noexcept;

        /**
         * @brief Query maximum pending chunk capacity.
         * @returns Capacity limit.
         */
        [[nodiscard]] std::size_t maximum_pending_frames() const noexcept;

        /**
         * @brief Query whether the queue is empty.
         * @returns True if empty, false otherwise.
         */
        [[nodiscard]] bool empty() const noexcept;

        /**
         * @brief Get shared atomic tracker tracking pending chunk count.
         * @returns Shared pointer to atomic count tracker.
         */
        [[nodiscard]] std::shared_ptr<std::atomic<uint32_t>> const &pending_count_tracker() const noexcept;

        /**
         * @brief Bind an active chunk descriptor undergoing transmission.
         * @param chunk_pointer Pointer to active descriptor.
         */
        void bind_active_chunk(MessageDescriptor const *chunk_pointer) noexcept;

        /**
         * @brief Get pointer to the active descriptor currently undergoing transmission.
         * @returns Active descriptor pointer or nullptr.
         */
        [[nodiscard]] MessageDescriptor const *active_chunk_pointer() const noexcept;

        /**
         * @brief Query number of bytes sent from the active chunk.
         * @returns Sent byte count.
         */
        [[nodiscard]] std::size_t active_chunk_bytes_sent() const noexcept;

        /**
         * @brief Advance number of bytes sent from the active chunk.
         * @param byte_count Additional bytes sent.
         */
        void advance_active_chunk_bytes_sent(std::size_t const byte_count) noexcept;

        /**
         * @brief Reset active chunk transmission offset back to zero.
         */
        void reset_active_chunk_bytes_sent() noexcept;

        /**
         * @brief Clear all queued chunks and reset transmission offsets.
         */
        void clear() noexcept;

        /**
         * @brief Remove all queued chunks matching the given predicate.
         * @param predicate Callable accepting std::shared_ptr<MessageDescriptor> const &.
         * @returns Count of removed chunks.
         */
        template <typename Predicate> std::size_t remove_if(Predicate &&predicate)
        {
            std::size_t const removed_count = this->m_outbound_queue.remove_if(std::forward<Predicate>(predicate));
            this->sync_pending_count();
            return removed_count;
        }

        /**
         * @brief Visit all queued chunks in FIFO order without removing them.
         * @tparam Visitor Callable accepting std::shared_ptr<MessageDescriptor> const &.
         * @param visitor Visitor callback invoked for each queued chunk.
         */
        template <typename Visitor> void for_each_chunk(Visitor const &visitor) const
        {
            this->m_outbound_queue.for_each(visitor);
        }

        /**
         * @brief Find the first queued chunk matching a predicate without removing it.
         * @tparam Predicate Callable accepting std::shared_ptr<MessageDescriptor> const & and returning bool.
         * @param predicate Predicate function returning true for target chunk.
         * @returns Matching chunk descriptor pointer, or nullptr if not found.
         */
        template <typename Predicate> [[nodiscard]] std::shared_ptr<MessageDescriptor> peek_first_matching(Predicate const &predicate) const
        {
            return this->m_outbound_queue.find_first_if(predicate).value_or(nullptr);
        }

        /**
         * @brief Extract and return the first queued chunk matching a predicate.
         * @tparam Predicate Callable accepting std::shared_ptr<MessageDescriptor> const & and returning bool.
         * @param predicate Predicate function returning true for target chunk.
         * @returns Popped chunk descriptor pointer, or nullptr if not found.
         */
        template <typename Predicate> std::shared_ptr<MessageDescriptor> pop_first_matching(Predicate const &predicate)
        {
            auto optional_chunk = this->m_outbound_queue.pop_first_if(predicate);
            if (optional_chunk.has_value() && (optional_chunk.value().get() == this->m_active_chunk_pointer))
            {
                this->m_active_chunk_bytes_sent = 0;
                this->m_active_chunk_pointer = nullptr;
            }
            this->sync_pending_count();
            return optional_chunk.value_or(nullptr);
        }

        /**
         * @brief Purge queued chunks matching aborted sequence and reset matching active chunk.
         * @param aborted_source_identifier Source node identifier of aborted sequence.
         * @param aborted_sequence_number Sequence number of aborted sequence.
         */
        void purge_aborted_sequence(NodeIdentifier const &aborted_source_identifier, uint64_t const aborted_sequence_number) noexcept;
    };
} // namespace sss::communication
