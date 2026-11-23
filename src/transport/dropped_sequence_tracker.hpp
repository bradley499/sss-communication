#pragma once

#include <sss/communication/communication.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Structure identifying a dropped reliable sequence by source node and sequence counter.
     */
    struct DroppedReliableSequence
    {
        /**
         * @brief Binary representation of the originating source node identifier.
         */
        NodeIdentifier source_identifier{};

        /**
         * @brief Logical message sequence number.
         */
        uint64_t sequence_number{0};
    };

    /**
     * @brief Equality comparison operator for DroppedReliableSequence.
     * @param left First instance to compare.
     * @param right Second instance to compare.
     * @returns True if both source identifier and sequence number match.
     */
    bool operator==(DroppedReliableSequence const &left, DroppedReliableSequence const &right) noexcept;

    /**
     * @brief Tracker maintaining a bounded history of dropped reliable sequence numbers.
     *
     * Prevents truncated stream retransmissions when packets are dropped under backpressure.
     */
    class DroppedSequenceTracker
    {
    private:
        /**
         * @brief History of dropped reliable sequence numbers.
         */
        std::vector<DroppedReliableSequence> m_dropped_sequences;

        /**
         * @brief Maximum capacity ceiling of dropped sequence history.
         */
        std::size_t m_capacity_limit;

        /**
         * @brief Optional callback invoked when a sequence is recorded as dropped.
         */
        std::function<void(NodeIdentifier const &, uint64_t const)> m_drop_callback;

    public:
        /**
         * @brief Default maximum capacity for history tracking (64 entries).
         */
        static constexpr std::size_t DEFAULT_CAPACITY_LIMIT = 64;

        /**
         * @brief Construct a dropped sequence tracker.
         * @param capacity_limit Maximum history capacity.
         */
        explicit DroppedSequenceTracker(std::size_t const capacity_limit = DEFAULT_CAPACITY_LIMIT);

        /**
         * @brief Destructor.
         */
        ~DroppedSequenceTracker() = default;

        /**
         * @brief Default copy constructor.
         */
        DroppedSequenceTracker(DroppedSequenceTracker const &) = default;
        DroppedSequenceTracker &operator=(DroppedSequenceTracker const &) = default;

        /**
         * @brief Default move constructor.
         */
        DroppedSequenceTracker(DroppedSequenceTracker &&) noexcept = default;
        DroppedSequenceTracker &operator=(DroppedSequenceTracker &&) noexcept = default;

        /**
         * @brief Record a dropped message sequence.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence number dropped.
         */
        void record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number);

        /**
         * @brief Check whether a sequence number has been recorded as dropped.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence number to check.
         * @returns True if dropped, false otherwise.
         */
        [[nodiscard]] bool is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept;

        /**
         * @brief Clear all recorded dropped sequences.
         */
        void clear() noexcept;

        /**
         * @brief Get count of recorded dropped sequences.
         * @returns Count of recorded sequences.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Check whether history is empty.
         * @returns True if empty, false otherwise.
         */
        [[nodiscard]] bool empty() const noexcept;

        /**
         * @brief Set callback invoked whenever a sequence drop is recorded.
         * @param callback Drop notification callback.
         */
        void set_drop_callback(std::function<void(NodeIdentifier const &, uint64_t const)> callback) noexcept;
    };
} // namespace sss::communication
