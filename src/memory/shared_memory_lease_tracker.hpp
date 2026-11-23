#pragma once

#include "sss/communication/communication.hpp"
#include "utility/concurrency.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Structure tracking an active shared memory lease for pending peers.
     */
    struct SharedMemoryLease
    {
        /**
         * @brief Originating source node identifier of the leased message.
         */
        NodeIdentifier source_identifier;

        /**
         * @brief Logical sequence number of the leased message.
         */
        uint64_t sequence_number;

        /**
         * @brief Byte offset where the message payload begins in shared memory.
         */
        uint64_t offset;

        /**
         * @brief Total size of the leased block in bytes including header.
         */
        uint64_t total_size;

        /**
         * @brief Vector of binary identifiers for peers that have not yet acknowledged the lease.
         */
        std::vector<NodeIdentifier> pending_peers;

        /**
         * @brief Monotonic timestamp when the lease was created.
         */
        std::chrono::steady_clock::time_point creation_time;
    };

    /**
     * @brief Dedicated manager tracking active shared memory block leases and peer acknowledgments.
     */
    class SharedMemoryLeaseTracker
    {
    private:
        /**
         * @brief Active shared memory leases awaiting peer acknowledgment.
         */
        std::vector<SharedMemoryLease> m_active_leases;

        /**
         * @brief Originating source node identifier of the most recent written block.
         */
        NodeIdentifier m_last_written_source_identifier;

        /**
         * @brief Sequence number of the most recent written block.
         */
        uint64_t m_last_written_sequence;

        /**
         * @brief Byte offset of the most recent written block.
         */
        uint64_t m_last_written_offset;

        /**
         * @brief Total allocated size in bytes of the most recent written block.
         */
        uint64_t m_last_written_total_size;

        /**
         * @brief Mutex protecting access to active leases.
         */
        mutable concurrency::Mutex m_lease_mutex;

        /**
         * @brief Stale lease expiration timeout in milliseconds.
         */
        uint32_t m_stale_lease_timeout_milliseconds;

    public:
        /**
         * @brief Construct an empty lease tracker.
         * @param stale_lease_timeout_milliseconds Timeout threshold before evicting stale leases.
         */
        explicit SharedMemoryLeaseTracker(uint32_t const stale_lease_timeout_milliseconds = 5000);

        /**
         * @brief Destructor.
         */
        ~SharedMemoryLeaseTracker() = default;

        SharedMemoryLeaseTracker(SharedMemoryLeaseTracker const &) = delete;
        SharedMemoryLeaseTracker &operator=(SharedMemoryLeaseTracker const &) = delete;
        SharedMemoryLeaseTracker(SharedMemoryLeaseTracker &&) noexcept = delete;
        SharedMemoryLeaseTracker &operator=(SharedMemoryLeaseTracker &&) noexcept = delete;

        /**
         * @brief Check whether a segment byte range is free of active unread leases.
         * @param start Byte offset start.
         * @param needed Required length in bytes.
         * @returns True if free, false if intersecting an active lease.
         */
        [[nodiscard]] bool is_range_free(uint64_t const start, uint64_t const needed) const noexcept;

        /**
         * @brief Evict expired leases under the lease mutex lock.
         * @param current_time Monotonic reference timestamp for expiration calculation.
         * @param maximum_lease_duration Lease lifetime threshold before reclamation.
         */
        void evict_expired_leases(std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const maximum_lease_duration) noexcept;

        /**
         * @brief Evict expired leases using the default configured timeout.
         * @param current_time Monotonic reference timestamp.
         */
        void evict_stale_leases(std::chrono::steady_clock::time_point const current_time) noexcept;

        /**
         * @brief Register a newly written payload block lease.
         * @param source_identifier Originating source identifier.
         * @param sequence_number Logical message sequence number.
         * @param offset Byte offset of the block in shared memory.
         * @param total_size Total block size in bytes.
         * @param target_peers List of target peers expected to acknowledge.
         * @param creation_time Monotonic creation timestamp.
         * @returns True if registered successfully, false on allocation failure.
         */
        bool record_written_block(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint64_t const offset, uint64_t const total_size, std::vector<NodeIdentifier> const &target_peers, std::chrono::steady_clock::time_point const creation_time);

        /**
         * @brief Acknowledge reading a payload by a target peer.
         * @param source_identifier Originating source node identifier.
         * @param sequence_number Sequence number of acknowledged block.
         * @param peer_identifier Node identifier of the acknowledging peer.
         */
        void acknowledge_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier);

        /**
         * @brief Cancel an active lease and invalidate its block header if applicable.
         * @param source_identifier Originating source node identifier.
         * @param sequence_number Sequence number of block to roll back.
         * @param local_base Pointer to local memory base for header invalidation.
         * @param capacity Total segment capacity in bytes.
         * @param write_offset Current write offset reference to adjust if rolled back.
         */
        void rollback_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint8_t *local_base, std::size_t const capacity, uint64_t &write_offset) noexcept;

        /**
         * @brief Release all pending leases associated with a disconnected peer.
         * @param peer_identifier Identifier of the disconnected peer.
         */
        void release_peer_leases(NodeIdentifier const &peer_identifier) noexcept;

        /**
         * @brief Check whether a specific origin source and sequence number has an active unacknowledged lease.
         * @param source_identifier Originating source node identifier.
         * @param sequence_number Sequence number of the message.
         * @returns True if an active lease exists with pending peers, false otherwise.
         */
        [[nodiscard]] bool has_active_lease(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept;

        /**
         * @brief Add a target peer to an existing active payload lease for a specific origin source.
         * @param source_identifier Originating source node identifier.
         * @param sequence_number Logical message sequence number.
         * @param peer_identifier Binary identifier of the newly joined peer.
         * @returns True if lease exists and peer added, false otherwise.
         */
        [[nodiscard]] bool add_peer_lease(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier) noexcept;

        /**
         * @brief Query configured stale lease eviction timeout in milliseconds.
         * @returns Timeout threshold in milliseconds.
         */
        [[nodiscard]] uint32_t stale_lease_timeout() const noexcept;
    };
} // namespace sss::communication
