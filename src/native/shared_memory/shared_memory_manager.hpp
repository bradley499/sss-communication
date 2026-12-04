#pragma once

#include "common/universally_unique_identifier.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <sys/types.h>

namespace sss::communication
{
    /**
     * @brief Header structure prepended to each shared memory payload block.
     */
    struct alignas(64) SharedMemoryBlockHeader
    {
        /**
         * @brief Magic signature identifying valid shared memory blocks.
         */
        uint64_t magic;

        /**
         * @brief Logical sequence number of the message.
         */
        uint64_t sequence_number;

        /**
         * @brief Payload length in bytes.
         */
        uint64_t payload_size;

        /**
         * @brief Checksum value for bitwise data integrity validation.
         */
        uint64_t checksum;
    };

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
     * @brief Manager for high-throughput single-writer shared memory IPC.
     */
    class SharedMemoryManager
    {
    private:
        /**
         * @brief Total capacity of the shared memory segment in bytes.
         */
        uint64_t m_capacity;

        /**
         * @brief POSIX shared memory object path.
         */
        std::string m_shared_memory_name;

        /**
         * @brief File descriptor of the local writeable shared memory segment.
         */
        int m_local_file_descriptor;

        /**
         * @brief Mapped memory base pointer for local outbound writes.
         */
        uint8_t *m_local_base;

        /**
         * @brief Monotonically advancing write offset within the local segment.
         */
        uint64_t m_write_offset;

        /**
         * @brief Structure tracking a mapped read-only remote peer segment.
         */
        struct RemoteMapping
        {
            /**
             * @brief Shared pointer controlling the lifecycle of the memory mapping.
             */
            std::shared_ptr<void> mapping_handle;

            /**
             * @brief Base memory address of the mapped remote segment.
             */
            void *base_pointer;

            /**
             * @brief Total size of the mapped remote segment in bytes.
             */
            std::size_t size;

            /**
             * @brief Inode number of the mapped POSIX shared memory file.
             */
            ino_t inode_number;
        };

        /**
         * @brief Hash functor for 16-byte NodeIdentifier keys.
         */
        class NodeIdentifierHash
        {
        public:
            /**
             * @brief Compute hash value across the 16-byte identifier.
             * @param identifier Binary node identifier.
             * @returns 64-bit size_t hash value.
             */
            [[nodiscard]] std::size_t operator()(NodeIdentifier const &identifier) const noexcept;
        };

        /**
         * @brief Map of active read-only peer segments keyed by binary node identifier.
         */
        std::unordered_map<NodeIdentifier, RemoteMapping, NodeIdentifierHash> m_remote_mappings;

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
         * @brief Stale lease expiration timeout in milliseconds.
         */
        uint32_t m_stale_lease_timeout_milliseconds;

        /**
         * @brief Clear cached metadata of the most recently written block.
         */
        void clear_last_written_tracking() noexcept;

    public:
        /**
         * @brief Helper to convert a binary NodeIdentifier into a 32-character hex string.
         * @param identifier Binary node identifier.
         * @returns Lowercase hex string.
         */
        static std::string to_hex_string(NodeIdentifier const &identifier);

        /**
         * @brief Initial accumulator seed for 64-bit checksum computation.
         */
        static constexpr uint64_t SHARED_MEMORY_CHECKSUM_SEED = 0x5555555555555555ULL;

        /**
         * @brief Compute a 64-bit checksum over a byte buffer.
         * @param data Buffer pointer.
         * @param length Buffer length in bytes.
         * @returns 64-bit checksum.
         */
        static uint64_t compute_checksum(uint8_t const *data, std::size_t const length) noexcept;

        /**
         * @brief Remove orphaned shared memory files left by terminated or crashed processes.
         */
        static void cleanup_orphaned_segments() noexcept;

        /**
         * @brief Copy payload bytes to destination while simultaneously computing the 64-bit checksum.
         * @param destination Target memory buffer pointer.
         * @param source Source memory buffer pointer.
         * @param length Number of bytes to copy.
         * @returns Computed 64-bit checksum.
         */
        static uint64_t copy_and_compute_checksum(uint8_t *destination, uint8_t const *source, std::size_t const length) noexcept;

        /**
         * @brief Construct a lightweight shared memory manager for standalone lease tracking without opening a POSIX segment.
         * @param stale_lease_timeout_milliseconds Stale lease expiration timeout in milliseconds.
         */
        explicit SharedMemoryManager(uint32_t const stale_lease_timeout_milliseconds = 5000);

        /**
         * @brief Construct the shared memory manager for the local node.
         * @param local_node_identifier Binary node identifier.
         * @param capacity Total segment capacity in bytes.
         * @param stale_lease_timeout_milliseconds Stale lease expiration timeout in milliseconds.
         */
        explicit SharedMemoryManager(NodeIdentifier const &local_node_identifier, uint64_t capacity, uint32_t stale_lease_timeout_milliseconds = 30000);

        /**
         * @brief Destroy the manager, unmap segments, and unlink POSIX object.
         */
        ~SharedMemoryManager();

        /**
         * @brief Deleted copy constructor.
         */
        SharedMemoryManager(SharedMemoryManager const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        SharedMemoryManager &operator=(SharedMemoryManager const &) = delete;

        /**
         * @brief Deleted move constructor.
         */
        SharedMemoryManager(SharedMemoryManager &&) = delete;

        /**
         * @brief Deleted move assignment operator.
         */
        SharedMemoryManager &operator=(SharedMemoryManager &&) = delete;

        /**
         * @brief Check whether the local shared memory segment is mapped and valid.
         * @returns True if valid, false otherwise.
         */
        [[nodiscard]] bool is_valid() const noexcept;

        /**
         * @brief Get the configured segment capacity in bytes.
         * @returns Capacity in bytes.
         */
        [[nodiscard]] uint64_t capacity() const noexcept;

        /**
         * @brief Get the POSIX shared memory object path.
         * @returns Object path name string.
         */
        [[nodiscard]] std::string const &shared_memory_name() const noexcept;

        /**
         * @brief Write a payload into the local shared memory segment keyed by origin source and sequence.
         * @param source_identifier Originating source node identifier.
         * @param sequence_number Sequence number of the message.
         * @param data Pointer to payload bytes.
         * @param size Size of payload in bytes.
         * @param target_peers List of target peer identifiers expected to read the data.
         * @param creation_time Monotonic timestamp for lease expiration tracking.
         * @returns Byte offset of the written block in the segment, or std::nullopt on allocation failure.
         */
        std::optional<uint64_t> write_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint8_t const *data, std::size_t const size, std::vector<NodeIdentifier> const &target_peers = {}, std::chrono::steady_clock::time_point const creation_time = std::chrono::steady_clock::now());

        /**
         * @brief Cancel an active lease and rewind an explicit write offset if the rolled-back block is at the tail.
         * @param source_identifier Originating source node identifier of the message.
         * @param sequence_number Sequence number of block to roll back.
         * @param write_offset Current write offset reference to adjust if rolled back.
         * @returns Byte offset of the rolled-back block in shared memory, or std::nullopt if no matching lease existed.
         */
        [[nodiscard]] std::optional<uint64_t> rollback_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint64_t &write_offset) noexcept;

        /**
         * @brief Check whether a segment byte range is free of active unread leases.
         * @param start Byte offset start.
         * @param needed Required length in bytes.
         * @returns True if free, false if intersecting an active lease.
         */
        [[nodiscard]] bool is_range_free(uint64_t const start, uint64_t const needed) const noexcept;

        /**
         * @brief Evict expired leases using the configured default stale lease timeout.
         * @param current_time Monotonic reference timestamp.
         */
        void evict_stale_leases(std::chrono::steady_clock::time_point const current_time) noexcept;

        /**
         * @brief Register a newly written payload block lease without touching POSIX segment storage.
         * @param source_identifier Originating source identifier.
         * @param sequence_number Logical message sequence number.
         * @param offset Byte offset of the block in shared memory.
         * @param total_size Total block size in bytes.
         * @param target_peers List of target peers expected to acknowledge.
         * @param creation_time Monotonic creation timestamp.
         * @returns True if registered successfully, false on invalid arguments or allocation failure.
         */
        bool record_written_block(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint64_t const offset, uint64_t const total_size, std::vector<NodeIdentifier> const &target_peers, std::chrono::steady_clock::time_point const creation_time);

        /**
         * @brief Query configured stale lease eviction timeout in milliseconds.
         * @returns Timeout threshold in milliseconds.
         */
        [[nodiscard]] uint32_t stale_lease_timeout() const noexcept;

        /**
         * @brief Acknowledge that a remote peer has completed reading a payload for a specific origin source.
         * @param source_identifier Originating source node identifier of the message.
         * @param sequence_number Sequence number of the acknowledged message.
         * @param peer_identifier Identifier of the acknowledging peer.
         */
        void acknowledge_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier);

        /**
         * @brief Cancel an active shared memory lease for a specific origin source when transmission fails.
         * @param source_identifier Originating source node identifier of the message.
         * @param sequence_number Sequence number of the message to roll back.
         */
        void rollback_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept;

        /**
         * @brief Release all pending leases associated with a disconnected peer.
         * @param peer_identifier Identifier of the disconnected peer.
         */
        void release_peer_leases(NodeIdentifier const &peer_identifier) noexcept;

        /**
         * @brief Evict active leases that have exceeded the maximum lease expiration duration.
         * @param current_time Current monotonic timestamp.
         * @param maximum_lease_duration Maximum allowed lease hold duration before reclamation.
         */
        void evict_expired_leases(std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const maximum_lease_duration) noexcept;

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
         * @returns True if the lease exists and peer was added, false if the lease was already reclaimed.
         */
        [[nodiscard]] bool add_peer_lease(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier) noexcept;

        /**
         * @brief Acquire a zero-copy shared reference to a payload in a remote shared memory segment.
         * @param source_identifier Source peer identifier.
         * @param sequence_number Sequence number of the expected message.
         * @param offset Byte offset of the block in the remote segment.
         * @param length Payload length in bytes.
         * @returns Shared pointer to payload buffer in mapped memory, or nullptr on failure.
         */
        [[nodiscard]] std::shared_ptr<uint8_t const[]> acquire_payload_reference(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint64_t offset, uint64_t length);

        /**
         * @brief Remove and unmap a remote peer segment when peer disconnects.
         * @param source_identifier Source peer identifier.
         */
        void remove_peer_mapping(NodeIdentifier const &source_identifier) noexcept;
    };
} // namespace sss::communication
