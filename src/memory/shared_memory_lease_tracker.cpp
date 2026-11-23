#include "memory/shared_memory_lease_tracker.hpp"
#include "memory/shared_memory_manager.hpp"
#include "utility/node_identifier_utility.hpp"

#include <algorithm>
#include <atomic>
#include <limits>
#include <utility>

namespace sss::communication
{
    SharedMemoryLeaseTracker::SharedMemoryLeaseTracker(uint32_t const stale_lease_timeout_milliseconds)
        : m_active_leases(),
          m_last_written_source_identifier(),
          m_last_written_sequence(0),
          m_last_written_offset(0),
          m_last_written_total_size(0),
          m_lease_mutex(),
          m_stale_lease_timeout_milliseconds(stale_lease_timeout_milliseconds)
    {
    }

    bool SharedMemoryLeaseTracker::is_range_free(uint64_t const start, uint64_t const needed) const noexcept
    {
        if (needed == 0)
            return true;
        if (start > (std::numeric_limits<uint64_t>::max() - needed))
            return false;
        uint64_t const end = (start + needed);
        std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
        for (SharedMemoryLease const &active_lease : this->m_active_leases)
        {
            if (active_lease.pending_peers.empty())
                continue;
            uint64_t const lease_start = active_lease.offset;
            uint64_t const lease_end = (active_lease.offset + active_lease.total_size);
            if (std::max(start, lease_start) < std::min(end, lease_end))
                return false;
        }
        return true;
    }

    void SharedMemoryLeaseTracker::evict_expired_leases(std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const maximum_lease_duration) noexcept
    {
        std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
        for (auto lease_iterator = this->m_active_leases.begin(); lease_iterator != this->m_active_leases.end();)
        {
            bool is_expired = false;
            if (current_time >= lease_iterator->creation_time)
            {
                is_expired = (std::chrono::duration_cast<std::chrono::milliseconds>((current_time - lease_iterator->creation_time)) >= maximum_lease_duration);
            }
            else
            {
                auto const current_monotonic_time = std::chrono::steady_clock::now();
                if (current_monotonic_time >= lease_iterator->creation_time)
                    is_expired = (std::chrono::duration_cast<std::chrono::milliseconds>((current_monotonic_time - lease_iterator->creation_time)) >= maximum_lease_duration);
            }

            if (is_expired)
            {
                if ((this->m_last_written_source_identifier == lease_iterator->source_identifier) && (this->m_last_written_sequence == lease_iterator->sequence_number))
                {
                    this->m_last_written_source_identifier = NodeIdentifier{};
                    this->m_last_written_sequence = 0;
                    this->m_last_written_offset = 0;
                    this->m_last_written_total_size = 0;
                }
                lease_iterator = this->m_active_leases.erase(lease_iterator);
            }
            else
            {
                ++lease_iterator;
            }
        }
    }

    void SharedMemoryLeaseTracker::evict_stale_leases(std::chrono::steady_clock::time_point const current_time) noexcept
    {
        this->evict_expired_leases(current_time, std::chrono::milliseconds(this->m_stale_lease_timeout_milliseconds));
    }

    bool SharedMemoryLeaseTracker::record_written_block(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint64_t const offset, uint64_t const total_size, std::vector<NodeIdentifier> const &target_peers, std::chrono::steady_clock::time_point const creation_time)
    {
        if (is_node_identifier_empty(source_identifier) || (sequence_number == 0) || (total_size == 0) || (offset > (std::numeric_limits<uint64_t>::max() - total_size)))
            return false;

        std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
        if (!target_peers.empty())
        {
            try
            {
                std::vector<NodeIdentifier> sanitized_peers;
                sanitized_peers.reserve(target_peers.size());
                for (auto const &peer : target_peers)
                    if (!is_node_identifier_empty(peer) && (std::find(sanitized_peers.begin(), sanitized_peers.end(), peer) == sanitized_peers.end()))
                        sanitized_peers.push_back(peer);

                if (!sanitized_peers.empty())
                {
                    bool merged_existing = false;
                    for (SharedMemoryLease &active_lease : this->m_active_leases)
                    {
                        if ((active_lease.source_identifier == source_identifier) && (active_lease.sequence_number == sequence_number))
                        {
                            active_lease.offset = offset;
                            active_lease.total_size = total_size;
                            active_lease.creation_time = creation_time;
                            for (NodeIdentifier const &peer : sanitized_peers)
                                if (std::find(active_lease.pending_peers.begin(), active_lease.pending_peers.end(), peer) == active_lease.pending_peers.end())
                                    active_lease.pending_peers.push_back(peer);
                            merged_existing = true;
                            break;
                        }
                    }
                    if (!merged_existing)
                        this->m_active_leases.push_back({source_identifier, sequence_number, offset, total_size, std::move(sanitized_peers), creation_time});
                }
            }
            catch (...)
            {
                return false;
            }
        }

        this->m_last_written_source_identifier = source_identifier;
        this->m_last_written_sequence = sequence_number;
        this->m_last_written_offset = offset;
        this->m_last_written_total_size = total_size;
        return true;
    }

    void SharedMemoryLeaseTracker::acknowledge_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier)
    {
        if (is_node_identifier_empty(source_identifier) || (sequence_number == 0) || is_node_identifier_empty(peer_identifier))
            return;

        std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
        for (auto lease_iterator = this->m_active_leases.begin(); lease_iterator != this->m_active_leases.end(); ++lease_iterator)
        {
            if ((lease_iterator->source_identifier == source_identifier) && (lease_iterator->sequence_number == sequence_number))
            {
                auto peer_iterator = std::remove(lease_iterator->pending_peers.begin(), lease_iterator->pending_peers.end(), peer_identifier);
                if (peer_iterator != lease_iterator->pending_peers.end())
                {
                    lease_iterator->pending_peers.erase(peer_iterator, lease_iterator->pending_peers.end());
                    if (lease_iterator->pending_peers.empty())
                    {
                        if ((this->m_last_written_source_identifier == source_identifier) && (this->m_last_written_sequence == sequence_number))
                        {
                            this->m_last_written_source_identifier = NodeIdentifier{};
                            this->m_last_written_sequence = 0;
                            this->m_last_written_offset = 0;
                            this->m_last_written_total_size = 0;
                        }
                        this->m_active_leases.erase(lease_iterator);
                    }
                    return;
                }
            }
        }
    }

    void SharedMemoryLeaseTracker::rollback_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint8_t *local_base, std::size_t const capacity, uint64_t &write_offset) noexcept
    {
        if (is_node_identifier_empty(source_identifier) || (sequence_number == 0))
            return;

        std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
        if ((this->m_last_written_source_identifier == source_identifier) && (this->m_last_written_sequence == sequence_number))
        {
            if (write_offset == (this->m_last_written_offset + this->m_last_written_total_size))
                write_offset = this->m_last_written_offset;
            if ((local_base != nullptr) && (this->m_last_written_offset < capacity) && (sizeof(SharedMemoryBlockHeader) <= (capacity - this->m_last_written_offset)))
            {
                auto *block_header = reinterpret_cast<SharedMemoryBlockHeader *>((local_base + this->m_last_written_offset));
                block_header->magic = 0;
                block_header->sequence_number = 0;
                std::atomic_thread_fence(std::memory_order_release);
            }
            this->m_last_written_source_identifier = NodeIdentifier{};
            this->m_last_written_sequence = 0;
            this->m_last_written_offset = 0;
            this->m_last_written_total_size = 0;
        }

        for (auto lease_iterator = this->m_active_leases.rbegin(); lease_iterator != this->m_active_leases.rend(); ++lease_iterator)
        {
            if ((lease_iterator->source_identifier == source_identifier) && (lease_iterator->sequence_number == sequence_number))
            {
                if (write_offset == (lease_iterator->offset + lease_iterator->total_size))
                    write_offset = lease_iterator->offset;
                if ((local_base != nullptr) && (lease_iterator->offset < capacity) && (sizeof(SharedMemoryBlockHeader) <= (capacity - lease_iterator->offset)))
                {
                    auto *block_header = reinterpret_cast<SharedMemoryBlockHeader *>((local_base + lease_iterator->offset));
                    block_header->magic = 0;
                    block_header->sequence_number = 0;
                    std::atomic_thread_fence(std::memory_order_release);
                }
                this->m_active_leases.erase(std::next(lease_iterator).base());
                return;
            }
        }
    }

    void SharedMemoryLeaseTracker::release_peer_leases(NodeIdentifier const &peer_identifier) noexcept
    {
        if (is_node_identifier_empty(peer_identifier))
            return;

        std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
        for (auto lease_iterator = this->m_active_leases.begin(); lease_iterator != this->m_active_leases.end();)
        {
            auto peer_iterator = std::remove(lease_iterator->pending_peers.begin(), lease_iterator->pending_peers.end(), peer_identifier);
            lease_iterator->pending_peers.erase(peer_iterator, lease_iterator->pending_peers.end());
            if (lease_iterator->pending_peers.empty())
            {
                if ((this->m_last_written_source_identifier == lease_iterator->source_identifier) && (this->m_last_written_sequence == lease_iterator->sequence_number))
                {
                    this->m_last_written_source_identifier = NodeIdentifier{};
                    this->m_last_written_sequence = 0;
                    this->m_last_written_offset = 0;
                    this->m_last_written_total_size = 0;
                }
                lease_iterator = this->m_active_leases.erase(lease_iterator);
                continue;
            }
            ++lease_iterator;
        }
    }

    bool SharedMemoryLeaseTracker::has_active_lease(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        if (is_node_identifier_empty(source_identifier) || (sequence_number == 0))
            return false;

        std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
        for (auto const &lease : this->m_active_leases)
            if ((lease.source_identifier == source_identifier) && (lease.sequence_number == sequence_number) && !lease.pending_peers.empty())
                return true;
        return false;
    }

    bool SharedMemoryLeaseTracker::add_peer_lease(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier) noexcept
    {
        if (is_node_identifier_empty(source_identifier) || (sequence_number == 0) || is_node_identifier_empty(peer_identifier))
            return false;

        try
        {
            std::lock_guard<concurrency::Mutex> lease_lock(this->m_lease_mutex);
            for (SharedMemoryLease &active_lease : this->m_active_leases)
            {
                if ((active_lease.source_identifier == source_identifier) && (active_lease.sequence_number == sequence_number))
                {
                    if (std::find(active_lease.pending_peers.begin(), active_lease.pending_peers.end(), peer_identifier) == active_lease.pending_peers.end())
                        active_lease.pending_peers.push_back(peer_identifier);
                    return true;
                }
            }

            if ((this->m_last_written_source_identifier == source_identifier) && (this->m_last_written_sequence == sequence_number) && (this->m_last_written_total_size > 0))
            {
                auto const creation_time = std::chrono::steady_clock::now();
                this->m_active_leases.push_back({source_identifier, sequence_number, this->m_last_written_offset, this->m_last_written_total_size, {peer_identifier}, creation_time});
                return true;
            }
        }
        catch (...)
        {
            return false;
        }
        return false;
    }

    uint32_t SharedMemoryLeaseTracker::stale_lease_timeout() const noexcept
    {
        return this->m_stale_lease_timeout_milliseconds;
    }
} // namespace sss::communication
