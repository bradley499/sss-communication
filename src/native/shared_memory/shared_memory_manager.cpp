#include "shared_memory/shared_memory_manager.hpp"
#include "core_types.hpp"
#include "hash_utility.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <sstream>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief 64-bit magic header signature identifying valid SSS shared memory rings ("SSS_SHM1").
         */
        constexpr uint64_t SHARED_MEMORY_MAGIC_SIGNATURE = 0x5353535F53484D31ULL; // "SSS_SHM1"

        /**
         * @brief POSIX permission mode flags for owner read and write access.
         */
        constexpr mode_t POSIX_SHARED_MEMORY_PERMISSIONS = (S_IRUSR | S_IWUSR);

        /**
         * @brief 64-byte block alignment mask boundary.
         */
        constexpr uint64_t SHARED_MEMORY_BLOCK_ALIGNMENT = 64;

        /**
         * @brief Number of hexadecimal output characters needed to represent a single byte.
         */
        constexpr int HEX_CHARACTERS_PER_BYTE = 2;

        /**
         * @brief Maximum number of attempts allowed to remap and read remote shared memory.
         */
        constexpr uint32_t MAXIMUM_REMOTE_MAPPING_ATTEMPTS = 2;
    } // namespace

    std::size_t SharedMemoryManager::NodeIdentifierHash::operator()(NodeIdentifier const &identifier) const noexcept
    {
        uint64_t high_word = 0;
        uint64_t low_word = 0;
        std::memcpy(&high_word, identifier.data(), sizeof(uint64_t));
        std::memcpy(&low_word, (identifier.data() + sizeof(uint64_t)), sizeof(uint64_t));
        std::size_t hash_seed = static_cast<std::size_t>(high_word);
        core::hash_utility::hash_combine(hash_seed, static_cast<std::size_t>(low_word));
        return hash_seed;
    }

    std::string SharedMemoryManager::to_hex_string(NodeIdentifier const &identifier)
    {
        std::ostringstream output_stream;
        output_stream << std::hex << std::setfill('0');
        for (uint8_t const current_byte : identifier)
            output_stream << std::setw(HEX_CHARACTERS_PER_BYTE) << static_cast<unsigned int>(current_byte);
        return output_stream.str();
    }

    uint64_t SharedMemoryManager::compute_checksum(uint8_t const *data, std::size_t const length) noexcept
    {
        if ((data == nullptr) || (length == 0))
            return SHARED_MEMORY_CHECKSUM_SEED;

        uint64_t checksum_accumulator = SHARED_MEMORY_CHECKSUM_SEED;
        std::size_t const word_count = (length / sizeof(uint64_t));
        for (std::size_t word_index = 0; word_index < word_count; ++word_index)
        {
            uint64_t word_value = 0;
            std::memcpy(&word_value, (data + (word_index * sizeof(uint64_t))), sizeof(uint64_t));
            checksum_accumulator += (word_value ^ (word_index + 1));
        }
        std::size_t const remainder = (length % sizeof(uint64_t));
        if (remainder > 0)
        {
            uint64_t tail_word = 0;
            std::memcpy(&tail_word, (data + (word_count * sizeof(uint64_t))), remainder);
            checksum_accumulator += tail_word;
        }
        return checksum_accumulator;
    }

    uint64_t SharedMemoryManager::copy_and_compute_checksum(uint8_t *destination, uint8_t const *source, std::size_t const length) noexcept
    {
        if ((destination == nullptr) || (source == nullptr) || (length == 0))
            return SHARED_MEMORY_CHECKSUM_SEED;

        uint64_t checksum_accumulator = SHARED_MEMORY_CHECKSUM_SEED;
        std::size_t const word_count = (length / sizeof(uint64_t));

        for (std::size_t word_index = 0; word_index < word_count; ++word_index)
        {
            uint64_t word_value = 0;
            std::memcpy(&word_value, (source + (word_index * sizeof(uint64_t))), sizeof(uint64_t));
            std::memcpy((destination + (word_index * sizeof(uint64_t))), &word_value, sizeof(uint64_t));
            checksum_accumulator += (word_value ^ (word_index + 1));
        }

        std::size_t const remainder = (length % sizeof(uint64_t));
        if (remainder > 0)
        {
            uint8_t const *source_remainder = (source + (word_count * sizeof(uint64_t)));
            uint8_t *destination_remainder = (destination + (word_count * sizeof(uint64_t)));
            std::memcpy(destination_remainder, source_remainder, remainder);

            uint64_t tail_word = 0;
            std::memcpy(&tail_word, source_remainder, remainder);
            checksum_accumulator += tail_word;
        }

        return checksum_accumulator;
    }

    void SharedMemoryManager::cleanup_orphaned_segments() noexcept
    {
        try
        {
            std::error_code error_code;
            std::filesystem::path const shared_memory_directory("/dev/shm");
            if (!std::filesystem::exists(shared_memory_directory, error_code))
                return;

            std::filesystem::directory_iterator directory_iterator(shared_memory_directory, std::filesystem::directory_options::skip_permission_denied, error_code);

            while (!error_code && (directory_iterator != std::filesystem::directory_iterator()))
            {
                std::string const filename = directory_iterator->path().filename().string();
                if ((filename.rfind("sss_", 0) == 0) && (filename.size() == 40) && (filename.rfind(".shm") == 36))
                {
                    bool is_valid_hexadecimal_identifier = true;
                    for (std::size_t character_index = 4; character_index < 36; ++character_index)
                    {
                        char const current_character = filename[character_index];
                        if (!std::isxdigit(static_cast<unsigned char>(current_character)))
                        {
                            is_valid_hexadecimal_identifier = false;
                            break;
                        }
                    }

                    if (is_valid_hexadecimal_identifier)
                    {
                        std::string const posix_shared_memory_name = ("/" + filename);
                        int const test_file_descriptor = shm_open(posix_shared_memory_name.c_str(), O_RDWR, POSIX_SHARED_MEMORY_PERMISSIONS);
                        if (test_file_descriptor >= 0)
                        {
                            if (flock(test_file_descriptor, LOCK_EX | LOCK_NB) == 0)
                            {
                                shm_unlink(posix_shared_memory_name.c_str());
                                flock(test_file_descriptor, LOCK_UN);
                            }
                            close(test_file_descriptor);
                        }
                    }
                }

                directory_iterator.increment(error_code);
                if (error_code)
                    error_code.clear();
            }
        }
        catch (...)
        {
            // Suppress filesystem exceptions during cleanup to preserve noexcept guarantee
        }
    }

    SharedMemoryManager::SharedMemoryManager(uint32_t const stale_lease_timeout_milliseconds)
        : m_capacity(0),
          m_shared_memory_name(),
          m_local_file_descriptor(-1),
          m_local_base(nullptr),
          m_write_offset(0),
          m_remote_mappings(),
          m_active_leases(),
          m_last_written_source_identifier(),
          m_last_written_sequence(0),
          m_last_written_offset(0),
          m_last_written_total_size(0),
          m_stale_lease_timeout_milliseconds(stale_lease_timeout_milliseconds)
    {
    }

    SharedMemoryManager::SharedMemoryManager(NodeIdentifier const &local_node_identifier, uint64_t capacity, uint32_t stale_lease_timeout_milliseconds)
        : m_capacity(capacity),
          m_shared_memory_name((core::is_node_identifier_empty(local_node_identifier) ? std::string{} : ("/sss_" + to_hex_string(local_node_identifier) + ".shm"))),
          m_local_file_descriptor(-1),
          m_local_base(nullptr),
          m_write_offset(0),
          m_remote_mappings(),
          m_active_leases(),
          m_last_written_source_identifier(),
          m_last_written_sequence(0),
          m_last_written_offset(0),
          m_last_written_total_size(0),
          m_stale_lease_timeout_milliseconds(stale_lease_timeout_milliseconds)
    {
        cleanup_orphaned_segments();

        if ((this->m_capacity >= sizeof(SharedMemoryBlockHeader)) && !core::is_node_identifier_empty(local_node_identifier))
        {
            this->m_local_file_descriptor = shm_open(this->m_shared_memory_name.c_str(), O_RDWR | O_CREAT, POSIX_SHARED_MEMORY_PERMISSIONS);
            if (this->m_local_file_descriptor >= 0)
            {
                // Acquire exclusive advisory lock so other processes know this segment is active
                if (flock(this->m_local_file_descriptor, LOCK_EX | LOCK_NB) != 0)
                {
                    close(this->m_local_file_descriptor);
                    this->m_local_file_descriptor = -1;
                    return;
                }

                fchmod(this->m_local_file_descriptor, POSIX_SHARED_MEMORY_PERMISSIONS);

                bool allocation_successful = (ftruncate(this->m_local_file_descriptor, static_cast<off_t>(this->m_capacity)) == 0);
                if (allocation_successful)
                {
                    int const fallocate_result = posix_fallocate(this->m_local_file_descriptor, 0, static_cast<off_t>(this->m_capacity));
                    if ((fallocate_result != 0) && (fallocate_result != EOPNOTSUPP) && (fallocate_result != EINVAL) && (fallocate_result != ENOSYS))
                        allocation_successful = false;
                }

                if (allocation_successful)
                {
                    void *mapped_pointer = mmap(nullptr, this->m_capacity, PROT_READ | PROT_WRITE, MAP_SHARED, this->m_local_file_descriptor, 0);
                    if (mapped_pointer != MAP_FAILED)
                        this->m_local_base = static_cast<uint8_t *>(mapped_pointer);
                }
                if (this->m_local_base == nullptr)
                {
                    if (!this->m_shared_memory_name.empty())
                        shm_unlink(this->m_shared_memory_name.c_str());
                    flock(this->m_local_file_descriptor, LOCK_UN);
                    close(this->m_local_file_descriptor);
                    this->m_local_file_descriptor = -1;
                }
            }
        }
    }

    SharedMemoryManager::~SharedMemoryManager()
    {
        if (this->m_local_base != nullptr)
        {
            munmap(this->m_local_base, this->m_capacity);
            this->m_local_base = nullptr;
        }

        if (this->m_local_file_descriptor >= 0)
        {
            if (!this->m_shared_memory_name.empty())
                shm_unlink(this->m_shared_memory_name.c_str());
            flock(this->m_local_file_descriptor, LOCK_UN);
            close(this->m_local_file_descriptor);
            this->m_local_file_descriptor = -1;
        }

        this->m_remote_mappings.clear();
    }

    bool SharedMemoryManager::is_valid() const noexcept
    {
        return ((this->m_local_base != nullptr) && (this->m_local_file_descriptor >= 0));
    }

    uint64_t SharedMemoryManager::capacity() const noexcept
    {
        return this->m_capacity;
    }

    std::string const &SharedMemoryManager::shared_memory_name() const noexcept
    {
        return this->m_shared_memory_name;
    }

    std::optional<uint64_t> SharedMemoryManager::write_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint8_t const *data, std::size_t const size, std::vector<NodeIdentifier> const &target_peers, std::chrono::steady_clock::time_point const creation_time)
    {
        if (!this->is_valid() || core::is_node_identifier_empty(source_identifier) || (sequence_number == 0) || ((size > 0) && (data == nullptr)) || (size > this->m_capacity))
            return std::nullopt;

        if ((this->m_capacity < sizeof(SharedMemoryBlockHeader)) || (size > (this->m_capacity - sizeof(SharedMemoryBlockHeader))))
            return std::nullopt;

        uint64_t const unaligned_needed = (sizeof(SharedMemoryBlockHeader) + size);
        if (unaligned_needed > (UINT64_MAX - (SHARED_MEMORY_BLOCK_ALIGNMENT - 1)))
            return std::nullopt;

        uint64_t const total_needed = ((unaligned_needed + (SHARED_MEMORY_BLOCK_ALIGNMENT - 1)) & (~(SHARED_MEMORY_BLOCK_ALIGNMENT - 1)));
        if (total_needed > this->m_capacity)
            return std::nullopt;

        this->evict_stale_leases(creation_time);

        uint64_t candidate_offset = this->m_write_offset;

        if ((candidate_offset > this->m_capacity) || (total_needed > (this->m_capacity - candidate_offset)))
        {
            // Wrap around: verify start of buffer is free of active unread leases
            if (!this->is_range_free(0, total_needed))
                return std::nullopt; // Backpressure: unread data cannot be overwritten
            candidate_offset = 0;
        }
        else
        {
            // Verify current position is free of active unread leases
            if (!this->is_range_free(candidate_offset, total_needed))
                return std::nullopt; // Backpressure: unread data cannot be overwritten
        }

        uint64_t const block_offset = candidate_offset;

        // Copy payload and compute checksum in a single memory pass
        uint8_t *payload_destination = (this->m_local_base + block_offset + sizeof(SharedMemoryBlockHeader));
        uint64_t const payload_checksum = copy_and_compute_checksum(payload_destination, data, size);

        // Fill header
        auto *block_header = reinterpret_cast<SharedMemoryBlockHeader *>((this->m_local_base + block_offset));
        block_header->magic = SHARED_MEMORY_MAGIC_SIGNATURE;
        block_header->sequence_number = sequence_number;
        block_header->payload_size = size;
        block_header->checksum = payload_checksum;

        // Ensure written memory is visible before returning offset
        std::atomic_thread_fence(std::memory_order_release);

        if (!this->record_written_block(source_identifier, sequence_number, block_offset, total_needed, target_peers, creation_time))
        {
            block_header->magic = 0;
            block_header->sequence_number = 0;
            std::atomic_thread_fence(std::memory_order_release);
            return std::nullopt;
        }

        this->m_write_offset = (block_offset + total_needed);
        return block_offset;
    }

    void SharedMemoryManager::clear_last_written_tracking() noexcept
    {
        this->m_last_written_source_identifier = NodeIdentifier{};
        this->m_last_written_sequence = 0;
        this->m_last_written_offset = 0;
        this->m_last_written_total_size = 0;
    }

    bool SharedMemoryManager::is_range_free(uint64_t const start, uint64_t const needed) const noexcept
    {
        if (needed == 0)
            return true;
        if (start > (std::numeric_limits<uint64_t>::max() - needed))
            return false;
        uint64_t const end = (start + needed);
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

    void SharedMemoryManager::evict_stale_leases(std::chrono::steady_clock::time_point const current_time) noexcept
    {
        this->evict_expired_leases(current_time, std::chrono::milliseconds(this->m_stale_lease_timeout_milliseconds));
    }

    bool SharedMemoryManager::record_written_block(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint64_t const offset, uint64_t const total_size, std::vector<NodeIdentifier> const &target_peers, std::chrono::steady_clock::time_point const creation_time)
    {
        if (core::is_node_identifier_empty(source_identifier) || (sequence_number == 0) || (total_size == 0) || (offset > (std::numeric_limits<uint64_t>::max() - total_size)))
            return false;

        if (!target_peers.empty())
        {
            try
            {
                std::vector<NodeIdentifier> sanitized_peers;
                sanitized_peers.reserve(target_peers.size());
                for (auto const &peer : target_peers)
                    if (!core::is_node_identifier_empty(peer) && (std::find(sanitized_peers.begin(), sanitized_peers.end(), peer) == sanitized_peers.end()))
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

    uint32_t SharedMemoryManager::stale_lease_timeout() const noexcept
    {
        return this->m_stale_lease_timeout_milliseconds;
    }

    void SharedMemoryManager::acknowledge_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier)
    {
        if (core::is_node_identifier_empty(source_identifier) || (sequence_number == 0) || core::is_node_identifier_empty(peer_identifier))
            return;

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
                            this->clear_last_written_tracking();
                        this->m_active_leases.erase(lease_iterator);
                    }
                    return;
                }
            }
        }
    }

    std::optional<uint64_t> SharedMemoryManager::rollback_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint64_t &write_offset) noexcept
    {
        if (core::is_node_identifier_empty(source_identifier) || (sequence_number == 0))
            return std::nullopt;

        if ((this->m_last_written_source_identifier == source_identifier) && (this->m_last_written_sequence == sequence_number))
        {
            uint64_t const rolled_back_offset = this->m_last_written_offset;
            if (write_offset == (this->m_last_written_offset + this->m_last_written_total_size))
                write_offset = this->m_last_written_offset;
            this->clear_last_written_tracking();

            for (auto lease_iterator = this->m_active_leases.rbegin(); lease_iterator != this->m_active_leases.rend(); ++lease_iterator)
            {
                if ((lease_iterator->source_identifier == source_identifier) && (lease_iterator->sequence_number == sequence_number))
                {
                    this->m_active_leases.erase(std::next(lease_iterator).base());
                    break;
                }
            }
            return rolled_back_offset;
        }

        for (auto lease_iterator = this->m_active_leases.rbegin(); lease_iterator != this->m_active_leases.rend(); ++lease_iterator)
        {
            if ((lease_iterator->source_identifier == source_identifier) && (lease_iterator->sequence_number == sequence_number))
            {
                uint64_t const rolled_back_offset = lease_iterator->offset;
                if (write_offset == (lease_iterator->offset + lease_iterator->total_size))
                    write_offset = lease_iterator->offset;
                this->m_active_leases.erase(std::next(lease_iterator).base());
                return rolled_back_offset;
            }
        }

        return std::nullopt;
    }

    void SharedMemoryManager::rollback_payload(NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        std::optional<uint64_t> const rolled_back_offset = this->rollback_payload(source_identifier, sequence_number, this->m_write_offset);
        if (rolled_back_offset.has_value() && (this->m_local_base != nullptr) && (rolled_back_offset.value() < this->m_capacity) && (sizeof(SharedMemoryBlockHeader) <= (this->m_capacity - rolled_back_offset.value())))
        {
            auto *const block_header = reinterpret_cast<SharedMemoryBlockHeader *>((this->m_local_base + rolled_back_offset.value()));
            block_header->magic = 0;
            block_header->sequence_number = 0;
            std::atomic_thread_fence(std::memory_order_release);
        }
    }

    void SharedMemoryManager::release_peer_leases(NodeIdentifier const &peer_identifier) noexcept
    {
        if (!core::is_node_identifier_empty(peer_identifier))
        {
            for (auto lease_iterator = this->m_active_leases.begin(); lease_iterator != this->m_active_leases.end();)
            {
                auto peer_iterator = std::remove(lease_iterator->pending_peers.begin(), lease_iterator->pending_peers.end(), peer_identifier);
                lease_iterator->pending_peers.erase(peer_iterator, lease_iterator->pending_peers.end());
                if (lease_iterator->pending_peers.empty())
                {
                    if ((this->m_last_written_source_identifier == lease_iterator->source_identifier) && (this->m_last_written_sequence == lease_iterator->sequence_number))
                        this->clear_last_written_tracking();
                    lease_iterator = this->m_active_leases.erase(lease_iterator);
                    continue;
                }
                ++lease_iterator;
            }
        }
        this->remove_peer_mapping(peer_identifier);
    }

    void SharedMemoryManager::evict_expired_leases(std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const maximum_lease_duration) noexcept
    {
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
                    this->clear_last_written_tracking();
                lease_iterator = this->m_active_leases.erase(lease_iterator);
            }
            else
            {
                ++lease_iterator;
            }
        }
    }

    bool SharedMemoryManager::has_active_lease(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        if (core::is_node_identifier_empty(source_identifier) || (sequence_number == 0))
            return false;

        for (SharedMemoryLease const &lease : this->m_active_leases)
            if ((lease.source_identifier == source_identifier) && (lease.sequence_number == sequence_number) && !lease.pending_peers.empty())
                return true;
        return false;
    }

    bool SharedMemoryManager::add_peer_lease(NodeIdentifier const &source_identifier, uint64_t const sequence_number, NodeIdentifier const &peer_identifier) noexcept
    {
        if (core::is_node_identifier_empty(source_identifier) || (sequence_number == 0) || core::is_node_identifier_empty(peer_identifier))
            return false;

        try
        {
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

    std::shared_ptr<uint8_t const[]> SharedMemoryManager::acquire_payload_reference(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint64_t offset, uint64_t length)
    {
        if (core::is_node_identifier_empty(source_identifier) || (sequence_number == 0))
            return nullptr;

        std::string const hexadecimal_identifier = to_hex_string(source_identifier);
        std::string const peer_shared_memory_name = ("/sss_" + hexadecimal_identifier + ".shm");

        for (uint32_t attempt_index = 0; attempt_index < MAXIMUM_REMOTE_MAPPING_ATTEMPTS; ++attempt_index)
        {
            RemoteMapping remote_mapping{nullptr, nullptr, 0, 0};

            {
                auto mapping_iterator = this->m_remote_mappings.find(source_identifier);

                if ((attempt_index > 0) && (mapping_iterator != this->m_remote_mappings.end()))
                {
                    // Check if inode changed on disk after failed attempt
                    std::string const filesystem_path = ("/dev/shm" + peer_shared_memory_name);
                    struct stat current_file_status{};
                    if ((stat(filesystem_path.c_str(), &current_file_status) != 0) || (current_file_status.st_size <= 0) || (current_file_status.st_ino != mapping_iterator->second.inode_number))
                    {
                        this->m_remote_mappings.erase(mapping_iterator);
                        mapping_iterator = this->m_remote_mappings.end();
                    }
                    else
                    {
                        // File did not change on disk, payload was genuinely invalid
                        return nullptr;
                    }
                }

                if (mapping_iterator == this->m_remote_mappings.end())
                {
                    int const peer_file_descriptor = shm_open(peer_shared_memory_name.c_str(), O_RDONLY, POSIX_SHARED_MEMORY_PERMISSIONS);
                    if (peer_file_descriptor < 0)
                        return nullptr;

                    struct stat file_status{};
                    if ((fstat(peer_file_descriptor, &file_status) != 0) || (file_status.st_size <= 0))
                    {
                        close(peer_file_descriptor);
                        return nullptr;
                    }
                    std::size_t const peer_size = static_cast<std::size_t>(file_status.st_size);

                    void *peer_pointer = mmap(nullptr, peer_size, PROT_READ, MAP_SHARED, peer_file_descriptor, 0);
                    close(peer_file_descriptor);

                    if (peer_pointer == MAP_FAILED)
                        return nullptr;

                    auto unmap_deleter = [peer_size](void *pointer)
                    {
                        if ((pointer != nullptr) && (peer_size > 0))
                            munmap(pointer, peer_size);
                    };
                    std::shared_ptr<void> mapping_handle(peer_pointer, unmap_deleter);

                    remote_mapping = {mapping_handle, peer_pointer, peer_size, file_status.st_ino};
                    this->m_remote_mappings.insert_or_assign(source_identifier, remote_mapping);
                }
                else
                {
                    remote_mapping = mapping_iterator->second;
                }
            }

            if ((remote_mapping.base_pointer == nullptr) || ((offset % alignof(SharedMemoryBlockHeader)) != 0) || (offset >= remote_mapping.size) || (sizeof(SharedMemoryBlockHeader) > (remote_mapping.size - offset)) || (length > ((remote_mapping.size - offset) - sizeof(SharedMemoryBlockHeader))))
            {
                if (attempt_index == 0)
                    continue;
                return nullptr;
            }

            // Acquire barrier to synchronize memory access
            std::atomic_thread_fence(std::memory_order_acquire);

            auto const *block_header = reinterpret_cast<SharedMemoryBlockHeader const *>((static_cast<uint8_t const *>(remote_mapping.base_pointer) + offset));

            if ((block_header->magic != SHARED_MEMORY_MAGIC_SIGNATURE) || (block_header->sequence_number != sequence_number) || (block_header->payload_size != length))
            {
                if (attempt_index == 0)
                    continue;
                return nullptr;
            }

            uint8_t const *source_bytes = (static_cast<uint8_t const *>(remote_mapping.base_pointer) + offset + sizeof(SharedMemoryBlockHeader));

            auto copied_bytes = std::shared_ptr<uint8_t[]>(new (std::nothrow) uint8_t[length]);
            if (copied_bytes == nullptr)
                return nullptr;

            if (length > 0)
                std::memcpy(copied_bytes.get(), source_bytes, length);

            if (compute_checksum(copied_bytes.get(), length) != block_header->checksum)
            {
                if (attempt_index == 0)
                    continue;
                return nullptr;
            }

            return copied_bytes;
        }

        return nullptr;
    }

    void SharedMemoryManager::remove_peer_mapping(NodeIdentifier const &source_identifier) noexcept
    {
        if (core::is_node_identifier_empty(source_identifier))
            return;

        this->m_remote_mappings.erase(source_identifier);
    }
} // namespace sss::communication
