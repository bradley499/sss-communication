#pragma once

#include <sss/communication/communication.hpp>

#include "memory/memory_arena.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace sss::communication
{

    /**
     * @brief Functions responsible for partitioning message payloads into wire frames.
     */
    namespace message_slicer
    {
        /**
         * @brief Hard safety limit on total chunks allowed per logical message sequence (65,536 chunks).
         */
        constexpr uint32_t MAXIMUM_SLICER_CHUNKS_PER_SEQUENCE = 65536;

        /**
         * @brief Calculate the chunk payload size from the reliability mode and the arena slot size.
         * @param arena Memory arena reference to query slot size.
         * @param reliability_mode Reliability mode.
         * @returns Chunk payload size in bytes.
         */
        [[nodiscard]] std::size_t calculate_chunk_payload_size(MemoryArena const &arena, ReliabilityMode reliability_mode) noexcept;

        /**
         * @brief Calculate the initial chunk (chunk zero) payload size accounting for subject metadata.
         * @param arena Memory arena reference to query slot size.
         * @param subject Topic subject string.
         * @param reliability_mode Reliability mode.
         * @returns Initial chunk payload size in bytes.
         */
        [[nodiscard]] std::size_t calculate_initial_chunk_payload_size(MemoryArena const &arena, std::string_view subject, ReliabilityMode reliability_mode) noexcept;

        /**
         * @brief Calculate the total number of chunks required for a message payload.
         * @param arena Memory arena reference to query slot size.
         * @param subject Topic subject string.
         * @param payload_size Binary payload size in bytes.
         * @param reliability_mode Reliability mode.
         * @returns Total count of chunk frames.
         */
        [[nodiscard]] uint32_t calculate_total_chunks(MemoryArena const &arena, std::string_view subject, std::size_t payload_size, ReliabilityMode reliability_mode) noexcept;

        /**
         * @brief Slice a logical message payload into length-prefixed MessageDescriptors.
         * @param arena Memory arena reference for buffer slot allocations.
         * @param node_identifier_bytes Binary identifier of the sending local node.
         * @param subject Topic subject string.
         * @param payload_data Binary payload data pointer.
         * @param payload_size Binary payload size in bytes.
         * @param reliability_mode Reliability mode.
         * @param sequence_number Logical message sequence number.
         * @param origin_timestamp_milliseconds Origin creation timestamp in milliseconds for wire serialization.
         * @param local_creation_time Local arrival/creation timestamp point for local descriptor lifecycle.
         * @param descriptor_pool Optional pointer to descriptor object pool for preallocated recycling.
         * @returns Vector of allocated MessageDescriptors, or empty vector on allocation failure.
         */
        [[nodiscard]] std::vector<std::shared_ptr<MessageDescriptor>> slice(MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, std::string_view subject, uint8_t const *payload_data, std::size_t payload_size, ReliabilityMode reliability_mode, uint64_t sequence_number, int64_t origin_timestamp_milliseconds, std::chrono::steady_clock::time_point local_creation_time, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool = nullptr);

        /**
         * @brief Slice a logical message payload using identical origin and local creation timestamps.
         * @param arena Memory arena reference for buffer slot allocations.
         * @param node_identifier_bytes Binary identifier of the sending local node.
         * @param subject Topic subject string.
         * @param payload_data Binary payload data pointer.
         * @param payload_size Binary payload size in bytes.
         * @param reliability_mode Reliability mode.
         * @param sequence_number Logical message sequence number.
         * @param timestamp Creation timestamp.
         * @param descriptor_pool Optional pointer to descriptor object pool for preallocated recycling.
         * @returns Vector of allocated MessageDescriptors, or empty vector on allocation failure.
         */
        [[nodiscard]] std::vector<std::shared_ptr<MessageDescriptor>> slice(MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, std::string_view subject, uint8_t const *payload_data, std::size_t payload_size, ReliabilityMode reliability_mode, uint64_t sequence_number, std::chrono::steady_clock::time_point timestamp, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool = nullptr);

        /**
         * @brief Convenience overload accepting a std::vector payload.
         * @param arena Memory arena reference for buffer slot allocations.
         * @param node_identifier_bytes Binary identifier of the sending local node.
         * @param subject Topic subject string.
         * @param payload Payload byte vector.
         * @param reliability_mode Reliability mode.
         * @param sequence_number Logical message sequence number.
         * @param timestamp Creation timestamp.
         * @param descriptor_pool Optional pointer to descriptor object pool for preallocated recycling.
         * @returns Vector of allocated MessageDescriptors, or empty vector on allocation failure.
         */
        [[nodiscard]] std::vector<std::shared_ptr<MessageDescriptor>> slice(MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, std::string_view subject, std::vector<uint8_t> const &payload, ReliabilityMode reliability_mode, uint64_t sequence_number, std::chrono::steady_clock::time_point timestamp, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool = nullptr);
    } // namespace message_slicer
} // namespace sss::communication
