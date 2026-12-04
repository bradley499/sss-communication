#pragma once

#include "mesh_core.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace sss::communication::core
{
    /**
     * @brief White-box test helper granting structured access to private MeshCore inspection methods.
     */
    class MeshCoreTestAccess
    {
    public:
        /**
         * @brief Snapshot of private arena utilization metrics from MeshCore.
         */
        using ArenaStatistics = MeshCore::ArenaStatistics;

        /**
         * @brief Query private arena utilization statistics on a MeshCore instance.
         * @param core Target MeshCore instance.
         * @returns Populated ArenaStatistics snapshot.
         */
        [[nodiscard]] static ArenaStatistics arena_statistics(MeshCore const &core) noexcept
        {
            return core.arena_statistics();
        }

        /**
         * @brief Query active leased buffer count tracked by MeshCore.
         * @param core Target MeshCore instance.
         * @returns Count of currently active leased buffers.
         */
        [[nodiscard]] static std::size_t active_leased_message_buffers(MeshCore const &core) noexcept
        {
            return core.active_leased_message_buffers();
        }

        /**
         * @brief Query whether a non-empty local node identifier is stored in MeshCore.
         * @param core Target MeshCore instance.
         * @returns True if local node identifier is non-zero.
         */
        [[nodiscard]] static bool has_local_node_identifier(MeshCore const &core) noexcept
        {
            return core.has_local_node_identifier();
        }

        /**
         * @brief Check whether an incomplete reassembly context exists for a sequence.
         * @param core Target MeshCore instance.
         * @param source_identifier Originating peer binary identifier.
         * @param sequence_number Logical sequence counter.
         * @returns True if an active context exists.
         */
        [[nodiscard]] static bool has_active_reassembly_context(MeshCore const &core, NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
        {
            return core.has_active_reassembly_context(source_identifier, sequence_number);
        }

        /**
         * @brief Query count of incomplete reassembly contexts currently tracked.
         * @param core Target MeshCore instance.
         * @returns Active reassembly context count.
         */
        [[nodiscard]] static std::size_t active_reassembly_context_count(MeshCore const &core) noexcept
        {
            return core.active_reassembly_context_count();
        }

        /**
         * @brief Query count of distinct sequences held in the strict continuation buffer.
         * @param core Target MeshCore instance.
         * @returns Pending strict sequence count.
         */
        [[nodiscard]] static std::size_t strict_pending_sequence_count(MeshCore const &core) noexcept
        {
            return core.strict_pending_sequence_count();
        }

        /**
         * @brief Query count of child stream buffers holding unconsumed partial wire bytes.
         * @param core Target MeshCore instance.
         * @returns Active stream buffer count.
         */
        [[nodiscard]] static std::size_t active_stream_buffers_count(MeshCore const &core) noexcept
        {
            return core.active_stream_buffers_count();
        }

        /**
         * @brief Inject one decoded chunk directly into reassembly for white-box verification.
         * @param core Target MeshCore instance.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter.
         * @param chunk_index Zero-based chunk index within the sequence.
         * @param total_chunks Total expected chunk count.
         * @param payload_data Pointer to chunk payload bytes.
         * @param payload_size Byte length of chunk payload.
         * @param subject Optional Chunk zero topic subject string view.
         * @param reliability_mode Transmission reliability mode.
         * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
         * @param stream_handle Associated stream transport handle.
         * @param[out] accepted True if chunk passed validation and entered reassembly.
         * @param current_time Current monotonic clock timestamp.
         * @param[out] assembled_subject_output Owned string populated with Chunk zero subject.
         * @param can_accept_completed True if a completed reliable message may assemble immediately.
         * @returns Optional leased AssembledMessageBuffer upon completion, or std::nullopt.
         */
        [[nodiscard]] static std::optional<AssembledMessageBuffer> process_chunk_direct(MeshCore &core, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, uint8_t const *payload_data, std::size_t const payload_size, std::optional<std::string_view> const subject, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, TransportHandle const stream_handle, bool &accepted, std::chrono::steady_clock::time_point const current_time, std::string &assembled_subject_output, bool const can_accept_completed = true)
        {
            return core.process_chunk_direct(source_identifier, sequence_number, chunk_index, total_chunks, payload_data, payload_size, subject, reliability_mode, timestamp_milliseconds, stream_handle, accepted, current_time, assembled_subject_output, can_accept_completed);
        }
    };
} // namespace sss::communication::core
