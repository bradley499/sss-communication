#pragma once

#include <gtest/gtest.h>

#include <sss/communication/communication.hpp>

#include "arena/arena_lifetime_state.hpp"
#include "arena/memory_arena.hpp"
#include "arena/object_pool.hpp"
#include "arena/slot_descriptor.hpp"
#include "common/circular_fifo_queue.hpp"
#include "common/configuration.hpp"
#include "common/message_descriptor.hpp"
#include "common/network_address_resolver.hpp"
#include "common/scheduled_event_manager.hpp"
#include "common/shared_memory_signal_packet.hpp"
#include "common/universally_unique_identifier.hpp"
#include "communication_test_access.hpp"
#include "context/native_mesh_core.hpp"
#include "context/transport_services.hpp"
#include "framing/inbound_stream_buffer.hpp"
#include "framing/stream_frame_decoder.hpp"
#include "framing/variable_length_integer_codec.hpp"
#include "mesh/active_sequence_store.hpp"
#include "mesh/mesh_engine.hpp"
#include "mesh/mesh_router.hpp"
#include "mesh/mesh_session_manager.hpp"
#include "mesh/peer_transmitter.hpp"
#include "mesh_core.hpp"
#include "network/network_reactor.hpp"
#include "network/peer_sequence_drop_observer.hpp"
#include "network/peer_session.hpp"
#include "network/peer_table.hpp"
#include "network/transport_layer_security_certificate.hpp"
#include "reassembly/reassembly_manager.hpp"
#include "reassembly/sequence_cache_table.hpp"
#include "reassembly/strict_sequence_buffer.hpp"
#include "runtime/communication_manager.hpp"
#include "shared_memory/shared_memory_manager.hpp"
#include "shared_memory/shared_memory_signal_channel.hpp"

#include <libwebsockets.h>

#include <chrono>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <limits>
#include <sys/file.h>
#include <sys/mman.h>
#include <thread>
#include <vector>

using namespace sss::communication;
using namespace sss::communication::core;

/**
 * @brief Shared test node identifier constant.
 */
inline constexpr NodeIdentifier test_node_identifier = {0xf4, 0x7a, 0xc1, 0x0b, 0x58, 0xcc, 0x43, 0x72, 0xa5, 0x67, 0x0e, 0x02, 0xb2, 0xc3, 0xd4, 0x79};

/**
 * @brief Alias to shared test node identifier constant.
 */
inline constexpr NodeIdentifier const &test_uuid = test_node_identifier;

/**
 * @brief Write a YAML configuration file in the temporary test directory.
 * @param filename Name of the YAML file to write.
 * @param port Listening port number.
 * @param arena_megabytes Memory arena capacity in megabytes.
 * @param buffer_size_bytes Single slot buffer capacity in bytes.
 * @param heap_megabytes Maximum heap overflow capacity in bytes.
 * @param outbound_queue_depth Maximum outbound queue depth.
 * @param known_peers Optional list of known peer endpoints.
 * @returns Path to the generated YAML configuration file.
 */
inline std::filesystem::path create_test_configuration(std::string const &filename, uint16_t const port, uint32_t const arena_megabytes = 64, uint32_t const buffer_size_bytes = 65536, uint32_t const heap_megabytes = 128, uint32_t const outbound_queue_depth = 4096, std::vector<PeerEndpoint> const &known_peers = {})
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_path = (temporary_directory / filename);

    std::ofstream configuration_file(configuration_path);
    configuration_file << "listen_port: " << port << "\n";
    configuration_file << "listen_address: \"0.0.0.0\"\n";
    if (known_peers.empty())
    {
        configuration_file << "known_peers: []\n";
    }
    else
    {
        configuration_file << "known_peers:\n";
        for (PeerEndpoint const &peer_endpoint : known_peers)
        {
            configuration_file << "  - hostname: \"" << peer_endpoint.hostname() << "\"\n";
            configuration_file << "    port: " << peer_endpoint.port() << "\n";
        }
    }
    configuration_file << "unknown_peers:\n";
    configuration_file << "  allowed: true\n";
    configuration_file << "tuning:\n";
    configuration_file << "  arena_size_bytes: " << (static_cast<uint64_t>(arena_megabytes) * 1024ULL * 1024ULL) << "\n";
    configuration_file << "  buffer_size_bytes: " << buffer_size_bytes << "\n";
    configuration_file << "  maximum_heap_overflow_bytes: " << (static_cast<uint64_t>(heap_megabytes) * 1024ULL * 1024ULL) << "\n";
    configuration_file << "  maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
    configuration_file << "  maximum_outbound_queue_depth: " << outbound_queue_depth << "\n";
    configuration_file << "  maximum_orphaned_packets_per_peer: 64\n";
    configuration_file << "  maximum_pending_packets_per_peer: 1024\n";
    configuration_file << "  unreliable_reassembly_timeout_milliseconds: 50\n";
    configuration_file << "  reliable_reassembly_timeout_milliseconds: 30000\n";
    configuration_file << "  unreliable_stagnation_timeout_milliseconds: 100\n";
    configuration_file << "  drop_stagnant_unreliable_on_peer_backpressure: true\n";
    configuration_file << "  dropped_message_cache_size: 10000\n";
    configuration_file.close();

    return configuration_path;
}

/**
 * @brief Create a standalone native MessageDescriptor with mock framing metadata for unit tests.
 * @param wire_length Total wire byte length.
 * @param varint_length Leading varint prefix byte length.
 * @param frame_payload_length Serialized frame payload byte length.
 * @param sequence_number Logical sequence counter.
 * @param chunk_index Zero-based chunk index.
 * @param total_chunks Total chunk count in sequence.
 * @param reliability_mode Transmission reliability mode.
 * @param creation_time Monotonic descriptor creation timestamp.
 * @param is_terminal_chunk Terminal chunk indicator.
 * @param subject Topic subject string.
 * @param source_node_identifier Originating node identifier.
 * @returns Shared pointer to initialized MessageDescriptor.
 */
[[nodiscard]] inline std::shared_ptr<MessageDescriptor> make_test_descriptor(std::size_t const wire_length, std::size_t const varint_length, std::size_t const frame_payload_length, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier)
{
    (void)frame_payload_length;
    core::LeasedBuffer leased_buffer;
    return std::make_shared<MessageDescriptor>(std::move(leased_buffer), 0U, wire_length, varint_length, nullptr, sequence_number, chunk_index, total_chunks, reliability_mode, creation_time, is_terminal_chunk, subject, source_node_identifier);
}
