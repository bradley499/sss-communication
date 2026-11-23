#pragma once

#include <gtest/gtest.h>

#include <sss/communication/communication.hpp>

#include "communication/communication_manager.hpp"
#include "communication/configuration.hpp"
#include "communication_test_access.hpp"
#include "memory/arena_lifetime_state.hpp"
#include "memory/memory_arena.hpp"
#include "memory/multi_producer_multi_consumer_queue.hpp"
#include "memory/object_pool.hpp"
#include "memory/shared_memory_manager.hpp"
#include "memory/slot_descriptor.hpp"
#include "messaging/central_registry.hpp"
#include "messaging/inbound_message_pipeline.hpp"
#include "messaging/mesh_engine.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/mesh_routing_policy.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/message_slicer.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "messaging/reassembly_context_pool.hpp"
#include "messaging/reassembly_manager.hpp"
#include "messaging/relay_acknowledgment_coordinator.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "messaging/sequence_cache_key.hpp"
#include "messaging/sequence_cache_table.hpp"
#include "messaging/strict_sequence_buffer.hpp"
#include "transport/dropped_sequence_tracker.hpp"
#include "transport/endpoint_identifier.hpp"
#include "transport/inbound_stream_buffer.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/stream_frame_decoder.hpp"
#include "transport/transport_layer_security_certificate.hpp"
#include "utility/concurrency.hpp"
#include "utility/inline_node_identifier.hpp"
#include "utility/network_address_resolver.hpp"
#include "utility/node_identifier_utility.hpp"
#include "utility/null_mutex.hpp"
#include "utility/scheduled_event_manager.hpp"
#include "utility/universally_unique_identifier.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include "communication.pb.h"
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
 * @param heap_megabytes Maximum heap overflow capacity in megabytes.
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
    configuration_file << "known_peers:\n";
    for (auto const &peer_endpoint : known_peers)
    {
        configuration_file << "  - hostname: \"" << peer_endpoint.hostname() << "\"\n";
        configuration_file << "    port: " << peer_endpoint.port() << "\n";
    }
    configuration_file << "arena_size_bytes: " << (static_cast<uint64_t>(arena_megabytes) * 1024ULL * 1024ULL) << "\n";
    configuration_file << "buffer_size_bytes: " << buffer_size_bytes << "\n";
    configuration_file << "maximum_heap_overflow_bytes: " << (static_cast<uint64_t>(heap_megabytes) * 1024ULL * 1024ULL) << "\n";
    configuration_file << "maximum_message_size_bytes: " << (32ULL * 1024ULL * 1024ULL) << "\n";
    configuration_file << "maximum_outbound_queue_depth: " << outbound_queue_depth << "\n";
    configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
    configuration_file << "maximum_pending_packets_per_peer: 1024\n";
    configuration_file << "unreliable_reassembly_timeout_milliseconds: 50\n";
    configuration_file << "reliable_reassembly_timeout_milliseconds: 30000\n";
    configuration_file << "unreliable_stagnation_timeout_milliseconds: 100\n";
    configuration_file << "drop_stagnant_unreliable_on_peer_backpressure: true\n";
    configuration_file << "enable_ingress_saturation_drop: true\n";
    configuration_file << "ingress_saturation_drop_threshold: 0.80\n";
    configuration_file << "flow_control_resume_threshold: 0.70\n";
    configuration_file << "dropped_message_cache_size: 10000\n";
    configuration_file.close();

    return configuration_path;
}
