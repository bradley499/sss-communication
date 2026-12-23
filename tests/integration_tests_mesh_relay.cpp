/**
 * @file integration_tests_mesh_relay.cpp
 * @brief Integration tests for multi-chunk WebTransport to shared memory mesh relay.
 */

#include <gtest/gtest.h>

#include <sss/communication/communication.hpp>

#include "communication_test_access.hpp"
#include "runtime/communication_manager.hpp"

#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <numeric>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace sss::communication;
using namespace sss::communication::core;

namespace
{
    /**
     * @brief Create a read-only string view referencing the payload bytes of an inbound message.
     * @param inbound_message Inbound message containing payload memory.
     * @returns String view over payload bytes or empty view if payload is absent.
     */
    inline std::string_view payload_view(Message const &inbound_message) noexcept
    {
        if (!inbound_message.payload || (inbound_message.payload_size == 0))
            return {};
        return {reinterpret_cast<char const *>(inbound_message.payload.get()), inbound_message.payload_size};
    }

    /**
     * @brief Create a temporary configuration file for a test communication node.
     * @param configuration_name Base name for the generated YAML file.
     * @param listen_port UDP listen port for WebTransport.
     * @param known_peer_addresses List of bootstrap peer addresses.
     * @param arena_size_megabytes Memory arena capacity in megabytes.
     * @param maximum_heap_overflow_megabytes Heap overflow limit in megabytes.
     * @param unreliable_reassembly_timeout_milliseconds Timeout for unreliable chunk reassembly.
     * @param buffer_size_bytes Maximum wire chunk size in bytes.
     * @param queue_depth Maximum pending packets per peer.
     * @param prefer_shared_memory Flag indicating whether local shared memory is preferred.
     * @returns Path to the generated YAML configuration file.
     */
    std::filesystem::path create_node_config(std::string const &configuration_name, uint16_t const listen_port, std::vector<std::string> const &known_peer_addresses, uint32_t const arena_size_megabytes = 64, uint32_t const maximum_heap_overflow_megabytes = 128, uint32_t const unreliable_reassembly_timeout_milliseconds = 5000, uint32_t const buffer_size_bytes = 4096, uint32_t const queue_depth = 65536, bool const prefer_shared_memory = false)
    {
        std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_it_mesh_relay_configs");
        std::filesystem::create_directories(temporary_directory);
        std::filesystem::path const configuration_file_path = (temporary_directory / (configuration_name + ".yaml"));

        std::ofstream configuration_output_stream(configuration_file_path);
        configuration_output_stream << "listen_port: " << listen_port << "\n";
        configuration_output_stream << "listen_address: \"0.0.0.0\"\n";
        if (known_peer_addresses.empty())
        {
            configuration_output_stream << "known_peers: []\n";
        }
        else
        {
            configuration_output_stream << "known_peers:\n";
            for (auto const &peer_address : known_peer_addresses)
                configuration_output_stream << "  - \"" << peer_address << "\"\n";
        }
        configuration_output_stream << "unknown_peers:\n";
        configuration_output_stream << "  allowed: true\n";
        configuration_output_stream << "prefer_shared_memory: " << (prefer_shared_memory ? "true" : "false") << "\n";
        configuration_output_stream << "tuning:\n";
        configuration_output_stream << "  arena_size_bytes: " << (static_cast<uint64_t>(arena_size_megabytes) * 1024 * 1024) << "\n";
        configuration_output_stream << "  buffer_size_bytes: " << buffer_size_bytes << "\n";
        configuration_output_stream << "  maximum_heap_overflow_bytes: " << (static_cast<uint64_t>(maximum_heap_overflow_megabytes) * 1024 * 1024) << "\n";
        configuration_output_stream << "  maximum_message_size_bytes: " << (32ULL * 1024 * 1024) << "\n";
        configuration_output_stream << "  maximum_outbound_queue_depth: " << (queue_depth * 2) << "\n";
        configuration_output_stream << "  maximum_orphaned_packets_per_peer: 64\n";
        configuration_output_stream << "  maximum_pending_packets_per_peer: " << queue_depth << "\n";
        configuration_output_stream << "  unreliable_reassembly_timeout_milliseconds: " << unreliable_reassembly_timeout_milliseconds << "\n";
        configuration_output_stream << "  reliable_reassembly_timeout_milliseconds: 30000\n";
        configuration_output_stream << "  unreliable_stagnation_timeout_milliseconds: 100\n";
        configuration_output_stream << "  drop_stagnant_unreliable_on_peer_backpressure: true\n";
        configuration_output_stream << "  dropped_message_cache_size: 10000\n";
        configuration_output_stream.close();

        return configuration_file_path;
    }

    /**
     * @brief Process events for all provided nodes in a stepped sequence.
     * @param nodes Collection of communication managers to process.
     * @param passes Number of iterations per step.
     * @param timeout_milliseconds Maximum event wait duration per node in milliseconds.
     */
    void step_nodes(std::vector<CommunicationManager *> const &nodes, std::size_t const passes = 50, uint32_t const timeout_milliseconds = 1)
    {
        for (std::size_t pass_index = 0; pass_index < passes; ++pass_index)
        {
            for (auto *node : nodes)
                if (node != nullptr)
                    node->process(timeout_milliseconds);
        }
    }
} // namespace

// ============================================================================
// Multi-Chunk WebTransport to Shared Memory Mesh Relay Integration Tests
// ============================================================================

/**
 * @brief Integration test verifying end-to-end multi-chunk WebTransport wire relay to shared memory.
 *
 * Topology:
 * - Node 1 (Source): WebTransport only (prefer_shared_memory = false).
 *   Connected exclusively to intermediate Node 2.
 * - Node 2 (Relay): WebTransport wire peer to Node 1, co-located shared memory peer to Node 3.
 *   Configured with prefer_shared_memory = true.
 * - Node 3 (Destination): Co-located shared memory peer (prefer_shared_memory = true).
 *   Connected exclusively to intermediate Node 2.
 *
 * Sequence:
 * 1. Node 1 broadcasts a 64-Kilobyte reliable payload.
 * 2. Because buffer_size_bytes is 4096, Node 1 splits the payload into multiple wire chunks (~17 chunks).
 * 3. Chunks are transmitted over WebTransport QUIC streams to intermediate Node 2.
 * 4. Node 2 receives wire chunks and reassembles them via ReassemblyManager.
 * 5. Upon reassembly completion, Node 2 detects Node 3 as a local shared memory candidate.
 * 6. Node 2 writes the reassembled payload into local shared memory and dispatches a descriptor frame to Node 3.
 * 7. Node 3 receives the shared memory frame, maps the payload zero-copy, verifies payload integrity,
 *    increments its shared memory message counter, and pops the complete message.
 * 8. Node 2 records 0 shared memory messages received (received via wire chunks).
 * 9. Node 1 receives no echoed message (split-horizon verification).
 */
TEST(IntegrationSuite, WebTransportToWebTransportToSharedMemoryMultiChunkRelayReliable)
{
    uint16_t const port_node1 = 35601;
    uint16_t const port_node2 = 35602;
    uint16_t const port_node3 = 35603;

    // Node 1: WebTransport only, connects to Node 2
    auto const configuration_node1 = create_node_config("it_relay_node1", port_node1, {("127.0.0.1:" + std::to_string(port_node2))}, 64, 128, 5000, 4096, 65536, false);

    // Node 2: Intermediate relay node, connects to Node 3, prefer_shared_memory = true
    auto const configuration_node2 = create_node_config("it_relay_node2", port_node2, {("127.0.0.1:" + std::to_string(port_node3))}, 64, 128, 5000, 4096, 65536, true);

    // Node 3: Destination node, listens for incoming connection from Node 2, prefer_shared_memory = true
    auto const configuration_node3 = create_node_config("it_relay_node3", port_node3, {}, 64, 128, 5000, 4096, 65536, true);

    CommunicationManager node1(configuration_node1);
    CommunicationManager node2(configuration_node2);
    CommunicationManager node3(configuration_node3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};

    // Establish linear mesh topology: Node 1 (1 peer) <-> Node 2 (2 peers) <-> Node 3 (1 peer)
    auto const connection_start_time = std::chrono::steady_clock::now();
    bool connections_established = false;
    while ((std::chrono::steady_clock::now() - connection_start_time) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) >= 1) && (CommunicationTestAccess::connected_peers_count(node2) >= 2) && (CommunicationTestAccess::connected_peers_count(node3) >= 1))
        {
            connections_established = true;
            break;
        }
    }

    ASSERT_TRUE(connections_established);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node1), 1u);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node2), 2u);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node3), 1u);

    // Prepare 64-Kilobyte payload. With buffer_size_bytes = 4096, this requires ~17 chunks.
    std::size_t const payload_byte_count = (64 * 1024);
    std::vector<uint8_t> payload(payload_byte_count);
    for (std::size_t byte_index = 0; byte_index < payload_byte_count; ++byte_index)
        payload[byte_index] = static_cast<uint8_t>(((byte_index ^ 0x5C) & 0xFF));

    std::string const broadcast_subject = "mesh/relay/multichunk_shm/reliable";
    EXPECT_TRUE(node1.broadcast(broadcast_subject, payload, ReliabilityMode::RELIABLE));

    std::optional<Message> message_node2;
    std::optional<Message> message_node3;

    auto const delivery_start_time = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - delivery_start_time) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if (!message_node2.has_value())
            message_node2 = node2.pop_message();
        if (!message_node3.has_value())
            message_node3 = node3.pop_message();
        if (message_node2.has_value() && message_node3.has_value())
            break;
    }

    // Node 3 must receive the reassembled payload relayed via shared memory
    ASSERT_TRUE(message_node3.has_value());
    EXPECT_EQ(message_node3->subject, broadcast_subject);
    EXPECT_EQ(message_node3->payload_size, payload.size());
    EXPECT_EQ(message_node3->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message_node3).data(), payload.data(), payload.size()), 0);

    // Node 3 must have received the message via shared memory
    EXPECT_GT(CommunicationTestAccess::total_shared_memory_messages_received(node3), 0u);

    // Intermediate Node 2 reassembles the message locally as well
    ASSERT_TRUE(message_node2.has_value());
    EXPECT_EQ(message_node2->subject, broadcast_subject);
    EXPECT_EQ(message_node2->payload_size, payload.size());
    EXPECT_EQ(message_node2->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message_node2).data(), payload.data(), payload.size()), 0);

    // Intermediate Node 2 must have received wire chunks from Node 1, NOT shared memory
    EXPECT_EQ(CommunicationTestAccess::total_shared_memory_messages_received(node2), 0u);

    // Source Node 1 does not use shared memory
    EXPECT_EQ(CommunicationTestAccess::total_shared_memory_messages_received(node1), 0u);

    // Split-horizon verification: Node 1 must NOT receive its own broadcast back
    EXPECT_FALSE(node1.pop_message().has_value());
}

/**
 * @brief Integration test verifying end-to-end multi-chunk WebTransport wire relay to shared memory
 * under UNRELIABLE reliability mode.
 */
TEST(IntegrationSuite, WebTransportToWebTransportToSharedMemoryMultiChunkRelayUnreliable)
{
    uint16_t const port_node1 = 35604;
    uint16_t const port_node2 = 35605;
    uint16_t const port_node3 = 35606;

    // Node 1: WebTransport only, connects to Node 2
    auto const configuration_node1 = create_node_config("it_relay_unreliable_node1", port_node1, {("127.0.0.1:" + std::to_string(port_node2))}, 64, 128, 5000, 4096, 65536, false);

    // Node 2: Intermediate relay node, connects to Node 3, prefer_shared_memory = true
    auto const configuration_node2 = create_node_config("it_relay_unreliable_node2", port_node2, {("127.0.0.1:" + std::to_string(port_node3))}, 64, 128, 5000, 4096, 65536, true);

    // Node 3: Destination node, listens for incoming connection from Node 2, prefer_shared_memory = true
    auto const configuration_node3 = create_node_config("it_relay_unreliable_node3", port_node3, {}, 64, 128, 5000, 4096, 65536, true);

    CommunicationManager node1(configuration_node1);
    CommunicationManager node2(configuration_node2);
    CommunicationManager node3(configuration_node3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};

    // Establish linear mesh topology: Node 1 (1 peer) <-> Node 2 (2 peers) <-> Node 3 (1 peer)
    auto const connection_start_time = std::chrono::steady_clock::now();
    bool connections_established = false;
    while ((std::chrono::steady_clock::now() - connection_start_time) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) >= 1) && (CommunicationTestAccess::connected_peers_count(node2) >= 2) && (CommunicationTestAccess::connected_peers_count(node3) >= 1))
        {
            connections_established = true;
            break;
        }
    }

    ASSERT_TRUE(connections_established);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node1), 1u);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node2), 2u);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node3), 1u);

    // Prepare 32-Kilobyte payload. With buffer_size_bytes = 4096, this requires ~9 chunks.
    std::size_t const payload_byte_count = (32 * 1024);
    std::vector<uint8_t> payload(payload_byte_count);
    for (std::size_t byte_index = 0; byte_index < payload_byte_count; ++byte_index)
        payload[byte_index] = static_cast<uint8_t>(((byte_index ^ 0x3A) & 0xFF));

    std::string const broadcast_subject = "mesh/relay/multichunk_shm/unreliable";
    EXPECT_TRUE(node1.broadcast(broadcast_subject, payload, ReliabilityMode::UNRELIABLE));

    std::optional<Message> message_node2;
    std::optional<Message> message_node3;

    auto const delivery_start_time = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - delivery_start_time) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if (!message_node2.has_value())
            message_node2 = node2.pop_message();
        if (!message_node3.has_value())
            message_node3 = node3.pop_message();
        if (message_node2.has_value() && message_node3.has_value())
            break;
    }

    // Node 3 must receive the reassembled payload relayed via shared memory
    ASSERT_TRUE(message_node3.has_value());
    EXPECT_EQ(message_node3->subject, broadcast_subject);
    EXPECT_EQ(message_node3->payload_size, payload.size());
    EXPECT_EQ(message_node3->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message_node3).data(), payload.data(), payload.size()), 0);

    // Node 3 must have received the message via shared memory
    EXPECT_GT(CommunicationTestAccess::total_shared_memory_messages_received(node3), 0u);

    // Intermediate Node 2 reassembles the message locally as well
    ASSERT_TRUE(message_node2.has_value());
    EXPECT_EQ(message_node2->subject, broadcast_subject);
    EXPECT_EQ(message_node2->payload_size, payload.size());
    EXPECT_EQ(message_node2->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message_node2).data(), payload.data(), payload.size()), 0);

    // Intermediate Node 2 must have received wire chunks from Node 1, NOT shared memory
    EXPECT_EQ(CommunicationTestAccess::total_shared_memory_messages_received(node2), 0u);

    // Source Node 1 does not use shared memory
    EXPECT_EQ(CommunicationTestAccess::total_shared_memory_messages_received(node1), 0u);

    // Split-horizon verification: Node 1 must NOT receive its own broadcast back
    EXPECT_FALSE(node1.pop_message().has_value());
}
