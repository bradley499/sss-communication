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
#include <thread>
#include <time.h>
#include <unordered_set>
#include <vector>

using namespace sss::communication;
using namespace sss::communication::core;

namespace
{
    inline std::string_view payload_view(Message const &inbound_message) noexcept
    {
        if (!inbound_message.payload || (inbound_message.payload_size == 0))
            return {};
        return {reinterpret_cast<char const *>(inbound_message.payload.get()), inbound_message.payload_size};
    }

    std::filesystem::path create_node_config(std::string const &configuration_name, uint16_t const listen_port, std::vector<std::string> const &known_peer_addresses, uint32_t const arena_size_megabytes = 64, uint32_t const maximum_heap_overflow_megabytes = 128, uint32_t const unreliable_reassembly_timeout_milliseconds = 5000, uint32_t const buffer_size_bytes = 65536, uint32_t const queue_depth = 65536, bool const prefer_shared_memory = false, uint32_t const reliable_stream_pool_size = 4, bool const include_default_unknown_peers = true)
    {
        std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_it_configs");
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
        if (include_default_unknown_peers)
        {
            configuration_output_stream << "unknown_peers:\n";
            configuration_output_stream << "  allowed: true\n";
        }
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
        configuration_output_stream << "  reliable_stream_pool_size: " << reliable_stream_pool_size << "\n";
        configuration_output_stream.close();

        return configuration_file_path;
    }

    bool wait_for_connections(std::vector<CommunicationManager *> const &nodes, std::size_t const expected_per_node, std::chrono::milliseconds const timeout_duration = std::chrono::milliseconds(1000))
    {
        auto const start_time = std::chrono::steady_clock::now();
        while ((std::chrono::steady_clock::now() - start_time) < timeout_duration)
        {
            for (auto *node : nodes)
                node->process(1);
            bool all_ready = true;
            for (auto *node : nodes)
            {
                if (CommunicationTestAccess::connected_peers_count(*node) < expected_per_node)
                {
                    all_ready = false;
                    break;
                }
            }
            if (all_ready)
                return true;
            std::this_thread::yield();
        }
        return false;
    }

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
// Multi-Node Integration Tests
// ============================================================================

TEST(IntegrationSuite, TwoNodeSingularSmallFrameExchange)
{
    auto conf1 = create_node_config("it1_node1", 34433, {});
    auto conf2 = create_node_config("it1_node2", 34434, {"127.0.0.1:34433"});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Reliable small frame exchange
    std::vector<uint8_t> payload1(100, 0x11);
    EXPECT_TRUE(node1.broadcast("sensor/telemetry", payload1, ReliabilityMode::RELIABLE));

    std::optional<Message> message1;
    for (std::size_t iteration_index = 0; iteration_index < 50; ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        message1 = node2.pop_message();
        if (message1.has_value())
            break;
    }

    ASSERT_TRUE(message1.has_value());
    EXPECT_EQ(message1->subject, "sensor/telemetry");
    EXPECT_EQ(message1->payload_size, 100u);
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message1).begin(), payload_view(*message1).end()), payload1);

    // Unreliable small frame exchange
    std::vector<uint8_t> payload2(100, 0x22);
    EXPECT_TRUE(node2.broadcast("sensor/alert", payload2, ReliabilityMode::UNRELIABLE));

    std::optional<Message> message2;
    for (std::size_t iteration_index = 0; iteration_index < 50; ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        message2 = node1.pop_message();
        if (message2.has_value())
            break;
    }

    ASSERT_TRUE(message2.has_value());
    EXPECT_EQ(message2->subject, "sensor/alert");
    EXPECT_EQ(message2->payload_size, 100u);
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message2).begin(), payload_view(*message2).end()), payload2);
}

TEST(IntegrationSuite, MultiChunkBrokenUpMessageTransportAndReassembly_Reliable)
{
    auto conf1 = create_node_config("it2_node1", 34435, {});
    auto conf2 = create_node_config("it2_node2", 34436, {"127.0.0.1:34435"});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // 128 Kilobytes payload
    std::vector<uint8_t> payload((128 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < payload.size(); ++iteration_index)
        payload[iteration_index] = static_cast<uint8_t>((iteration_index & 0xFF));

    EXPECT_TRUE(node1.broadcast("video/stream", payload, ReliabilityMode::RELIABLE));

    std::optional<Message> message;
    for (std::size_t iteration_index = 0; iteration_index < 200; ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        message = node2.pop_message();
        if (message.has_value())
            break;
        std::this_thread::yield();
    }

    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->subject, "video/stream");
    EXPECT_EQ(message->payload_size, payload.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message).begin(), payload_view(*message).end()), payload);
}

TEST(IntegrationSuite, BrokenUpMultiChunkUnreliableMessageTransmission)
{
    auto conf1 = create_node_config("it3_node1", 34437, {});
    auto conf2 = create_node_config("it3_node2", 34438, {"127.0.0.1:34437"});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // 8 Kilobytes payload
    std::vector<uint8_t> payload((8 * 1024), 0x77);
    EXPECT_TRUE(node1.broadcast("audio/stream", payload, ReliabilityMode::UNRELIABLE));

    std::optional<Message> message;
    for (std::size_t iteration_index = 0; iteration_index < 200; ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        message = node2.pop_message();
        if (message.has_value())
            break;
        std::this_thread::yield();
    }

    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->subject, "audio/stream");
    EXPECT_EQ(message->payload_size, payload.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message).begin(), payload_view(*message).end()), payload);

    // Huge 64 Kilobytes payload (unreliable multi-chunk split into 65 chunks)
    std::vector<uint8_t> huge_unreliable((64 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < huge_unreliable.size(); ++iteration_index)
        huge_unreliable[iteration_index] = static_cast<uint8_t>(((iteration_index * 7) & 0xFF));
    EXPECT_TRUE(node2.broadcast("sensor/bulk_unreliable", huge_unreliable, ReliabilityMode::UNRELIABLE));

    std::optional<Message> huge_message;
    for (std::size_t iteration_index = 0; iteration_index < 200; ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        huge_message = node1.pop_message();
        if (huge_message.has_value())
            break;
        std::this_thread::yield();
    }

    ASSERT_TRUE(huge_message.has_value());
    EXPECT_EQ(huge_message->subject, "sensor/bulk_unreliable");
    EXPECT_EQ(huge_message->payload_size, huge_unreliable.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*huge_message).begin(), payload_view(*huge_message).end()), huge_unreliable);

    // 256-Kilobyte unreliable multi-chunk payload (263 chunks)
    std::vector<uint8_t> large_unreliable_256kb((256 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < large_unreliable_256kb.size(); ++iteration_index)
        large_unreliable_256kb[iteration_index] = static_cast<uint8_t>(((iteration_index ^ 0xA5) & 0xFF));
    EXPECT_TRUE(node1.broadcast("sensor/stream_256kb_unreliable", large_unreliable_256kb, ReliabilityMode::UNRELIABLE));

    std::optional<Message> large_message;
    for (std::size_t iteration_index = 0; iteration_index < 500; ++iteration_index)
    {
        step_nodes(nodes, 2, 1);
        large_message = node2.pop_message();
        if (large_message.has_value())
            break;
        std::this_thread::yield();
    }

    ASSERT_TRUE(large_message.has_value());
    EXPECT_EQ(large_message->subject, "sensor/stream_256kb_unreliable");
    EXPECT_EQ(large_message->payload_size, large_unreliable_256kb.size());
    EXPECT_EQ(std::memcmp(payload_view(*large_message).data(), large_unreliable_256kb.data(), large_unreliable_256kb.size()), 0);
}

TEST(IntegrationSuite, LargeScalePayloadStressTest_32MegabyteUpperBound)
{
    auto conf1 = create_node_config("it4_node1", 34439, {}, 1, 256, 60000);
    auto conf2 = create_node_config("it4_node2", 34440, {"127.0.0.1:34439"}, 1, 256, 60000);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // 8-Megabyte payload test for IT4 (multi-megabyte dynamic heap stress test)
    std::vector<uint8_t> large_payload((8 * 1024 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < large_payload.size(); ++iteration_index)
        large_payload[iteration_index] = static_cast<uint8_t>(((iteration_index ^ 0x5A) & 0xFF));
    EXPECT_TRUE(node1.broadcast("bulk/data", large_payload, ReliabilityMode::RELIABLE));

    // Dynamic heap overflow should be active on Node 1
    EXPECT_GT(CommunicationTestAccess::arena_statistics(node1).current_heap_overflow_bytes, 0u);

    // Step both nodes until Node 2 stages the message
    std::optional<Message> message;
    auto const start_time = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_time) < std::chrono::seconds(90))
    {
        step_nodes(nodes, 5, 0);
        message = node2.pop_message();
        if (message.has_value())
            break;
    }

    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->subject, "bulk/data");
    EXPECT_EQ(message->payload_size, large_payload.size());
    EXPECT_EQ(std::memcmp(payload_view(*message).data(), large_payload.data(), large_payload.size()), 0);

    // Dynamic heap overflow should be active on Node 2 while message is held
    EXPECT_GT(CommunicationTestAccess::arena_statistics(node2).current_heap_overflow_bytes, 0u);

    // Release message on Node 2
    message.reset();

    // Node 1 clears its active sequence replay cache after transmission
    CommunicationTestAccess::clear_active_sequences(node1);

    // Step to drain deferred reclamation queues
    step_nodes(nodes, 10, 0);

    // Both nodes return current_heap_overflow_bytes() to zero
    EXPECT_EQ(CommunicationTestAccess::arena_statistics(node2).current_heap_overflow_bytes, 0u);
    EXPECT_EQ(CommunicationTestAccess::arena_statistics(node1).current_heap_overflow_bytes, 0u);

    // 8-Megabyte UNRELIABLE payload stress test (8,389 chunks)
    std::vector<uint8_t> large_unreliable((8 * 1024 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < large_unreliable.size(); ++iteration_index)
        large_unreliable[iteration_index] = static_cast<uint8_t>(((iteration_index ^ 0x3C) & 0xFF));
    EXPECT_TRUE(node2.broadcast("bulk/unreliable_stress", large_unreliable, ReliabilityMode::UNRELIABLE));

    // Dynamic heap overflow should be active on Node 2
    EXPECT_GT(CommunicationTestAccess::arena_statistics(node2).current_heap_overflow_bytes, 0u);

    // Step both nodes until Node 1 stages the unreliable message
    std::optional<Message> unreliable_message;
    auto const unreliable_start_time = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - unreliable_start_time) < std::chrono::seconds(90))
    {
        step_nodes(nodes, 5, 0);
        unreliable_message = node1.pop_message();
        if (unreliable_message.has_value())
            break;
    }

    ASSERT_TRUE(unreliable_message.has_value());
    EXPECT_EQ(unreliable_message->subject, "bulk/unreliable_stress");
    EXPECT_EQ(unreliable_message->payload_size, large_unreliable.size());
    EXPECT_EQ(std::memcmp(payload_view(*unreliable_message).data(), large_unreliable.data(), large_unreliable.size()), 0);

    // Dynamic heap overflow should be active on Node 1 while holding the message
    EXPECT_GT(CommunicationTestAccess::arena_statistics(node1).current_heap_overflow_bytes, 0u);

    // Release message on Node 1
    unreliable_message.reset();

    // Node 2 clears its active sequence replay cache after transmission
    CommunicationTestAccess::clear_active_sequences(node2);

    // Step to drain deferred reclamation queues
    step_nodes(nodes, 10, 0);

    // Both nodes return current_heap_overflow_bytes() to zero
    EXPECT_EQ(CommunicationTestAccess::arena_statistics(node1).current_heap_overflow_bytes, 0u);
    EXPECT_EQ(CommunicationTestAccess::arena_statistics(node2).current_heap_overflow_bytes, 0u);
}

TEST(IntegrationSuite, ThreeNodeLinearTopologySplitHorizonRelayTest)
{
    // Node 1 <-> Node 2 <-> Node 3
    auto conf1 = create_node_config("it5_node1", 34441, {});
    auto conf2 = create_node_config("it5_node2", 34442, {"127.0.0.1:34441"});
    auto conf3 = create_node_config("it5_node3", 34443, {"127.0.0.1:34442"});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};
    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::milliseconds(5000))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) >= 1) && (CommunicationTestAccess::connected_peers_count(node2) >= 2) && (CommunicationTestAccess::connected_peers_count(node3) >= 1))
            break;
    }
    ASSERT_GE(CommunicationTestAccess::connected_peers_count(node1), 1u);
    ASSERT_GE(CommunicationTestAccess::connected_peers_count(node2), 2u);
    ASSERT_GE(CommunicationTestAccess::connected_peers_count(node3), 1u);

    // 5-Kilobyte multi-chunk payload (requiring 6 chunks)
    std::vector<uint8_t> payload((5 * 1024), 0x33);
    for (std::size_t iteration_index = 0; iteration_index < payload.size(); ++iteration_index)
        payload[iteration_index] = static_cast<uint8_t>(((iteration_index ^ 0x33) & 0xFF));
    EXPECT_TRUE(node1.broadcast("mesh/relay/test", payload, ReliabilityMode::RELIABLE));

    std::optional<Message> message3;
    auto relay_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - relay_start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        message3 = node3.pop_message();
        if (message3.has_value())
            break;
    }

    // Node 3 must receive and reassemble the complete relayed message
    ASSERT_TRUE(message3.has_value());
    EXPECT_EQ(message3->subject, "mesh/relay/test");
    EXPECT_EQ(message3->payload_size, payload.size());
    EXPECT_EQ(message3->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message3).begin(), payload_view(*message3).end()), payload);

    // Node 2 also reassembles and yields the message
    auto message2 = node2.pop_message();
    ASSERT_TRUE(message2.has_value());
    EXPECT_EQ(message2->subject, "mesh/relay/test");
    EXPECT_EQ(message2->source_node_identifier, node1.node_identifier_bytes());

    // Split horizon: Node 1 must NOT receive its own message echoed back
    EXPECT_FALSE(node1.pop_message().has_value());
}

TEST(IntegrationSuite, FourNodeFullMeshBroadcastDeduplicationAndConvergence)
{
    // 4 Nodes connected in full mesh
    auto configuration_a = create_node_config("it6_nodeA", 34444, {});
    auto configuration_b = create_node_config("it6_nodeB", 34445, {"127.0.0.1:34444"});
    auto configuration_c = create_node_config("it6_nodeC", 34446, {"127.0.0.1:34444", "127.0.0.1:34445"});
    auto configuration_d = create_node_config("it6_nodeD", 34447, {"127.0.0.1:34444", "127.0.0.1:34445", "127.0.0.1:34446"});

    CommunicationManager nodeA(configuration_a);
    CommunicationManager nodeB(configuration_b);
    CommunicationManager nodeC(configuration_c);
    CommunicationManager nodeD(configuration_d);

    std::vector<CommunicationManager *> nodes = {&nodeA, &nodeB, &nodeC, &nodeD};
    bool connected = wait_for_connections(nodes, 3, std::chrono::milliseconds(8000));
    ASSERT_TRUE(connected);

    // 1. Broadcast 50-Kilobyte RELIABLE message from Node A
    std::vector<uint8_t> payload_rel((50 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < payload_rel.size(); ++iteration_index)
        payload_rel[iteration_index] = static_cast<uint8_t>(((iteration_index ^ 0x44) & 0xFF));
    EXPECT_TRUE(nodeA.broadcast("mesh/full/rel", payload_rel, ReliabilityMode::RELIABLE));

    std::optional<Message> message_b, message_c, message_d;
    auto step_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - step_start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if (!message_b.has_value())
            message_b = nodeB.pop_message();
        if (!message_c.has_value())
            message_c = nodeC.pop_message();
        if (!message_d.has_value())
            message_d = nodeD.pop_message();
        if (message_b.has_value() && message_c.has_value() && message_d.has_value())
            break;
    }

    ASSERT_TRUE(message_b.has_value());
    EXPECT_EQ(message_b->subject, "mesh/full/rel");
    EXPECT_EQ(message_b->payload_size, payload_rel.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message_b).begin(), payload_view(*message_b).end()), payload_rel);

    ASSERT_TRUE(message_c.has_value());
    EXPECT_EQ(message_c->subject, "mesh/full/rel");
    EXPECT_EQ(message_c->payload_size, payload_rel.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message_c).begin(), payload_view(*message_c).end()), payload_rel);

    ASSERT_TRUE(message_d.has_value());
    EXPECT_EQ(message_d->subject, "mesh/full/rel");
    EXPECT_EQ(message_d->payload_size, payload_rel.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*message_d).begin(), payload_view(*message_d).end()), payload_rel);

    EXPECT_FALSE(nodeA.pop_message().has_value());

    // Subsequent passes: deduplication check (no duplicates staged)
    step_nodes(nodes, 5, 0);
    EXPECT_FALSE(nodeB.pop_message().has_value());
    EXPECT_FALSE(nodeC.pop_message().has_value());
    EXPECT_FALSE(nodeD.pop_message().has_value());

    // 2. Broadcast 50-Kilobyte UNRELIABLE message from Node A
    std::vector<uint8_t> payload_unrel((50 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < payload_unrel.size(); ++iteration_index)
        payload_unrel[iteration_index] = static_cast<uint8_t>(((iteration_index ^ 0x77) & 0xFF));
    EXPECT_TRUE(nodeA.broadcast("mesh/full/unrel", payload_unrel, ReliabilityMode::UNRELIABLE));

    std::optional<Message> umsgB, umsgC, umsgD;
    auto ustep_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - ustep_start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if (!umsgB.has_value())
            umsgB = nodeB.pop_message();
        if (!umsgC.has_value())
            umsgC = nodeC.pop_message();
        if (!umsgD.has_value())
            umsgD = nodeD.pop_message();
        if (umsgB.has_value() && umsgC.has_value() && umsgD.has_value())
            break;
    }

    ASSERT_TRUE(umsgB.has_value());
    EXPECT_EQ(umsgB->subject, "mesh/full/unrel");
    EXPECT_EQ(umsgB->payload_size, payload_unrel.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*umsgB).begin(), payload_view(*umsgB).end()), payload_unrel);

    ASSERT_TRUE(umsgC.has_value());
    EXPECT_EQ(umsgC->subject, "mesh/full/unrel");
    EXPECT_EQ(umsgC->payload_size, payload_unrel.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*umsgC).begin(), payload_view(*umsgC).end()), payload_unrel);

    ASSERT_TRUE(umsgD.has_value());
    EXPECT_EQ(umsgD->subject, "mesh/full/unrel");
    EXPECT_EQ(umsgD->payload_size, payload_unrel.size());
    EXPECT_EQ(std::vector<uint8_t>(payload_view(*umsgD).begin(), payload_view(*umsgD).end()), payload_unrel);

    EXPECT_FALSE(nodeA.pop_message().has_value());

    step_nodes(nodes, 5, 0);
    EXPECT_FALSE(nodeB.pop_message().has_value());
    EXPECT_FALSE(nodeC.pop_message().has_value());
    EXPECT_FALSE(nodeD.pop_message().has_value());
}

TEST(IntegrationSuite, MultiNodeApplicationBackpressureAndFlowControlVerification)
{
    auto conf1 = create_node_config("it7_node1", 34448, {});
    auto conf2 = create_node_config("it7_node2", 34449, {"127.0.0.1:34448"});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Send Message 1
    std::vector<uint8_t> payload1(100, 0x11);
    EXPECT_TRUE(node1.broadcast("flow/1", payload1, ReliabilityMode::RELIABLE));

    // Step until Node 2 stages Message 1
    step_nodes(nodes, 5, 0);

    // Node 2 intentionally does not call pop_message()!
    // Send Message 2 and Message 3
    std::vector<uint8_t> payload2(100, 0x22);
    std::vector<uint8_t> payload3(100, 0x33);
    EXPECT_TRUE(node1.broadcast("flow/2", payload2, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node1.broadcast("flow/3", payload3, ReliabilityMode::RELIABLE));

    // Run synchronized polling passes for 500 milliseconds
    auto bp_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - bp_start) < std::chrono::milliseconds(500))
        step_nodes(nodes, 1, 1);

    // Connections remain active and stable
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node1), 1u);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node2), 1u);

    // Node 2 consumes Message 1
    auto m1 = node2.pop_message();
    ASSERT_TRUE(m1.has_value());
    EXPECT_EQ(m1->subject, "flow/1");

    // Resume stepping; Node 2 receives Message 2
    step_nodes(nodes, 5, 0);
    auto m2 = node2.pop_message();
    ASSERT_TRUE(m2.has_value());
    EXPECT_EQ(m2->subject, "flow/2");

    // Resume stepping; Node 2 receives Message 3
    step_nodes(nodes, 5, 0);
    auto m3 = node2.pop_message();
    ASSERT_TRUE(m3.has_value());
    EXPECT_EQ(m3->subject, "flow/3");
}

TEST(IntegrationSuite, TwoConcurrentMessagesExceedingReassemblyArenaSaturationDrop)
{
    // Node 1: standard transmission configuration
    auto conf1 = create_node_config("it8_node1", 34450, {});

    // Node 2: constrained reassembly arena (1 MB arena, 0 MB heap fallback, 600 KB slot size => exactly 1 slot)
    auto conf2 = create_node_config("it8_node2", 34451, {"127.0.0.1:34450"}, 1, 0, 5000, 600000);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Verify receiver memory arena has exactly one slot preallocated
    ASSERT_EQ(CommunicationTestAccess::arena_statistics(node2).available_slots, 1u);
    ASSERT_EQ(CommunicationTestAccess::arena_statistics(node2).maximum_heap_overflow_bytes, 0u);

    // Construct two 300-Kilobyte payloads (together 600 KB, which exceed 1 slot limit)
    std::vector<uint8_t> payload1((300 * 1024), 0x11);
    std::vector<uint8_t> payload2((300 * 1024), 0x22);

    // Transmit both messages concurrently
    EXPECT_TRUE(node1.broadcast("sat/first", payload1, ReliabilityMode::UNRELIABLE));
    EXPECT_TRUE(node1.broadcast("sat/second", payload2, ReliabilityMode::UNRELIABLE));

    // Step nodes until receiver stages the first message
    std::optional<Message> message1;
    auto start_time = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_time) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if (!message1.has_value())
        {
            message1 = node2.pop_message();
            if (message1.has_value())
                break;
        }
    }

    // First message must reassemble successfully
    ASSERT_TRUE(message1.has_value());
    EXPECT_EQ(message1->subject, "sat/first");
    EXPECT_EQ(message1->payload_size, payload1.size());
    EXPECT_EQ(message1->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message1).data(), payload1.data(), payload1.size()), 0);

    // Step nodes to process remaining frames
    step_nodes(nodes, 50, 1);

    // Second message must be dropped by saturation policy because arena was saturated
    auto message2 = node2.pop_message();
    EXPECT_FALSE(message2.has_value());

    // Release first message to return slot to arena
    message1.reset();
    step_nodes(nodes, 5, 0);

    // Verify receiver memory arena restored capacity
    EXPECT_EQ(CommunicationTestAccess::arena_statistics(node2).available_slots, 1u);

    // Transmit third message after arena memory recovery
    std::vector<uint8_t> payload3((300 * 1024), 0x33);
    EXPECT_TRUE(node1.broadcast("sat/third", payload3, ReliabilityMode::UNRELIABLE));

    std::optional<Message> message3;
    auto recovery_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - recovery_start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        message3 = node2.pop_message();
        if (message3.has_value())
            break;
    }

    // Third message must reassemble successfully after memory recovery
    ASSERT_TRUE(message3.has_value());
    EXPECT_EQ(message3->subject, "sat/third");
    EXPECT_EQ(message3->payload_size, payload3.size());
    EXPECT_EQ(message3->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message3).data(), payload3.data(), payload3.size()), 0);
}

TEST(IntegrationSuite, TwoConcurrentReliableMessagesFlowControlBackpressureUnderConstrainedArena)
{
    // Node 1: Sender
    auto conf1 = create_node_config("it9_node1", 34453, {});

    // Node 2: Constrained receiver (1 MB arena, 0 MB heap fallback, 600 KB slot size => 1 slot)
    auto conf2 = create_node_config("it9_node2", 34454, {"127.0.0.1:34453"}, 1, 0, 5000, 600000);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Verify receiver memory arena has exactly one slot preallocated
    ASSERT_EQ(CommunicationTestAccess::arena_statistics(node2).available_slots, 1u);

    // Two 300-Kilobyte reliable payloads (together 600 KB, exceeding 1 slot capacity)
    std::vector<uint8_t> payload1((300 * 1024), 0xAA);
    std::vector<uint8_t> payload2((300 * 1024), 0xBB);

    // Transmit both reliable messages concurrently
    EXPECT_TRUE(node1.broadcast("rel/first", payload1, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node1.broadcast("rel/second", payload2, ReliabilityMode::RELIABLE));

    // Step until receiver stages first message
    std::optional<Message> message1;
    auto step_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - step_start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        message1 = node2.pop_message();
        if (message1.has_value())
            break;
    }

    // First message must be received cleanly
    ASSERT_TRUE(message1.has_value());
    EXPECT_EQ(message1->subject, "rel/first");
    EXPECT_EQ(message1->payload_size, payload1.size());
    EXPECT_EQ(message1->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message1).data(), payload1.data(), payload1.size()), 0);

    // Release first message to allow flow control resumption and arena slot recovery
    message1.reset();

    // Step until receiver stages second message
    std::optional<Message> message2;
    auto second_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - second_start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        message2 = node2.pop_message();
        if (message2.has_value())
            break;
    }

    // Second message must be received cleanly via reliable delivery and flow control
    ASSERT_TRUE(message2.has_value());
    EXPECT_EQ(message2->subject, "rel/second");
    EXPECT_EQ(message2->payload_size, payload2.size());
    EXPECT_EQ(message2->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(std::memcmp(payload_view(*message2).data(), payload2.data(), payload2.size()), 0);

    // Release second message and verify full memory recovery
    message2.reset();
    step_nodes(nodes, 5, 0);
    EXPECT_EQ(CommunicationTestAccess::arena_statistics(node2).available_slots, 1u);
}

TEST(IntegrationSuite, MultiSlotArenaConcurrentSaturationBoundary)
{
    // Node 1: Sender
    auto conf1 = create_node_config("it10_node1", 34455, {});

    // Node 2: Constrained receiver (1 MB arena, 0 MB heap fallback, 65536 byte slots => 16 slots total)
    auto conf2 = create_node_config("it10_node2", 34456, {"127.0.0.1:34455"}, 1, 0, 5000, 65536);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    ASSERT_EQ(CommunicationTestAccess::arena_statistics(node2).available_slots, 16u);

    // Each message payload is 40 KB (fits in a single 64 KB slot)
    std::vector<uint8_t> payload((40 * 1024), 0x55);

    // Transmit 20 messages in rapid succession (16 slots available in arena)
    constexpr std::size_t c_total_sent = 20;
    for (std::size_t iteration_index = 0; iteration_index < c_total_sent; ++iteration_index)
    {
        std::string subject = ("batch/msg_" + std::to_string(iteration_index));
        EXPECT_TRUE(node1.broadcast(subject, payload, ReliabilityMode::UNRELIABLE));
    }

    // Step nodes to transfer and reassemble messages
    std::vector<Message> received;
    auto step_start = std::chrono::steady_clock::now();
    std::size_t idle_passes = 0;
    while ((std::chrono::steady_clock::now() - step_start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        auto message = node2.pop_message();
        if (message.has_value())
        {
            received.push_back(std::move(message.value()));
            idle_passes = 0;
            if (received.size() >= 16)
                break;
        }
        else if (!received.empty() && (++idle_passes >= 30))
        {
            break;
        }
    }

    // Step to flush any remaining chunks
    step_nodes(nodes, 20, 0);
    while (auto message = node2.pop_message())
        received.push_back(std::move(message.value()));

    // Receiver must have accepted messages up to arena capacity, dropping the excess
    EXPECT_GT(received.size(), 0u);
    EXPECT_LE(received.size(), 16u);

    std::unordered_set<std::string> expected_subjects;
    expected_subjects.reserve(c_total_sent);
    for (std::size_t subject_index = 0; subject_index < c_total_sent; ++subject_index)
        expected_subjects.insert(("batch/msg_" + std::to_string(subject_index)));

    std::unordered_set<std::string> seen_subjects;
    seen_subjects.reserve(received.size());

    // Verify all received messages match valid transmitted subjects, payload content, and source node
    for (Message const &received_message : received)
    {
        EXPECT_EQ(expected_subjects.count(received_message.subject), 1U);
        EXPECT_TRUE(seen_subjects.insert(received_message.subject).second);
        EXPECT_EQ(received_message.source_node_identifier, node1.node_identifier_bytes());
        EXPECT_EQ(received_message.payload_size, payload.size());
        EXPECT_EQ(std::memcmp(payload_view(received_message).data(), payload.data(), payload.size()), 0);
    }

    // Release all received messages to return slots
    received.clear();
    step_nodes(nodes, 5, 0);

    // Memory arena must return all 16 slots back to freelist
    EXPECT_EQ(CommunicationTestAccess::arena_statistics(node2).available_slots, 16u);
}

TEST(IntegrationSuite, PostHandshakeSyncPeerSourceExclusionAndFullMessageFilter)
{
    auto conf1 = create_node_config("it11_node1", 34457, {});
    auto conf2 = create_node_config("it11_node2", 34458, {"127.0.0.1:34457"});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    // Message A: complete message originating from Node 1
    std::vector<uint8_t> payload_a(150, 0xAA);
    auto chunks_a = CommunicationTestAccess::mesh_core(node1).slice_data_frames("sync/msg_a", payload_a.data(), payload_a.size(), ReliabilityMode::RELIABLE, 1000, CommunicationTestAccess::now(node1));
    ASSERT_FALSE(chunks_a.empty());
    CommunicationTestAccess::register_active_sequence(node1, 1000, chunks_a);
    EXPECT_TRUE(CommunicationTestAccess::is_active_sequence_complete(node1, 1000));

    // Message B: complete message originating from Node 2
    std::vector<uint8_t> payload_b(150, 0xBB);
    auto chunks_b = CommunicationTestAccess::mesh_core(node1).slice_data_frames("sync/msg_b", payload_b.data(), payload_b.size(), ReliabilityMode::RELIABLE, 1001, CommunicationTestAccess::now(node1), node2.node_identifier_bytes());
    ASSERT_FALSE(chunks_b.empty());
    CommunicationTestAccess::register_active_sequence(node1, 1001, chunks_b);
    EXPECT_TRUE(CommunicationTestAccess::is_active_sequence_complete(node1, 1001));

    // Message C: incomplete message originating from Node 1
    std::vector<uint8_t> payload_c((150 * 1024), 0xCC);
    auto chunks_c = CommunicationTestAccess::mesh_core(node1).slice_data_frames("sync/msg_c", payload_c.data(), payload_c.size(), ReliabilityMode::RELIABLE, 1002, CommunicationTestAccess::now(node1));
    ASSERT_GE(chunks_c.size(), 2u);
    // Register only chunk 0 so message is not complete
    CommunicationTestAccess::register_active_sequence(node1, 1002, {chunks_c[0]});
    EXPECT_FALSE(CommunicationTestAccess::is_active_sequence_complete(node1, 1002));

    // Connect Node 1 and Node 2 and complete the handshake
    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Step nodes to transfer enqueued synchronized messages
    std::optional<Message> received_message;
    for (std::size_t iteration_index = 0; iteration_index < 50; ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        received_message = node2.pop_message();
        if (received_message.has_value())
            break;
    }

    // Node 2 must receive Message A
    ASSERT_TRUE(received_message.has_value());
    EXPECT_EQ(received_message->subject, "sync/msg_a");
    EXPECT_EQ(received_message->source_node_identifier, node1.node_identifier_bytes());
    EXPECT_EQ(received_message->payload_size, payload_a.size());
    EXPECT_EQ(std::memcmp(payload_view(*received_message).data(), payload_a.data(), payload_a.size()), 0);

    // Step nodes further to verify no extra messages arrive
    step_nodes(nodes, 20, 1);

    // Node 2 must not receive Message B or Message C
    auto unexpected_message = node2.pop_message();
    EXPECT_FALSE(unexpected_message.has_value());
    EXPECT_FALSE(node1.pop_message().has_value());
}

TEST(IntegrationSuite, SimultaneousPeerConnectionCollisionTieBreaker)
{
    // Initialize Node 1 and Node 2
    auto conf1 = create_node_config("it12_node1", 34459, {});
    auto conf2 = create_node_config("it12_node2", 34460, {});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationTestAccess::set_node_identifier_bytes(node1, {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x27});
    CommunicationTestAccess::set_node_identifier_bytes(node2, {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x28});

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    step_nodes(nodes, 5, 1);

    // Both nodes dial each other at the same time
    node1.connect_to_peer("127.0.0.1:34460");
    node2.connect_to_peer("127.0.0.1:34459");

    bool const connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Let the reactor clean the closed socket
    auto cleanup_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - cleanup_start) < std::chrono::milliseconds(1000))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::peer_sessions(node1).size() == 1) && (CommunicationTestAccess::peer_sessions(node2).size() == 1))
            break;
    }

    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node1), 1u);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node2), 1u);
    EXPECT_EQ(CommunicationTestAccess::peer_sessions(node1).size(), 1u);
    EXPECT_EQ(CommunicationTestAccess::peer_sessions(node2).size(), 1u);

    // Node 2 has the larger UUID (...0028 > ...0027).
    // Node 2 keeps its outbound connection, Node 1 keeps its inbound connection.
    bool const node1_is_outbound = CommunicationTestAccess::peer_sessions(node1).front()->is_outbound();
    bool const node2_is_outbound = CommunicationTestAccess::peer_sessions(node2).front()->is_outbound();
    EXPECT_FALSE(node1_is_outbound);
    EXPECT_TRUE(node2_is_outbound);

    // Verify bidirectional frame exchange across the surviving connection
    std::vector<uint8_t> payload1(100, 0x11);
    std::vector<uint8_t> payload2(100, 0x22);

    EXPECT_TRUE(node1.broadcast("tiebreaker/from_1", payload1, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node2.broadcast("tiebreaker/from_2", payload2, ReliabilityMode::RELIABLE));

    std::optional<Message> message1;
    std::optional<Message> message2;
    for (std::size_t iteration_index = 0; iteration_index < 50; ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        if (!message2.has_value())
            message2 = node2.pop_message();
        if (!message1.has_value())
            message1 = node1.pop_message();
        if (message1.has_value() && message2.has_value())
            break;
    }

    ASSERT_TRUE(message2.has_value());
    EXPECT_EQ(message2->subject, "tiebreaker/from_1");
    EXPECT_EQ(message2->payload_size, payload1.size());
    EXPECT_EQ(std::memcmp(payload_view(*message2).data(), payload1.data(), payload1.size()), 0);

    ASSERT_TRUE(message1.has_value());
    EXPECT_EQ(message1->subject, "tiebreaker/from_2");
    EXPECT_EQ(message1->payload_size, payload2.size());
    EXPECT_EQ(std::memcmp(payload_view(*message1).data(), payload2.data(), payload2.size()), 0);
}

TEST(IntegrationSuite, SharedMemoryFallbackToWebTransportWhenDisabledOrMismatched)
{
    // Node 1 prefers shared memory, but Node 2 disables shared memory
    auto conf1 = create_node_config("it13_node1", 34481, {}, 64, 128, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it13_node2", 34482, {"127.0.0.1:34481"}, 64, 128, 5000, 65536, 4096, false);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    ASSERT_TRUE(wait_for_connections(nodes, 1, std::chrono::milliseconds(2000)));

    // Verify fallback: peer sessions must not have local SHM enabled due to preference mismatch
    for (std::unique_ptr<PeerSession> const &peer_session : CommunicationTestAccess::peer_sessions(node1))
        for (std::unique_ptr<PeerSession> const &peer_session : CommunicationTestAccess::peer_sessions(node1))
        {
            if (!peer_session)
                continue;
            core::TransportHandle const connection_wsi = peer_session->transport_handle();
            (void)connection_wsi;
            if (peer_session && peer_session->is_handshake_completed())
                EXPECT_FALSE(peer_session->is_local_shared_memory());
        }

    // Broadcast 512KB payload over pure WebTransport fallback path
    std::vector<uint8_t> payload((1024 * 512), 0x7E);
    EXPECT_TRUE(node1.broadcast("fallback/webtransport/test", payload, ReliabilityMode::RELIABLE));

    std::optional<Message> received_message;
    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        received_message = node2.pop_message();
        if (received_message.has_value())
            break;
    }

    ASSERT_TRUE(received_message.has_value());
    EXPECT_EQ(received_message->subject, "fallback/webtransport/test");
    EXPECT_EQ(received_message->payload_size, payload.size());
    EXPECT_EQ(std::memcmp(payload_view(*received_message).data(), payload.data(), payload.size()), 0);
}

TEST(IntegrationSuite, SharedMemoryBidirectionalExchange)
{
    // Node 1 and Node 2 both have prefer_shared_memory = true
    auto conf1 = create_node_config("it14_node1", 34483, {}, 64, 128, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it14_node2", 34484, {"127.0.0.1:34483"}, 64, 128, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    ASSERT_TRUE(wait_for_connections(nodes, 1, std::chrono::milliseconds(2000)));

    // Both peers should negotiate local SHM
    for (std::unique_ptr<PeerSession> const &peer_session : CommunicationTestAccess::peer_sessions(node1))
        for (std::unique_ptr<PeerSession> const &peer_session : CommunicationTestAccess::peer_sessions(node1))
        {
            if (!peer_session)
                continue;
            core::TransportHandle const connection_wsi = peer_session->transport_handle();
            (void)connection_wsi;
            if (peer_session && peer_session->is_handshake_completed())
                EXPECT_TRUE(peer_session->is_local_shared_memory());
        }

    std::vector<uint8_t> payload1((1024 * 256), 0xAA);
    std::vector<uint8_t> payload2((1024 * 256), 0xBB);

    EXPECT_TRUE(node1.broadcast("shm/bidirectional/1to2", payload1, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node2.broadcast("shm/bidirectional/2to1", payload2, ReliabilityMode::RELIABLE));

    std::optional<Message> message_at_node2;
    std::optional<Message> message_at_node1;

    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if (!message_at_node2.has_value())
            message_at_node2 = node2.pop_message();
        if (!message_at_node1.has_value())
            message_at_node1 = node1.pop_message();
        if (message_at_node1.has_value() && message_at_node2.has_value())
            break;
    }

    ASSERT_TRUE(message_at_node2.has_value());
    EXPECT_EQ(message_at_node2->subject, "shm/bidirectional/1to2");
    EXPECT_EQ(message_at_node2->payload_size, payload1.size());
    EXPECT_EQ(std::memcmp(payload_view(*message_at_node2).data(), payload1.data(), payload1.size()), 0);

    ASSERT_TRUE(message_at_node1.has_value());
    EXPECT_EQ(message_at_node1->subject, "shm/bidirectional/2to1");
    EXPECT_EQ(message_at_node1->payload_size, payload2.size());
    EXPECT_EQ(std::memcmp(payload_view(*message_at_node1).data(), payload2.data(), payload2.size()), 0);
}

TEST(IntegrationSuite, SharedMemoryBackpressureUnderCapacitySaturation)
{
    // Configure small arena size (1MB) to test strict backpressure rejection
    auto conf1 = create_node_config("it15_node1", 34520, {}, 1, 2, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it15_node2", 34521, {"127.0.0.1:34520"}, 1, 2, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    ASSERT_TRUE(wait_for_connections(nodes, 1, std::chrono::milliseconds(2000)));

    // Node 1 broadcasts 600KB payload (fits in 1MB capacity)
    std::vector<uint8_t> payload((600 * 1024), 0x33);
    EXPECT_TRUE(node1.broadcast("shm/backpressure/first", payload, ReliabilityMode::RELIABLE));

    // Without polling node2 to acknowledge, the lease on the first 600KB remains active.
    // An immediate second 600KB broadcast will exceed the 1MB capacity and collide with the unacknowledged lease.
    EXPECT_FALSE(node1.broadcast("shm/backpressure/second", payload, ReliabilityMode::RELIABLE));

    // Now step the nodes so node2 consumes the first payload and acknowledges it
    std::optional<Message> message;
    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        message = node2.pop_message();
        if (message.has_value())
            break;
    }
    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->subject, "shm/backpressure/first");

    // Give one more step pass to ensure ACK frame is received and processed by node1
    step_nodes(nodes, 5, 1);

    // After ACK is processed, the lease is released; the second broadcast now succeeds
    EXPECT_TRUE(node1.broadcast("shm/backpressure/second_retry", payload, ReliabilityMode::RELIABLE));
}

TEST(IntegrationSuite, MixedTopologyFallbackToWebTransportWhenOnePeerIsRemoteOrDisabled)
{
    // Node 1 (sender): prefer_shared_memory = true
    // Node 2: prefer_shared_memory = true (Local SHM capable)
    // Node 3: prefer_shared_memory = false (WebTransport only)
    auto conf1 = create_node_config("it16_node1", 34487, {}, 64, 128, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it16_node2", 34488, {"127.0.0.1:34487"}, 64, 128, 5000, 65536, 4096, true);
    auto conf3 = create_node_config("it16_node3", 34489, {"127.0.0.1:34487"}, 64, 128, 5000, 65536, 4096, false);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};
    auto start_conn = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_conn) < std::chrono::seconds(3))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) == 2) && (CommunicationTestAccess::connected_peers_count(node2) == 1) && (CommunicationTestAccess::connected_peers_count(node3) == 1))
            break;
    }

    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node1), 2u);

    // Broadcast from Node 1. Because Node 3 does NOT have local SHM enabled,
    // Node 1 must fallback to WebTransport so that Node 3 receives the complete payload over QUIC.
    std::vector<uint8_t> payload((100 * 1024), 0x55);
    EXPECT_TRUE(node1.broadcast("mixed/topology/broadcast", payload, ReliabilityMode::RELIABLE));

    std::optional<Message> message_node2;
    std::optional<Message> message_node3;

    auto start_message_time = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_message_time) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        if (!message_node2.has_value())
            message_node2 = node2.pop_message();
        if (!message_node3.has_value())
            message_node3 = node3.pop_message();
        if (message_node2.has_value() && message_node3.has_value())
            break;
    }

    ASSERT_TRUE(message_node2.has_value());
    EXPECT_EQ(message_node2->subject, "mixed/topology/broadcast");
    EXPECT_EQ(message_node2->payload_size, payload.size());
    EXPECT_EQ(std::memcmp(payload_view(*message_node2).data(), payload.data(), payload.size()), 0);

    ASSERT_TRUE(message_node3.has_value());
    EXPECT_EQ(message_node3->subject, "mixed/topology/broadcast");
    EXPECT_EQ(message_node3->payload_size, payload.size());
    EXPECT_EQ(std::memcmp(payload_view(*message_node3).data(), payload.data(), payload.size()), 0);
}

TEST(IntegrationSuite, SharedMemoryUnreliableModeDelivery)
{
    // Test unreliable mode over shared memory
    auto conf1 = create_node_config("it17_node1", 28491, {}, 64, 128, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it17_node2", 28492, {"127.0.0.1:28491"}, 64, 128, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    ASSERT_TRUE(wait_for_connections(nodes, 1, std::chrono::milliseconds(2000)));

    std::vector<uint8_t> payload((64 * 1024), 0x88);
    EXPECT_TRUE(node1.broadcast("shm/unreliable/telemetry", payload, ReliabilityMode::UNRELIABLE));

    std::optional<Message> message;
    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(5))
    {
        step_nodes(nodes, 1, 1);
        message = node2.pop_message();
        if (message.has_value())
            break;
    }

    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->subject, "shm/unreliable/telemetry");
    EXPECT_EQ(message->payload_size, payload.size());
    EXPECT_EQ(std::memcmp(payload_view(*message).data(), payload.data(), payload.size()), 0);
}

TEST(IntegrationSuite, SharedMemoryPeerCrashLeaseReclamation)
{
    // Configure Node 1 with 2MB capacity and two peers (Node 2 and Node 3)
    auto conf1 = create_node_config("it18_node1", 34493, {}, 2, 4, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it18_node2", 34494, {"127.0.0.1:34493"}, 2, 4, 5000, 65536, 4096, true);
    auto conf3 = create_node_config("it18_node3", 34495, {"127.0.0.1:34493"}, 2, 4, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};
    auto start_conn = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_conn) < std::chrono::seconds(3))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) == 2) && (CommunicationTestAccess::connected_peers_count(node2) == 1) && (CommunicationTestAccess::connected_peers_count(node3) == 1))
            break;
    }

    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node1), 2u);

    // Node 1 broadcasts 1.5MB (occupying >75% of 2MB buffer)
    std::vector<uint8_t> payload((1500 * 1024), 0x99);
    EXPECT_TRUE(node1.broadcast("shm/crash/payload1", payload, ReliabilityMode::RELIABLE));

    // Step only active nodes (Node 1 and Node 3) so Node 3 reads and acknowledges the message,
    // while Node 2 remains frozen without consuming or acknowledging its lease.
    std::vector<CommunicationManager *> active_nodes = {&node1, &node3};
    std::optional<Message> message3;
    auto start_read = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_read) < std::chrono::seconds(3))
    {
        step_nodes(active_nodes, 1, 1);
        if (!message3.has_value())
            message3 = node3.pop_message();
        if (message3.has_value())
            break;
    }
    ASSERT_TRUE(message3.has_value());

    // Step a few cycles so Node 1 processes Node 3's ACK
    step_nodes(active_nodes, 5, 1);

    // Node 2 has NOT acknowledged. Therefore, the buffer remains blocked by Node 2.
    // An immediate second 1.5MB broadcast will fail due to backpressure.
    EXPECT_FALSE(node1.broadcast("shm/crash/payload_blocked", payload, ReliabilityMode::RELIABLE));

    // Simulate Node 2 disconnecting: locate Node 2's session on Node 1 and disconnect it
    core::TransportHandle node2_wsi = core::TransportHandle::INVALID;
    for (std::unique_ptr<PeerSession> const &peer_session : CommunicationTestAccess::peer_sessions(node1))
    {
        if (!peer_session)
            continue;
        core::TransportHandle const connection_wsi = peer_session->transport_handle();
        (void)connection_wsi;
        if (peer_session && (peer_session->remote_identifier() == node2.node_identifier_bytes()))
        {
            node2_wsi = connection_wsi;
            break;
        }
    }
    ASSERT_NE(node2_wsi, core::TransportHandle::INVALID);

    // Trigger explicit disconnect and destruction cleanup on Node 1
    CommunicationTestAccess::handle_destroy(node1, node2_wsi);

    // Now that Node 2's session and leases were cleanly purged, the buffer is free.
    // The next 1.5MB broadcast immediately succeeds!
    EXPECT_TRUE(node1.broadcast("shm/crash/payload2", payload, ReliabilityMode::RELIABLE));
}

TEST(IntegrationSuite, MixedTopologyMultiNodeHubBroadcastWithSHMAndWebTransportPeers)
{
    // Hub Node 1 broadcasts simultaneously to local SHM peer (Node 2) and remote WebTransport peer (Node 3).
    // Because Node 3 is WebTransport-only, Node 1 must fallback to WebTransport slicing so both peers receive the message.
    auto conf1 = create_node_config("it19_node1", 35496, {}, 2, 4, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it19_node2", 35497, {"127.0.0.1:35496"}, 2, 4, 5000, 65536, 4096, true);
    auto conf3 = create_node_config("it19_node3", 35498, {"127.0.0.1:35496"}, 2, 4, 5000, 65536, 4096, false); // WT only

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};
    auto start_conn = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_conn) < std::chrono::seconds(4))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) == 2) && (CommunicationTestAccess::connected_peers_count(node2) == 1) && (CommunicationTestAccess::connected_peers_count(node3) == 1))
            break;
    }

    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node1), 2u);
    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node2), 1u);
    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node3), 1u);

    // Hub Node 1 broadcasts 100KB payload to all peers
    std::vector<uint8_t> payload_hub((100 * 1024), 0xAA);
    EXPECT_TRUE(node1.broadcast("mesh/hub/broadcast", payload_hub, ReliabilityMode::RELIABLE));

    std::optional<Message> message2;
    std::optional<Message> message3;
    auto start_fwd = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_fwd) < std::chrono::seconds(4))
    {
        step_nodes(nodes, 1, 1);
        if (!message2.has_value())
            message2 = node2.pop_message();
        if (!message3.has_value())
            message3 = node3.pop_message();
        if (message2.has_value() && message3.has_value())
            break;
    }

    ASSERT_TRUE(message2.has_value());
    EXPECT_EQ(message2->subject, "mesh/hub/broadcast");
    EXPECT_EQ(message2->payload_size, payload_hub.size());
    EXPECT_EQ(std::memcmp(payload_view(*message2).data(), payload_hub.data(), payload_hub.size()), 0);

    ASSERT_TRUE(message3.has_value());
    EXPECT_EQ(message3->subject, "mesh/hub/broadcast");
    EXPECT_EQ(message3->payload_size, payload_hub.size());
    EXPECT_EQ(std::memcmp(payload_view(*message3).data(), payload_hub.data(), payload_hub.size()), 0);

    // Split-horizon verification: Node 1 must NOT receive its own message back
    EXPECT_FALSE(node1.pop_message().has_value());
}

TEST(IntegrationSuite, SharedMemoryRingBufferCircularWraparoundSustainedStream)
{
    // Test sustained streaming over SHM where cumulative bytes sent exceed ring buffer size by many multiples.
    // 1 MB ring buffer, sending 20 messages of 200 KB each (total 4 MB sent through 1 MB ring).
    auto conf1 = create_node_config("it20_node1", 34499, {}, 1, 2, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it20_node2", 34500, {"127.0.0.1:34499"}, 1, 2, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    std::size_t const message_count = 20;
    std::size_t const message_size = (200 * 1024); // 200 KB

    for (std::size_t message_index = 0; message_index < message_count; ++message_index)
    {
        std::vector<uint8_t> payload(message_size, static_cast<uint8_t>((message_index & 0xFF)));
        std::string subject = ("shm/wrap/" + std::to_string(message_index));

        EXPECT_TRUE(node1.broadcast(subject, payload, ReliabilityMode::RELIABLE));

        // Step and pop immediately
        std::optional<Message> message;
        auto start = std::chrono::steady_clock::now();
        while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(2))
        {
            step_nodes(nodes, 1, 1);
            message = node2.pop_message();
            if (message.has_value())
                break;
        }

        ASSERT_TRUE(message.has_value());
        EXPECT_EQ(message->subject, subject);
        EXPECT_EQ(message->payload_size, message_size);
        EXPECT_EQ(payload_view(*message)[0], static_cast<uint8_t>((message_index & 0xFF)));
        EXPECT_EQ(payload_view(*message)[(message_size - 1)], static_cast<uint8_t>((message_index & 0xFF)));

        // Step once more so Node 1 receives ACK and clears reader lease
        step_nodes(nodes, 2, 1);
    }
}

TEST(IntegrationSuite, SharedMemoryPayloadExceedingArenaCapacityRejection)
{
    // A single message whose payload exceeds the entire ring buffer capacity must be rejected immediately,
    // protecting both sender and peer from impossible allocation or unbounded buffer overflow.
    // Sender arena capacity = 1 MB (1048576 bytes).
    auto conf1 = create_node_config("it21_node1", 34501, {}, 1, 2, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it21_node2", 34502, {"127.0.0.1:34501"}, 1, 2, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Attempt to broadcast 1.2 MB (exceeds 1 MB ring buffer limit)
    std::vector<uint8_t> oversized_payload((1200 * 1024), 0xEF);
    EXPECT_FALSE(node1.broadcast("shm/oversized", oversized_payload, ReliabilityMode::RELIABLE));

    // System must remain healthy: a normal 100 KB payload sent immediately after must succeed
    std::vector<uint8_t> normal_payload((100 * 1024), 0x42);
    EXPECT_TRUE(node1.broadcast("shm/healthy", normal_payload, ReliabilityMode::RELIABLE));

    std::optional<Message> message;
    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(2))
    {
        step_nodes(nodes, 1, 1);
        message = node2.pop_message();
        if (message.has_value())
            break;
    }

    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->subject, "shm/healthy");
    EXPECT_EQ(message->payload_size, normal_payload.size());
}

TEST(IntegrationSuite, SharedMemoryPeerDisconnectionAndReconnectionRenegotiation)
{
    // When a peer disconnects and reconnects, shared memory paths and descriptors must cleanly re-initialize
    // and subsequent zero-copy transmissions must succeed without descriptor leaks or path conflicts.
    auto conf1 = create_node_config("it22_node1", 34503, {}, 2, 4, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it22_node2", 34504, {"127.0.0.1:34503"}, 2, 4, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    std::unique_ptr<CommunicationManager> node2 = std::make_unique<CommunicationManager>(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, node2.get()};
    bool connected = wait_for_connections(nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Phase 1: Transmit message over SHM before disconnect
    std::vector<uint8_t> payload1((128 * 1024), 0x33);
    EXPECT_TRUE(node1.broadcast("shm/reconn/phase1", payload1, ReliabilityMode::RELIABLE));

    std::optional<Message> message1;
    auto start1 = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start1) < std::chrono::seconds(2))
    {
        step_nodes(nodes, 1, 1);
        message1 = node2->pop_message();
        if (message1.has_value())
            break;
    }
    ASSERT_TRUE(message1.has_value());
    EXPECT_EQ(message1->subject, "shm/reconn/phase1");

    // Drain ACK back to Node 1 so both sides complete phase 1
    step_nodes(nodes, 5, 1);

    // Phase 2: Disconnect Node 2 cleanly on Node 1 by destroying Node 2's session
    core::TransportHandle node2_wsi = core::TransportHandle::INVALID;
    for (std::unique_ptr<PeerSession> const &peer_session : CommunicationTestAccess::peer_sessions(node1))
    {
        if (!peer_session)
            continue;
        core::TransportHandle const connection_wsi = peer_session->transport_handle();
        (void)connection_wsi;
        if (peer_session && (peer_session->remote_identifier() == node2->node_identifier_bytes()))
        {
            node2_wsi = connection_wsi;
            break;
        }
    }
    ASSERT_NE(node2_wsi, core::TransportHandle::INVALID);
    CommunicationTestAccess::handle_destroy(node1, node2_wsi);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node1), 0u);

    // Destroy Node 2 instance
    node2.reset();

    // Phase 3: Create a fresh Node 2 instance reconnecting to Node 1
    node2 = std::make_unique<CommunicationManager>(conf2);
    nodes = {&node1, node2.get()};

    bool reconnected = wait_for_connections(nodes, 1, std::chrono::milliseconds(5000));
    ASSERT_TRUE(reconnected);

    // Drain any catch-up synchronization messages received during reconnection handshake
    auto drain_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - drain_start) < std::chrono::milliseconds(300))
    {
        step_nodes(nodes, 1, 1);
        (void)node2->pop_message();
    }

    // Phase 4: Transmit message over SHM after reconnection
    std::vector<uint8_t> payload2((128 * 1024), 0x77);
    EXPECT_TRUE(node1.broadcast("shm/reconn/phase2", payload2, ReliabilityMode::RELIABLE));

    std::optional<Message> message2;
    auto start2 = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start2) < std::chrono::seconds(2))
    {
        step_nodes(nodes, 1, 1);
        message2 = node2->pop_message();
        if (message2.has_value())
            break;
    }
    ASSERT_TRUE(message2.has_value());
    EXPECT_EQ(message2->subject, "shm/reconn/phase2");
    EXPECT_EQ(message2->payload_size, payload2.size());
    EXPECT_EQ(std::memcmp(payload_view(*message2).data(), payload2.data(), payload2.size()), 0);
}

TEST(IntegrationSuite, MixedTopologyBackpressureWhenPeerQueueSaturates)
{
    // In a mixed topology where one peer prefers shared memory and another falls back to WebTransport,
    // when any peer's pending packet queue saturates to maximum_pending_packets_per_peer,
    // subsequent broadcasts must be rejected with false, ensuring uniform backpressure.
    auto conf1 = create_node_config("it23_node1", 28505, {}, 1, 2, 5000, 65536, 2, true);
    auto conf2 = create_node_config("it23_node2", 28506, {"127.0.0.1:28505"}, 1, 2, 5000, 65536, 2, true);
    auto conf3 = create_node_config("it23_node3", 28507, {"127.0.0.1:28505"}, 1, 2, 5000, 65536, 2, false);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};
    auto start_conn = std::chrono::steady_clock::now();
    bool connected = false;
    while ((std::chrono::steady_clock::now() - start_conn) < std::chrono::milliseconds(5000))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) >= 2) && (CommunicationTestAccess::connected_peers_count(node2) >= 1) && (CommunicationTestAccess::connected_peers_count(node3) >= 1))
        {
            connected = true;
            break;
        }
    }
    ASSERT_TRUE(connected);

    std::vector<uint8_t> payload(1024, 0xAA);

    // Node 1 broadcasts messages without stepping to fill the peer pending queues (capacity = 2)
    EXPECT_TRUE(node1.broadcast("mixed/backpressure/1", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node1.broadcast("mixed/backpressure/2", payload, ReliabilityMode::RELIABLE));

    // Third broadcast must be rejected due to backpressure saturation
    EXPECT_FALSE(node1.broadcast("mixed/backpressure/3", payload, ReliabilityMode::RELIABLE));

    // Step all nodes and consume message 1 and message 2 on node 2 and node 3
    std::size_t n2_count = 0;
    std::size_t n3_count = 0;
    auto drain_start = std::chrono::steady_clock::now();
    while (((std::chrono::steady_clock::now() - drain_start) < std::chrono::seconds(2)) && ((n2_count < 2) || (n3_count < 2)))
    {
        step_nodes(nodes, 1, 1);
        if (node2.pop_message().has_value())
            n2_count++;
        if (node3.pop_message().has_value())
            n3_count++;
    }
    EXPECT_EQ(n2_count, 2u);
    EXPECT_EQ(n3_count, 2u);

    // Subsequent broadcast must now succeed after queues are drained
    EXPECT_TRUE(node1.broadcast("mixed/backpressure/recovered", payload, ReliabilityMode::RELIABLE));

    std::optional<Message> message2;
    std::optional<Message> message3;
    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(2))
    {
        step_nodes(nodes, 1, 1);
        if (!message2.has_value())
            message2 = node2.pop_message();
        if (!message3.has_value())
            message3 = node3.pop_message();
        if (message2.has_value() && message3.has_value())
            break;
    }
    ASSERT_TRUE(message2.has_value());
    ASSERT_TRUE(message3.has_value());
    EXPECT_EQ(message2->subject, "mixed/backpressure/recovered");
    EXPECT_EQ(message3->subject, "mixed/backpressure/recovered");
}

TEST(IntegrationSuite, SharedMemoryMultiPeerAsymmetricAckBackpressure)
{
    // When one local peer reads quickly but another local peer delays reading,
    // the sender's shared memory ring buffer must retain unacknowledged data until ALL peers acknowledge.
    // When buffer space is saturated by unacknowledged data, broadcasts must be rejected with backpressure.
    // Sender arena capacity = 1 MB (1048576 bytes).
    auto conf1 = create_node_config("it24_node1", 34508, {}, 1, 2, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it24_node2", 34509, {"127.0.0.1:34508"}, 1, 2, 5000, 65536, 4096, true);
    auto conf3 = create_node_config("it24_node3", 34510, {"127.0.0.1:34508"}, 1, 2, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> all_nodes = {&node1, &node2, &node3};
    auto start_conn = std::chrono::steady_clock::now();
    bool connected = false;
    while ((std::chrono::steady_clock::now() - start_conn) < std::chrono::milliseconds(5000))
    {
        step_nodes(all_nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) >= 2) && (CommunicationTestAccess::connected_peers_count(node2) >= 1) && (CommunicationTestAccess::connected_peers_count(node3) >= 1))
        {
            connected = true;
            break;
        }
    }
    ASSERT_TRUE(connected);

    // Broadcast message 1 (400 KB) and message 2 (400 KB) -> 800 KB allocated out of 1 MB
    std::vector<uint8_t> payload1((400 * 1024), 0x11);
    std::vector<uint8_t> payload2((400 * 1024), 0x22);
    EXPECT_TRUE(node1.broadcast("shm/asym/msg1", payload1, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node1.broadcast("shm/asym/msg2", payload2, ReliabilityMode::RELIABLE));

    // Step Node 1 and Node 2 only. Node 3 is NOT stepped (simulating a slow/stalled peer).
    std::vector<CommunicationManager *> fast_nodes = {&node1, &node2};
    std::optional<Message> message_node2_first;
    auto start_n2 = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_n2) < std::chrono::seconds(2))
    {
        step_nodes(fast_nodes, 1, 1);
        message_node2_first = node2.pop_message();
        if (message_node2_first.has_value())
            break;
    }
    ASSERT_TRUE(message_node2_first.has_value());
    EXPECT_EQ(message_node2_first->subject, "shm/asym/msg1");

    // Allow Node 1 to receive Node 2's lease ACK
    step_nodes(fast_nodes, 5, 1);

    // At this point, Node 2 has acknowledged Message 1, but Node 3 has not.
    // Node 1 cannot reclaim Message 1.
    // Attempting to broadcast Message 3 (400 KB) must be rejected because 800 KB + 400 KB > 1 MB.
    std::vector<uint8_t> payload3((400 * 1024), 0x33);
    EXPECT_FALSE(node1.broadcast("shm/asym/msg3", payload3, ReliabilityMode::RELIABLE));

    // Now step all nodes including Node 3 so Node 3 can read and acknowledge.
    std::optional<Message> message_node3_first;
    auto start_n3 = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_n3) < std::chrono::seconds(2))
    {
        step_nodes(all_nodes, 1, 1);
        if (!message_node3_first.has_value())
            message_node3_first = node3.pop_message();
        else
            break;
    }
    ASSERT_TRUE(message_node3_first.has_value());
    EXPECT_EQ(message_node3_first->subject, "shm/asym/msg1");

    // Drain remaining messages and allow Node 1 to process Node 3's ACKs
    while (node2.pop_message().has_value())
    {
    }
    while (node3.pop_message().has_value())
    {
    }
    step_nodes(all_nodes, 15, 1);

    // Now that Node 3 has acknowledged Message 1, the slot is freed and Message 3 broadcast succeeds
    EXPECT_TRUE(node1.broadcast("shm/asym/msg3", payload3, ReliabilityMode::RELIABLE));

    std::optional<Message> message_node2_third;
    std::optional<Message> message_node3_third;
    auto start_m3 = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start_m3) < std::chrono::seconds(2))
    {
        step_nodes(all_nodes, 1, 1);
        if (!message_node2_third.has_value())
            message_node2_third = node2.pop_message();
        if (!message_node3_third.has_value())
            message_node3_third = node3.pop_message();
        if (message_node2_third.has_value() && message_node3_third.has_value())
            break;
    }
    ASSERT_TRUE(message_node2_third.has_value());
    ASSERT_TRUE(message_node3_third.has_value());
    EXPECT_EQ(message_node2_third->subject, "shm/asym/msg3");
    EXPECT_EQ(message_node3_third->subject, "shm/asym/msg3");
}

TEST(IntegrationSuite, DynamicPeerJoinDuringActiveSharedMemoryOperation)
{
    // A third peer joining dynamically while shared memory transmission is already running between two peers
    // must negotiate descriptors correctly and immediately receive shared memory broadcasts.
    auto conf1 = create_node_config("it25_node1", 34511, {}, 2, 4, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it25_node2", 34512, {"127.0.0.1:34511"}, 2, 4, 5000, 65536, 4096, true);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> initial_nodes = {&node1, &node2};
    bool connected = wait_for_connections(initial_nodes, 1, std::chrono::milliseconds(2000));
    ASSERT_TRUE(connected);

    // Transmit initial message over SHM between Node 1 and Node 2
    std::vector<uint8_t> payload1((64 * 1024), 0x55);
    EXPECT_TRUE(node1.broadcast("shm/dynamic/phase1", payload1, ReliabilityMode::RELIABLE));

    std::optional<Message> message_phase1;
    auto start1 = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start1) < std::chrono::seconds(2))
    {
        step_nodes(initial_nodes, 1, 1);
        message_phase1 = node2.pop_message();
        if (message_phase1.has_value())
            break;
    }
    ASSERT_TRUE(message_phase1.has_value());
    EXPECT_EQ(message_phase1->subject, "shm/dynamic/phase1");

    // Complete ACK round-trip
    step_nodes(initial_nodes, 5, 1);

    // Dynamically instantiate Node 3 and connect to Node 1
    auto conf3 = create_node_config("it25_node3", 34513, {"127.0.0.1:34511"}, 2, 4, 5000, 65536, 4096, true);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> all_nodes = {&node1, &node2, &node3};
    auto start_conn3 = std::chrono::steady_clock::now();
    bool connected3 = false;
    while ((std::chrono::steady_clock::now() - start_conn3) < std::chrono::milliseconds(5000))
    {
        step_nodes(all_nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) >= 2) && (CommunicationTestAccess::connected_peers_count(node2) >= 1) && (CommunicationTestAccess::connected_peers_count(node3) >= 1))
        {
            connected3 = true;
            break;
        }
    }
    ASSERT_TRUE(connected3);

    // Drain any catch-up synchronization messages on Node 3
    auto drain_start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - drain_start) < std::chrono::milliseconds(300))
    {
        step_nodes(all_nodes, 1, 1);
        (void)node3.pop_message();
    }

    // Node 1 broadcasts message to all peers over SHM
    std::vector<uint8_t> payload2((64 * 1024), 0x77);
    EXPECT_TRUE(node1.broadcast("shm/dynamic/phase2", payload2, ReliabilityMode::RELIABLE));

    std::optional<Message> msg2_node2;
    std::optional<Message> msg2_node3;
    auto start2 = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start2) < std::chrono::seconds(2))
    {
        step_nodes(all_nodes, 1, 1);
        if (!msg2_node2.has_value())
            msg2_node2 = node2.pop_message();
        if (!msg2_node3.has_value())
            msg2_node3 = node3.pop_message();
        if (msg2_node2.has_value() && msg2_node3.has_value())
            break;
    }
    ASSERT_TRUE(msg2_node2.has_value());
    ASSERT_TRUE(msg2_node3.has_value());
    EXPECT_EQ(msg2_node2->subject, "shm/dynamic/phase2");
    EXPECT_EQ(msg2_node3->subject, "shm/dynamic/phase2");
    EXPECT_EQ(std::memcmp(payload_view(*msg2_node2).data(), payload2.data(), payload2.size()), 0);
    EXPECT_EQ(std::memcmp(payload_view(*msg2_node3).data(), payload2.data(), payload2.size()), 0);
}

TEST(IntegrationSuite, MixedTopologyDualDispatchSharedMemoryAndWebTransportParity)
{
    // In a mixed topology cluster, when a node broadcasts a message,
    // co-located local peers must receive the payload via zero-copy shared memory,
    // while remote peers must simultaneously receive the payload via WebTransport QUIC streams.
    // Both receivers must observe identical payloads with correct transport identification flags.
    auto conf1 = create_node_config("it26_node1", 28514, {}, 2, 4, 5000, 65536, 4096, true);
    auto conf2 = create_node_config("it26_node2", 28515, {"127.0.0.1:28514"}, 2, 4, 5000, 65536, 4096, true);
    auto conf3 = create_node_config("it26_node3", 28516, {"127.0.0.1:28514"}, 2, 4, 5000, 65536, 4096, false);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);
    CommunicationManager node3(conf3);

    std::vector<CommunicationManager *> nodes = {&node1, &node2, &node3};
    auto start_conn = std::chrono::steady_clock::now();
    bool connected = false;
    while ((std::chrono::steady_clock::now() - start_conn) < std::chrono::milliseconds(5000))
    {
        step_nodes(nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) >= 2) && (CommunicationTestAccess::connected_peers_count(node2) >= 1) && (CommunicationTestAccess::connected_peers_count(node3) >= 1))
        {
            connected = true;
            break;
        }
    }
    ASSERT_TRUE(connected);

    std::vector<uint8_t> payload((128 * 1024));
    for (std::size_t iteration_index = 0; iteration_index < payload.size(); ++iteration_index)
        payload[iteration_index] = static_cast<uint8_t>(((iteration_index ^ 0xA5) & 0xFF));

    EXPECT_TRUE(node1.broadcast("dual_dispatch/parity", payload, ReliabilityMode::RELIABLE));

    std::optional<Message> message2;
    std::optional<Message> message3;

    auto start = std::chrono::steady_clock::now();
    while ((std::chrono::steady_clock::now() - start) < std::chrono::seconds(3))
    {
        step_nodes(nodes, 1, 1);
        if (!message2.has_value())
            message2 = node2.pop_message();
        if (!message3.has_value())
            message3 = node3.pop_message();
        if (message2.has_value() && message3.has_value())
            break;
    }

    ASSERT_TRUE(message2.has_value());
    ASSERT_TRUE(message3.has_value());

    // Verify correct subjects and payloads
    EXPECT_EQ(message2->subject, "dual_dispatch/parity");
    EXPECT_EQ(message3->subject, "dual_dispatch/parity");
    EXPECT_EQ(message2->payload_size, payload.size());
    EXPECT_EQ(message3->payload_size, payload.size());
    EXPECT_EQ(std::memcmp(payload_view(*message2).data(), payload.data(), payload.size()), 0);
    EXPECT_EQ(std::memcmp(payload_view(*message3).data(), payload.data(), payload.size()), 0);

    // Verify dual-dispatch transport mechanism internally:
    // Node 2 is a co-located local peer and received via zero-copy shared memory
    EXPECT_GT(CommunicationTestAccess::total_shared_memory_messages_received(node2), 0u);

    // Node 3 is a WebTransport peer (prefer_shared_memory = false) and received via wire streams
    EXPECT_EQ(CommunicationTestAccess::total_shared_memory_messages_received(node3), 0u);
}

TEST(IntegrationSuite, PublicCommunicationFacadeEndToEndExchange)
{
    std::string const receiver_address = "127.0.0.1:28027";
    auto const receiver_configuration = create_node_config("it27_receiver", 28027, {});
    auto const sender_configuration = create_node_config("it27_sender", 28028, {receiver_address});

    Communication receiver_node(receiver_configuration);
    Communication sender_node(sender_configuration);

    NodeIdentifier const sender_identifier = sender_node.node_identifier();
    NodeIdentifier const receiver_identifier = receiver_node.node_identifier();
    EXPECT_NE(sender_identifier, NodeIdentifier{});
    EXPECT_NE(receiver_identifier, NodeIdentifier{});
    EXPECT_NE(sender_identifier, receiver_identifier);

    // 1. Verify public edge case input rejections
    EXPECT_FALSE(sender_node.broadcast("", "empty_subject"));
    std::string const oversized_subject((MAXIMUM_SUBJECT_LENGTH + 1), 'x');
    EXPECT_FALSE(sender_node.broadcast(oversized_subject, "oversized_subject"));
    EXPECT_FALSE(sender_node.broadcast("valid/topic", static_cast<void const *>(nullptr), 32));
    EXPECT_FALSE(receiver_node.pop_message().has_value());

    // Connect peers
    for (std::size_t iteration = 0; iteration < 20; ++iteration)
    {
        sender_node.process(10);
        receiver_node.process(10);
    }

    // 2. Test string view broadcast overload
    std::string_view const string_view_payload = "string_view_content_exchange";
    EXPECT_TRUE(sender_node.broadcast("public/string_view", string_view_payload, ReliabilityMode::RELIABLE));

    bool received_string = false;
    for (std::size_t iteration = 0; (iteration < 40) && !received_string; ++iteration)
    {
        sender_node.process(10);
        receiver_node.process(10);
        auto message_container = receiver_node.pop_message();
        if (message_container.has_value())
        {
            received_string = true;
            EXPECT_EQ(message_container->subject, "public/string_view");
            EXPECT_EQ(message_container->source_node_identifier, sender_identifier);
            EXPECT_EQ(message_container->text(), string_view_payload);
            EXPECT_NE(message_container->data(), nullptr);
            EXPECT_EQ(message_container->payload_size, string_view_payload.size());
        }
    }
    EXPECT_TRUE(received_string);

    // 3. Test byte vector broadcast overload
    std::vector<uint8_t> const vector_payload = {0xDE, 0xAD, 0xBE, 0xEF};
    EXPECT_TRUE(sender_node.broadcast("public/vector", vector_payload, ReliabilityMode::RELIABLE));

    bool received_vector = false;
    for (std::size_t iteration = 0; (iteration < 40) && !received_vector; ++iteration)
    {
        sender_node.process(10);
        receiver_node.process(10);
        auto message_container = receiver_node.pop_message();
        if (message_container.has_value())
        {
            received_vector = true;
            EXPECT_EQ(message_container->subject, "public/vector");
            EXPECT_EQ(message_container->payload_size, vector_payload.size());
            EXPECT_EQ(std::memcmp(message_container->data(), vector_payload.data(), vector_payload.size()), 0);
        }
    }
    EXPECT_TRUE(received_vector);

    // 4. Test raw buffer broadcast overload
    uint8_t const raw_data[] = {1, 2, 3, 4, 5, 6, 7, 8};
    EXPECT_TRUE(sender_node.broadcast("public/raw", raw_data, sizeof(raw_data), ReliabilityMode::RELIABLE));

    bool received_raw = false;
    for (std::size_t iteration = 0; (iteration < 40) && !received_raw; ++iteration)
    {
        sender_node.process(10);
        receiver_node.process(10);
        auto message_container = receiver_node.pop_message();
        if (message_container.has_value())
        {
            received_raw = true;
            EXPECT_EQ(message_container->subject, "public/raw");
            EXPECT_EQ(message_container->payload_size, sizeof(raw_data));
            EXPECT_EQ(std::memcmp(message_container->data(), raw_data, sizeof(raw_data)), 0);
        }
    }
    EXPECT_TRUE(received_raw);
}

TEST(IntegrationSuite, EstablishedConnectionSurvivesBeyondHandshakeTimeout)
{
    auto conf1 = create_node_config("it_soak_node1", 34535, {});
    auto conf2 = create_node_config("it_soak_node2", 34536, {"127.0.0.1:34535"});

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    ASSERT_TRUE(wait_for_connections(nodes, 1, std::chrono::milliseconds(2000)));

    // Keep both nodes serviced for longer than the default handshake timeout (10 seconds)
    auto const soak_deadline = (std::chrono::steady_clock::now() + std::chrono::seconds(13));
    while (std::chrono::steady_clock::now() < soak_deadline)
        step_nodes(nodes, 1, 10);

    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node1), 1u);
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node2), 1u);

    std::vector<uint8_t> payload(64, 0x5A);
    EXPECT_TRUE(node1.broadcast("soak/after_timeout", payload, ReliabilityMode::RELIABLE));

    std::optional<Message> received_message;
    for (std::size_t iteration_index = 0; (iteration_index < 200) && !received_message.has_value(); ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        received_message = node2.pop_message();
    }
    ASSERT_TRUE(received_message.has_value());
    EXPECT_EQ(received_message->subject, "soak/after_timeout");
}

/**
 * @brief Verify that persistent multi-lane stream pooling reuses open child streams and preserves per-subject FIFO order.
 */
TEST(IntegrationSuite, PersistentReliableStreamPoolMultiSubjectExchange)
{
    auto conf1 = create_node_config("it_pool4_node1", 34537, {}, 64, 128, 5000, 65536, 65536, false, 4);
    auto conf2 = create_node_config("it_pool4_node2", 34538, {"127.0.0.1:34537"}, 64, 128, 5000, 65536, 65536, false, 4);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    ASSERT_TRUE(wait_for_connections(nodes, 1, std::chrono::milliseconds(2000)));

    auto const find_primary_session_handle_for_subject = [&node1](std::string const &subject) -> core::TransportHandle
    {
        auto const &sessions = CommunicationTestAccess::peer_sessions(node1);
        if (sessions.empty())
            return core::TransportHandle::INVALID;
        PeerSession *const session = sessions.front().get();
        if (session == nullptr)
            return core::TransportHandle::INVALID;
        core::LeasedBuffer probe_leased_buffer{};
        MessageDescriptor const probe_descriptor(std::move(probe_leased_buffer), 0U, 64U, 1U, nullptr, 1ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, subject, NodeIdentifier{});
        std::size_t const lane_index = session->resolve_lane_index(probe_descriptor);
        return session->reliable_stream_lane(lane_index).stream_handle;
    };

    // Send an initial message on stream/alpha to open its persistent lane and capture its handle
    std::vector<uint8_t> const seed_payload(128, 0xA1);
    EXPECT_TRUE(node1.broadcast("stream/alpha", seed_payload, ReliabilityMode::RELIABLE));

    std::optional<Message> seed_received;
    for (std::size_t iteration_index = 0; (iteration_index < 100) && !seed_received.has_value(); ++iteration_index)
    {
        step_nodes(nodes, 1, 1);
        seed_received = node2.pop_message();
    }
    ASSERT_TRUE(seed_received.has_value());
    EXPECT_EQ(seed_received->subject, "stream/alpha");

    core::TransportHandle const initial_alpha_stream = find_primary_session_handle_for_subject("stream/alpha");
    ASSERT_NE(initial_alpha_stream, core::TransportHandle::INVALID);

    // Exchange reliable multi-message traffic across 6 distinct subjects
    std::vector<std::string> const subjects = {"stream/alpha", "stream/beta", "stream/gamma", "stream/delta", "stream/epsilon", "stream/zeta"};
    constexpr std::size_t MESSAGES_PER_SUBJECT = 4;
    for (std::size_t message_index = 0; message_index < MESSAGES_PER_SUBJECT; ++message_index)
    {
        for (std::string const &subject : subjects)
        {
            std::vector<uint8_t> payload(4096, static_cast<uint8_t>(message_index));
            payload[0] = static_cast<uint8_t>(message_index);
            payload[1] = static_cast<uint8_t>(subject.back());
            EXPECT_TRUE(node1.broadcast(subject, payload, ReliabilityMode::RELIABLE));
        }
    }

    std::unordered_map<std::string, std::size_t> next_expected_index_by_subject;
    for (std::string const &subject : subjects)
        next_expected_index_by_subject[subject] = 0;

    std::size_t const total_expected_messages = (subjects.size() * MESSAGES_PER_SUBJECT);
    std::size_t received_count = 0;
    auto const deadline = (std::chrono::steady_clock::now() + std::chrono::seconds(10));
    while ((received_count < total_expected_messages) && (std::chrono::steady_clock::now() < deadline))
    {
        step_nodes(nodes, 1, 1);
        while (std::optional<Message> incoming = node2.pop_message())
        {
            ASSERT_GT(incoming->payload_size, 2u);
            auto const expected_iterator = next_expected_index_by_subject.find(incoming->subject);
            ASSERT_NE(expected_iterator, next_expected_index_by_subject.end());
            EXPECT_EQ(incoming->data()[0], static_cast<uint8_t>(expected_iterator->second));
            EXPECT_EQ(incoming->data()[1], static_cast<uint8_t>(incoming->subject.back()));
            ++expected_iterator->second;
            ++received_count;
        }
    }
    EXPECT_EQ(received_count, total_expected_messages);

    // Same lane handle must stay open and reused for subsequent messages on stream/alpha
    core::TransportHandle const final_alpha_stream = find_primary_session_handle_for_subject("stream/alpha");
    EXPECT_EQ(final_alpha_stream, initial_alpha_stream);

    auto const &sessions = CommunicationTestAccess::peer_sessions(node1);
    ASSERT_FALSE(sessions.empty());
    PeerSession const *const sender_session = sessions.front().get();
    ASSERT_NE(sender_session, nullptr);
    EXPECT_EQ(sender_session->reliable_stream_pool_size(), 4u);
    EXPECT_GT(sender_session->active_stream_handles().size(), 1u);
    EXPECT_LE(sender_session->active_stream_handles().size(), 4u);
}

/**
 * @brief Verify that a >2.5 MiB multi-message burst over a single persistent stream maintains QUIC flow control.
 */
TEST(IntegrationSuite, PersistentReliableStreamSustainedMultiMegabyteBurst)
{
    auto conf1 = create_node_config("it_pool1_burst_node1", 34539, {}, 64, 128, 5000, 65536, 65536, false, 1);
    auto conf2 = create_node_config("it_pool1_burst_node2", 34540, {"127.0.0.1:34539"}, 64, 128, 5000, 65536, 65536, false, 1);

    CommunicationManager node1(conf1);
    CommunicationManager node2(conf2);

    std::vector<CommunicationManager *> nodes = {&node1, &node2};
    ASSERT_TRUE(wait_for_connections(nodes, 1, std::chrono::milliseconds(2000)));

    constexpr std::size_t MESSAGE_COUNT = 20;
    constexpr std::size_t MESSAGE_PAYLOAD_BYTES = (150 * 1024);

    // Send an initial message so the single persistent lane opens and can be captured
    std::vector<uint8_t> initial_payload(MESSAGE_PAYLOAD_BYTES, 0x00);
    EXPECT_TRUE(node1.broadcast("burst/persistent", initial_payload, ReliabilityMode::RELIABLE));

    std::vector<std::size_t> received_indices;
    auto const first_deadline = (std::chrono::steady_clock::now() + std::chrono::seconds(5));
    while (received_indices.empty() && (std::chrono::steady_clock::now() < first_deadline))
    {
        step_nodes(nodes, 1, 1);
        if (std::optional<Message> incoming = node2.pop_message())
        {
            ASSERT_EQ(incoming->subject, "burst/persistent");
            ASSERT_EQ(incoming->payload_size, MESSAGE_PAYLOAD_BYTES);
            received_indices.push_back(incoming->data()[0]);
        }
    }
    ASSERT_EQ(received_indices.size(), 1u);

    auto const &sessions = CommunicationTestAccess::peer_sessions(node1);
    ASSERT_FALSE(sessions.empty());
    PeerSession const *const sender_session = sessions.front().get();
    ASSERT_NE(sender_session, nullptr);
    ASSERT_EQ(sender_session->reliable_stream_pool_size(), 1u);
    core::TransportHandle const persistent_stream_handle = sender_session->reliable_stream_lane(0).stream_handle;
    ASSERT_NE(persistent_stream_handle, core::TransportHandle::INVALID);

    // Stream 19 more 150 KB messages (= 3.0 MB cumulative across one non-FIN child stream)
    for (std::size_t message_index = 1; message_index < MESSAGE_COUNT; ++message_index)
    {
        std::vector<uint8_t> payload(MESSAGE_PAYLOAD_BYTES, static_cast<uint8_t>(message_index));
        EXPECT_TRUE(node1.broadcast("burst/persistent", payload, ReliabilityMode::RELIABLE));
    }

    auto const burst_deadline = (std::chrono::steady_clock::now() + std::chrono::seconds(30));
    while ((received_indices.size() < MESSAGE_COUNT) && (std::chrono::steady_clock::now() < burst_deadline))
    {
        step_nodes(nodes, 2, 1);
        while (std::optional<Message> incoming = node2.pop_message())
        {
            ASSERT_EQ(incoming->subject, "burst/persistent");
            ASSERT_EQ(incoming->payload_size, MESSAGE_PAYLOAD_BYTES);
            EXPECT_EQ(incoming->data()[(MESSAGE_PAYLOAD_BYTES - 1)], incoming->data()[0]);
            received_indices.push_back(incoming->data()[0]);
        }
    }

    ASSERT_EQ(received_indices.size(), MESSAGE_COUNT);
    for (std::size_t expected_index = 0; expected_index < MESSAGE_COUNT; ++expected_index)
        EXPECT_EQ(received_indices[expected_index], expected_index);

    EXPECT_EQ(sender_session->reliable_stream_lane(0).stream_handle, persistent_stream_handle);
    EXPECT_EQ(sender_session->active_stream_handles().size(), 1u);
}

/**
 * @brief Verify end-to-end unknown_peers rejection when disallowed and directional subject limit enforcement when allowed.
 */
TEST(IntegrationSuite, UnknownPeersPolicyRejectAndLimitEnforcement)
{
    // Part 1: Reject unknown inbound peers while accepting configured known peers.
    std::filesystem::path const deny_config = create_node_config("it_unknown_deny_node1", 34541, {"127.0.0.1:34542"}, 64U, 128U, 5000U, 65536U, 65536U, false, 4U, false);
    {
        std::ofstream append_stream(deny_config, std::ios::app);
        append_stream << "unknown_peers:\n"
                      << "  allowed: false\n";
    }
    auto const known_config = create_node_config("it_unknown_known_node2", 34542, {"127.0.0.1:34541"});
    auto const stranger_config = create_node_config("it_unknown_stranger_node3", 34543, {"127.0.0.1:34541"});

    CommunicationManager node1(deny_config);
    CommunicationManager node2(known_config);
    CommunicationManager node3(stranger_config);

    std::vector<CommunicationManager *> reject_nodes = {&node1, &node2, &node3};
    auto const reject_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(1500));
    bool known_connected = false;
    while (std::chrono::steady_clock::now() < reject_deadline)
    {
        step_nodes(reject_nodes, 1, 1);
        if ((CommunicationTestAccess::connected_peers_count(node1) == 1u) && (CommunicationTestAccess::connected_peers_count(node2) == 1u))
            known_connected = true;
        if (known_connected && (CommunicationTestAccess::connected_peers_count(node3) == 0u) && ((std::chrono::steady_clock::now() + std::chrono::milliseconds(900)) < reject_deadline))
            break;
    }

    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node1), 1u);
    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node2), 1u);
    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node3), 0u);

    std::vector<uint8_t> const known_payload = {0x42U, 0x43U};
    EXPECT_TRUE(node2.broadcast("known/greeting", known_payload, ReliabilityMode::RELIABLE));
    std::optional<Message> received_from_known;
    for (std::size_t iteration_index = 0; iteration_index < 100; ++iteration_index)
    {
        step_nodes(reject_nodes, 1, 1);
        received_from_known = node1.pop_message();
        if (received_from_known.has_value())
            break;
    }
    ASSERT_TRUE(received_from_known.has_value());
    EXPECT_EQ(received_from_known->subject, "known/greeting");
    EXPECT_EQ(CommunicationTestAccess::connected_peers_count(node3), 0u);
    EXPECT_FALSE(node3.broadcast("stranger/blocked", known_payload, ReliabilityMode::RELIABLE));

    // Part 2: Accept unknown inbound peers when allowed and enforce directional unknown_peers.limit rules.
    std::filesystem::path const limit_config = create_node_config("it_unknown_limit_node4", 34544, {}, 64U, 128U, 5000U, 65536U, 65536U, false, 4U, false);
    {
        std::ofstream append_stream(limit_config, std::ios::app);
        append_stream << "unknown_peers:\n"
                      << "  allowed: true\n"
                      << "  limit:\n"
                      << "    incoming:\n"
                      << "      allow:\n"
                      << "        - \"unknown/in\"\n"
                      << "    outgoing:\n"
                      << "      allow:\n"
                      << "        - \"unknown/out\"\n";
    }
    auto const dialer_config = create_node_config("it_unknown_dialer_node5", 34545, {"127.0.0.1:34544"});

    CommunicationManager node4(limit_config);
    CommunicationManager node5(dialer_config);

    std::vector<CommunicationManager *> limit_nodes = {&node4, &node5};
    ASSERT_TRUE(wait_for_connections(limit_nodes, 1, std::chrono::milliseconds(2000)));

    EXPECT_TRUE(node5.broadcast("blocked/in", known_payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node5.broadcast("unknown/in", known_payload, ReliabilityMode::RELIABLE));
    EXPECT_FALSE(node4.broadcast("blocked/out", known_payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node4.broadcast("unknown/out", known_payload, ReliabilityMode::RELIABLE));

    std::optional<Message> received_node4;
    std::optional<Message> received_node5;
    for (std::size_t iteration_index = 0; iteration_index < 100; ++iteration_index)
    {
        step_nodes(limit_nodes, 1, 1);
        if (!received_node4.has_value())
            received_node4 = node4.pop_message();
        if (!received_node5.has_value())
            received_node5 = node5.pop_message();
        if (received_node4.has_value() && received_node5.has_value())
            break;
    }

    ASSERT_TRUE(received_node4.has_value());
    EXPECT_EQ(received_node4->subject, "unknown/in");
    ASSERT_TRUE(received_node5.has_value());
    EXPECT_EQ(received_node5->subject, "unknown/out");

    step_nodes(limit_nodes, 15, 1);
    EXPECT_FALSE(node4.pop_message().has_value());
    EXPECT_FALSE(node5.pop_message().has_value());
}

/**
 * @brief Verify end-to-end regex and literal subject filtering across incoming, passing, and outgoing mesh paths.
 */
TEST(IntegrationSuite, SubjectFilterRegexEnforcementAcrossMesh)
{
    std::filesystem::path const hub_configuration_path = (std::filesystem::temp_directory_path() / "sss_test_it_regex_hub.yaml");
    {
        std::ofstream configuration_stream(hub_configuration_path, std::ios::trunc);
        configuration_stream << "communication:\n"
                             << "  listen_port: 34546\n"
                             << "  listen_address: \"127.0.0.1\"\n"
                             << "  prefer_shared_memory: false\n"
                             << "  known_peers:\n"
                             << "    - hostname: \"127.0.0.1\"\n"
                             << "      port: 34547\n"
                             << "      limit:\n"
                             << "        incoming:\n"
                             << "          allow:\n"
                             << "            - regex: \"^sensor/[0-9]+$\"\n"
                             << "        passing:\n"
                             << "          strict: true\n"
                             << "          disallow:\n"
                             << "            - regex: \"^internal/secret.*$\"\n"
                             << "        outgoing:\n"
                             << "          allow:\n"
                             << "            - regex: \"^cmd/(start|stop)$\"\n"
                             << "            - \"ping.exact\"\n"
                             << "  unknown_peers:\n"
                             << "    allowed: true\n"
                             << "    limit:\n"
                             << "      incoming:\n"
                             << "        allow:\n"
                             << "          - regex: \"^public/.*$\"\n"
                             << "          - regex: \"^internal/secret.*$\"\n"
                             << "      passing:\n"
                             << "        strict: true\n"
                             << "        allow:\n"
                             << "          - regex: \"^sensor/.*$\"\n"
                             << "      outgoing:\n"
                             << "        allow:\n"
                             << "          - regex: \"^broadcast/(?i)alert$\"\n";
    }
    auto const known_configuration_path = create_node_config("it_regex_known_node2", 34547, {"127.0.0.1:34546"});
    auto const unknown_configuration_path = create_node_config("it_regex_unknown_node3", 34548, {"127.0.0.1:34546"});

    CommunicationManager node1(hub_configuration_path);
    CommunicationManager node2(known_configuration_path);
    CommunicationManager node3(unknown_configuration_path);

    std::vector<CommunicationManager *> all_nodes = {&node1, &node2, &node3};
    auto const deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(3000));
    while (std::chrono::steady_clock::now() < deadline)
    {
        step_nodes(all_nodes, 1, 1);
        if (((CommunicationTestAccess::connected_peers_count(node1) == 2U) && (CommunicationTestAccess::connected_peers_count(node2) == 1U)) && (CommunicationTestAccess::connected_peers_count(node3) == 1U))
            break;
    }

    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node1), 2U);
    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node2), 1U);
    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(node3), 1U);

    std::vector<uint8_t> const payload = {0x11U, 0x22U};

    // Outgoing regex + literal exactness on node1.
    EXPECT_FALSE(node1.broadcast("cmd/pause", payload, ReliabilityMode::RELIABLE));
    EXPECT_FALSE(node1.broadcast("pingXexact", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node1.broadcast("cmd/start", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node1.broadcast("ping.exact", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node1.broadcast("broadcast/ALERT", payload, ReliabilityMode::RELIABLE));

    // Incoming + passing regex filters from known peer (node2) and unknown peer (node3).
    EXPECT_TRUE(node2.broadcast("sensor/alpha", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node2.broadcast("sensor/42", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node3.broadcast("blocked/by/unknown", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node3.broadcast("internal/secret/key", payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(node3.broadcast("public/note", payload, ReliabilityMode::RELIABLE));

    std::vector<std::string> node1_subjects;
    std::vector<std::string> node2_subjects;
    std::vector<std::string> node3_subjects;

    auto const drain_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(1500));
    while (std::chrono::steady_clock::now() < drain_deadline)
    {
        step_nodes(all_nodes, 1, 1);
        for (std::optional<Message> message = node1.pop_message(); message.has_value(); message = node1.pop_message())
            node1_subjects.push_back(message.value().subject);
        for (std::optional<Message> message = node2.pop_message(); message.has_value(); message = node2.pop_message())
            node2_subjects.push_back(message.value().subject);
        for (std::optional<Message> message = node3.pop_message(); message.has_value(); message = node3.pop_message())
            node3_subjects.push_back(message.value().subject);

        if (((node1_subjects.size() >= 3U) && (node2_subjects.size() >= 3U)) && (node3_subjects.size() >= 2U))
            break;
    }

    step_nodes(all_nodes, 15, 1);
    for (std::optional<Message> message = node1.pop_message(); message.has_value(); message = node1.pop_message())
        node1_subjects.push_back(message.value().subject);
    for (std::optional<Message> message = node2.pop_message(); message.has_value(); message = node2.pop_message())
        node2_subjects.push_back(message.value().subject);
    for (std::optional<Message> message = node3.pop_message(); message.has_value(); message = node3.pop_message())
        node3_subjects.push_back(message.value().subject);

    EXPECT_EQ(node1_subjects.size(), 3U);
    EXPECT_NE(std::find(node1_subjects.begin(), node1_subjects.end(), "sensor/42"), node1_subjects.end());
    EXPECT_NE(std::find(node1_subjects.begin(), node1_subjects.end(), "internal/secret/key"), node1_subjects.end());
    EXPECT_NE(std::find(node1_subjects.begin(), node1_subjects.end(), "public/note"), node1_subjects.end());

    EXPECT_EQ(node2_subjects.size(), 3U);
    EXPECT_NE(std::find(node2_subjects.begin(), node2_subjects.end(), "cmd/start"), node2_subjects.end());
    EXPECT_NE(std::find(node2_subjects.begin(), node2_subjects.end(), "ping.exact"), node2_subjects.end());
    EXPECT_NE(std::find(node2_subjects.begin(), node2_subjects.end(), "public/note"), node2_subjects.end());

    EXPECT_EQ(node3_subjects.size(), 2U);
    EXPECT_NE(std::find(node3_subjects.begin(), node3_subjects.end(), "broadcast/ALERT"), node3_subjects.end());
    EXPECT_NE(std::find(node3_subjects.begin(), node3_subjects.end(), "sensor/42"), node3_subjects.end());

    std::error_code remove_error;
    std::filesystem::remove(hub_configuration_path, remove_error);
}

/**
 * @brief Verify the QUIC UDP listener stays alive and accepts new peers after an idle period following disconnect.
 */
TEST(IntegrationSuite, ListenerSurvivesIdlePeriodAfterLastPeerDisconnects)
{
    auto const server_configuration = create_node_config("it_listener_server", 34549, {}, 2, 4, 5000, 65536, 4096, false);
    auto const first_client_configuration = create_node_config("it_listener_client_first", 34550, {"127.0.0.1:34549"}, 2, 4, 5000, 65536, 4096, false);
    auto const second_client_configuration = create_node_config("it_listener_client_second", 34551, {"127.0.0.1:34549"}, 2, 4, 5000, 65536, 4096, false);

    CommunicationManager server_node(server_configuration);
    std::unique_ptr<CommunicationManager> first_client_node = std::make_unique<CommunicationManager>(first_client_configuration);

    std::vector<CommunicationManager *> first_nodes = {&server_node, first_client_node.get()};
    ASSERT_TRUE(wait_for_connections(first_nodes, 1, std::chrono::milliseconds(5000)));

    std::vector<uint8_t> const first_payload = {0x10U, 0x20U, 0x30U};
    EXPECT_TRUE(first_client_node->broadcast("listener/phase1", first_payload, ReliabilityMode::RELIABLE));

    std::optional<Message> first_message;
    auto const first_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(2000));
    while (std::chrono::steady_clock::now() < first_deadline)
    {
        step_nodes(first_nodes, 1, 1);
        first_message = server_node.pop_message();
        if (first_message.has_value())
            break;
    }
    ASSERT_TRUE(first_message.has_value());
    EXPECT_EQ(first_message.value().subject, "listener/phase1");

    core::TransportHandle first_client_handle = core::TransportHandle::INVALID;
    for (std::unique_ptr<PeerSession> const &peer_session : CommunicationTestAccess::peer_sessions(server_node))
    {
        if ((peer_session != nullptr) && (peer_session->remote_identifier() == first_client_node->node_identifier_bytes()))
        {
            first_client_handle = peer_session->transport_handle();
            break;
        }
    }
    ASSERT_NE(first_client_handle, core::TransportHandle::INVALID);

    CommunicationTestAccess::network_reactor(server_node).disconnect(first_client_handle);
    first_client_node.reset();

    std::vector<CommunicationManager *> server_only = {&server_node};
    auto const disconnect_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(3000));
    while (std::chrono::steady_clock::now() < disconnect_deadline)
    {
        step_nodes(server_only, 1, 10);
        if ((CommunicationTestAccess::connected_peers_count(server_node) == 0U) && !CommunicationTestAccess::network_reactor(server_node).is_active_handle(first_client_handle))
            break;
    }
    ASSERT_EQ(CommunicationTestAccess::connected_peers_count(server_node), 0U);
    ASSERT_FALSE(CommunicationTestAccess::network_reactor(server_node).is_active_handle(first_client_handle));

    // Stay idle longer than libwebsockets default 5-second keepalive_timeout.
    auto const idle_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(6000));
    while (std::chrono::steady_clock::now() < idle_deadline)
        step_nodes(server_only, 1, 20);

    std::unique_ptr<CommunicationManager> second_client_node = std::make_unique<CommunicationManager>(second_client_configuration);
    std::vector<CommunicationManager *> second_nodes = {&server_node, second_client_node.get()};
    ASSERT_TRUE(wait_for_connections(second_nodes, 1, std::chrono::milliseconds(5000)));

    std::vector<uint8_t> const second_payload = {0x40U, 0x50U, 0x60U};
    EXPECT_TRUE(second_client_node->broadcast("listener/phase2", second_payload, ReliabilityMode::RELIABLE));

    std::optional<Message> second_message;
    auto const second_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(2000));
    while (std::chrono::steady_clock::now() < second_deadline)
    {
        step_nodes(second_nodes, 1, 1);
        second_message = server_node.pop_message();
        if (second_message.has_value())
            break;
    }
    ASSERT_TRUE(second_message.has_value());
    EXPECT_EQ(second_message.value().subject, "listener/phase2");
    EXPECT_EQ(second_message.value().payload_size, second_payload.size());
}

/**
 * @brief Verify an unresponsive peer during a large reliable transfer does not spin CPU in retransmission loops.
 */
TEST(IntegrationSuite, UnresponsivePeerDuringLargeTransferDoesNotSpinCpu)
{
    auto const server_configuration = create_node_config("it_unresponsive_server", 34552, {}, 8, 16, 5000, 65536, 4096, false);
    auto const client_configuration = create_node_config("it_unresponsive_client", 34553, {"127.0.0.1:34552"}, 8, 16, 5000, 65536, 4096, false);

    CommunicationManager server_node(server_configuration);
    CommunicationManager client_node(client_configuration);

    std::vector<CommunicationManager *> connected_nodes = {&server_node, &client_node};
    ASSERT_TRUE(wait_for_connections(connected_nodes, 1, std::chrono::milliseconds(5000)));

    std::vector<uint8_t> const warmup_payload = {0xAAU, 0xBBU, 0xCCU, 0xDDU};
    ASSERT_TRUE(server_node.broadcast("burst/warmup", warmup_payload, ReliabilityMode::RELIABLE));

    std::optional<Message> warmup_message;
    auto const warmup_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(2000));
    while (std::chrono::steady_clock::now() < warmup_deadline)
    {
        step_nodes(connected_nodes, 1, 1);
        warmup_message = client_node.pop_message();
        if (warmup_message.has_value())
            break;
    }
    ASSERT_TRUE(warmup_message.has_value());
    EXPECT_EQ(warmup_message.value().subject, "burst/warmup");

    std::vector<uint8_t> const large_payload((2ULL * 1024ULL * 1024ULL), 0x5AU);
    ASSERT_TRUE(server_node.broadcast("burst/unresponsive", large_payload, ReliabilityMode::RELIABLE));

    // Stop servicing client_node while keeping its UDP socket bound so acknowledgments cease silently.
    auto const settle_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(600));
    while (std::chrono::steady_clock::now() < settle_deadline)
        server_node.process(5U);

    struct timespec cpu_start_time = {};
    ASSERT_EQ(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_start_time), 0);

    std::size_t iteration_count = 0U;
    auto const measure_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(1000));
    while (std::chrono::steady_clock::now() < measure_deadline)
    {
        server_node.process(5U);
        ++iteration_count;
    }

    struct timespec cpu_end_time = {};
    ASSERT_EQ(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_end_time), 0);

    double const cpu_elapsed_milliseconds = ((static_cast<double>(cpu_end_time.tv_sec - cpu_start_time.tv_sec) * 1000.0) + (static_cast<double>(cpu_end_time.tv_nsec - cpu_start_time.tv_nsec) / 1000000.0));
    EXPECT_LT(cpu_elapsed_milliseconds, 250.0);
    EXPECT_LT(iteration_count, 400U);
}

/**
 * @brief Verify idle process calls with millisecond timeouts sleep properly instead of busy-spinning.
 */
TEST(IntegrationSuite, IdleProcessWithMillisecondTimeoutDoesNotBusySpin)
{
    auto const node_configuration = create_node_config("it_idle_process_timeout", 34554, {}, 2, 4, 5000, 65536, 4096, false);
    CommunicationManager node(node_configuration);

    struct timespec cpu_start_time = {};
    ASSERT_EQ(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_start_time), 0);

    std::size_t iteration_count = 0U;
    auto const measure_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(500));
    while (std::chrono::steady_clock::now() < measure_deadline)
    {
        node.process(10U);
        ++iteration_count;
    }

    struct timespec cpu_end_time = {};
    ASSERT_EQ(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_end_time), 0);

    double const cpu_elapsed_milliseconds = ((static_cast<double>(cpu_end_time.tv_sec - cpu_start_time.tv_sec) * 1000.0) + (static_cast<double>(cpu_end_time.tv_nsec - cpu_start_time.tv_nsec) / 1000000.0));
    EXPECT_LT(iteration_count, 100U);
    EXPECT_LT(cpu_elapsed_milliseconds, 50.0);
}
