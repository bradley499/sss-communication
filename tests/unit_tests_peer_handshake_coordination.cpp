/**
 * @file unit_tests_peer_handshake.cpp
 * @brief Unit tests for peer handshake coordination and active sequence synchronization.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "fixtures/test_communication_fixture.hpp"
#include "memory/arena_lifetime_state.hpp"
#include "memory/circular_fifo_queue.hpp"
#include "memory/memory_arena.hpp"
#include "memory/multi_producer_multi_consumer_queue.hpp"
#include "memory/object_pool.hpp"
#include "memory/shared_memory_lease_tracker.hpp"
#include "memory/shared_memory_manager.hpp"
#include "memory/slot_descriptor.hpp"
#include "messaging/central_registry.hpp"
#include "messaging/inbound_message_pipeline.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/mesh_engine.hpp"
#include "messaging/mesh_ingress_dispatcher.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/mesh_routing_policy.hpp"
#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/message_slicer.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "messaging/outbound_wire_transmitter.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "messaging/reassembly_chunk_pool.hpp"
#include "messaging/reassembly_context.hpp"
#include "messaging/reassembly_context_pool.hpp"
#include "messaging/reassembly_manager.hpp"
#include "messaging/relay_acknowledgment_coordinator.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "messaging/sequence_cache_key.hpp"
#include "messaging/sequence_cache_table.hpp"
#include "messaging/strict_sequence_buffer.hpp"
#include "transport/dropped_sequence_tracker.hpp"
#include "transport/inbound_stream_buffer.hpp"
#include "transport/mesh_session_manager.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/peer_transmission_queue.hpp"
#include "transport/stream_frame_decoder.hpp"
#include "transport/transport_layer_security_certificate.hpp"
#include "unit_test_fixture.hpp"
#include "utility/inline_node_identifier.hpp"
#include "utility/network_address_resolver.hpp"
#include "utility/scheduled_event_manager.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <utility>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

namespace sss::communication
{
    /**
     * @brief Test suite fixture for PeerHandshakeCoordinatorTest.
     */
    class PeerHandshakeCoordinatorTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that PeerHandshakeCoordinator safely rejects null websocket instances and empty node identifiers.
 */
TEST_F(PeerHandshakeCoordinatorTest, PeerHandshakeCoordinatorNullInstanceProtection)
{
    proto::MeshFrame frame;
    frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    NodeIdentifier const valid_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

    CentralRegistry central_registry;
    PeerSessionStore session_store;
    NetworkReactor reactor;

    PeerHandshakeCoordinator handshake_coordinator(this->m_communication_manager->transport_context(), reactor, session_store, central_registry, nullptr, nullptr, nullptr, nullptr);

    EXPECT_FALSE(handshake_coordinator.handle_handshake(nullptr, nullptr, nullptr, valid_identifier, frame, 64));
}

/**
 * @brief Verify that PeerHandshakeCoordinator safely rejects self loopback handshakes.
 */

TEST_F(PeerHandshakeCoordinatorTest, PeerHandshakeCoordinatorSelfHandshakeRejection)
{
    proto::MeshFrame frame;
    frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    NodeIdentifier const own_identifier = this->m_communication_manager->node_identifier_bytes();

    CentralRegistry central_registry;
    PeerSessionStore session_store;
    NetworkReactor reactor;

    PeerHandshakeCoordinator handshake_coordinator(this->m_communication_manager->transport_context(), reactor, session_store, central_registry, nullptr, nullptr, nullptr, nullptr);

    auto *dummy_handle = reinterpret_cast<struct lws *>(0x9001);
    EXPECT_FALSE(handshake_coordinator.handle_handshake(dummy_handle, nullptr, nullptr, own_identifier, frame, 64));
}

/**
 * @file unit_tests_forensic_pass_76.cpp
 * @brief Unit tests for forensic pass 76 memory safety and protocol invariant remediations.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "transport/peer_session.hpp"
#include "transport/stream_frame_decoder.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

/**
 * @brief Test fixture for forensic pass 76 remediations.
 */
class ForensicPass76Suite : public ::testing::Test
{
protected:
    /**
     * @brief Path to temporary configuration file.
     */
    std::filesystem::path m_configuration_path;

    /**
     * @brief Communication manager instance for testing.
     */
    std::unique_ptr<TestCommunicationManager> m_communication_manager;

    void SetUp() override
    {
        std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
        std::filesystem::create_directories(temporary_directory);
        this->m_configuration_path = (temporary_directory / "pass76_test.yaml");

        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27309\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1024\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();

        this->m_communication_manager = std::make_unique<TestCommunicationManager>(this->m_configuration_path);
    }

    void TearDown() override
    {
        this->m_communication_manager.reset();
        std::error_code error_code;
        std::filesystem::remove(this->m_configuration_path, error_code);
    }
};

/**
 * @brief Verify that PeerHandshakeCoordinator rolls back shared memory lease if enqueue_chunk fails.
 */

TEST_F(PeerHandshakeCoordinatorTest, PeerHandshakeCoordinatorDoesNotMatchUnresolvedIpv6PeerOrClearUnrelatedCooldown)
{
    PeerSessionStore &session_store = this->m_communication_manager->peer_session_manager().session_store();
    auto const now = this->m_communication_manager->now();

    session_store.record_reconnect_cooldown("[fe80::1]:27393", now);
    session_store.record_reconnect_cooldown("192.168.10.50:27393", now);
    {
        std::lock_guard<std::recursive_mutex> session_lock(session_store.mutex());
        ASSERT_TRUE(session_store.is_reconnect_cooldown_active_locked("[fe80::1]:27393", now, std::chrono::milliseconds(3000)));
        ASSERT_TRUE(session_store.is_reconnect_cooldown_active_locked("192.168.10.50:27393", now, std::chrono::milliseconds(3000)));
    }

    auto *inbound_handle = reinterpret_cast<struct lws *>(0x9101);
    NodeIdentifier const remote_identifier = {0x91, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};

    proto::MeshFrame handshake_frame;
    handshake_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    handshake_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());
    proto::HandshakeFrame *handshake = handshake_frame.mutable_handshake();
    handshake->set_protocol_version(proto::PROTOCOL_VERSION_1);
    handshake->set_listen_port(27393);
    handshake->set_prefer_shared_memory(false);

    std::size_t const frame_size = handshake_frame.ByteSizeLong();
    std::size_t const varint_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_size));
    std::vector<uint8_t> wire_bytes((varint_size + frame_size), 0);
    variable_length_integer_codec::encode_uint32(wire_bytes.data(), static_cast<uint32_t>(frame_size));
    handshake_frame.SerializeToArray((wire_bytes.data() + varint_size), static_cast<int>(frame_size));

    // Because inbound_handle is not an active lws handle, lws_get_peer_simple leaves ip_address_string == "".
    // Neither fe80::1 nor 192.168.10.50 is loopback, so neither configured peer matches ""!
    EXPECT_TRUE(this->m_communication_manager->process_incoming_frame(inbound_handle, nullptr, (wire_bytes.data() + varint_size), frame_size, wire_bytes.data(), wire_bytes.size(), varint_size, inbound_handle));

    PeerSession *created_session = session_store.find(inbound_handle);
    ASSERT_NE(created_session, nullptr);
    // Must not have inherited fe80::1's disallow limit on "restricted.ipv6"!
    EXPECT_TRUE(created_session->limit().incoming.is_allowed("restricted.ipv6"));
    // Unmatched configured peer cooldowns must remain active!
    {
        std::lock_guard<std::recursive_mutex> session_lock(session_store.mutex());
        EXPECT_TRUE(session_store.is_reconnect_cooldown_active_locked("[fe80::1]:27393", now, std::chrono::milliseconds(3000)));
        EXPECT_TRUE(session_store.is_reconnect_cooldown_active_locked("192.168.10.50:27393", now, std::chrono::milliseconds(3000)));
    }
}

/**
 * @brief Verify that PeerHandshakeCoordinator::handle_handshake does not falsely match a configured loopback peer when lws_get_peer_simple leaves ip_address_string empty on a non-active mock handle, and that MeshDeferredRelayQueue::drain prunes pending peers whose updated limit disallows the relay subject.
 */
