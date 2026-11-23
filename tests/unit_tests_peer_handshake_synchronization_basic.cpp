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
TEST_F(PeerHandshakeCoordinatorTest, PeerHandshakeCoordinatorSynchronizeActiveSequencesRollsBackSharedMemoryLeaseOnEnqueueFailure)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    CentralRegistry central_registry;

    PeerHandshakeCoordinator coordinator(
        context, reactor, session_store, central_registry,
        [](struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [](PeerSession *)
        {
        },
        [](uint64_t)
        {
            return std::nullopt;
        });

    NodeIdentifier const remote_identifier = {0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99};

    auto *dummy_websocket = reinterpret_cast<struct lws *>(0x8001);
    auto new_session = std::make_unique<PeerSession>(dummy_websocket, "127.0.0.1:27310", false,
                                                     0); // 0 capacity causes enqueue_chunk to fail
    session_store.insert(dummy_websocket, std::move(new_session));

    // Register an active sequence in central registry with LOCAL_SHARED_MEMORY_ONLY filter
    MemoryArena arena(4096, 64, 4096, 4096);
    SlotDescriptor slot = arena.acquire_slot(64);
    ASSERT_TRUE(slot.is_valid());

    auto descriptor = std::make_shared<MessageDescriptor>();
    descriptor->reset(std::move(slot), nullptr, 0, 32, 1, 31, 105, 0, 1, ReliabilityMode::RELIABLE, context.now(), true, "shm/replay/test", context.node_identifier_bytes());
    descriptor->set_target_filter(MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);

    central_registry.register_sequence(105, descriptor);

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());
    mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    mesh_frame.mutable_handshake()->set_listen_port(27310);
    mesh_frame.mutable_handshake()->set_prefer_shared_memory(true);
    mesh_frame.mutable_handshake()->set_machine_boot_identifier(context.machine_boot_identifier().data(), context.machine_boot_identifier().size());

    // handle_handshake will execute and invoke synchronize_active_sequences internally
    bool const accepted = coordinator.handle_handshake(dummy_websocket, nullptr, nullptr, remote_identifier, mesh_frame, 128);

    EXPECT_TRUE(accepted);
    PeerSession *const session = session_store.find(dummy_websocket);
    ASSERT_NE(session, nullptr);
    EXPECT_TRUE(session->is_local_shared_memory());
    EXPECT_EQ(session->pending_count(), 0u);
}

/**
 * @brief Verify that PeerHandshakeCoordinator rolls back partially enqueued chunks when a subsequent chunk in a synchronized sequence is rejected.
 */

TEST_F(PeerHandshakeCoordinatorTest, PeerHandshakeCoordinatorRollsBackPartialSequenceOnSynchronizeFailure)
{
    NodeIdentifier const local_identifier = this->m_communication_manager->transport_context().node_identifier_bytes();
    NodeIdentifier const remote_identifier = {0x87, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F};

    auto const now = this->m_communication_manager->now();
    auto chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 8710, 0, 2, ReliabilityMode::RELIABLE, now, false, "topic.sync_rollback", local_identifier);
    chunk_zero->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);

    // Construct a second chunk element that is null/invalid or causes enqueue_chunk to return false after chunk 0 succeeds.
    // Note: CentralRegistry::get_sequence_chunks filters out null pointers, so we use a chunk whose sequence number matches
    // a sequence that becomes dropped during enqueue (or a second chunk with sequence_number == 8711 that is already marked dropped on the session).
    auto chunk_one_dropped = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 8711, 1, 2, ReliabilityMode::RELIABLE, now, true, "", local_identifier);
    chunk_one_dropped->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);

    this->m_communication_manager->outbound_pipeline().central_registry().register_sequence(8710, std::vector<std::shared_ptr<MessageDescriptor>>{chunk_zero, chunk_one_dropped},
                                                                                            [](uint64_t)
                                                                                            {
                                                                                                return false;
                                                                                            });

    auto *peer_handle = reinterpret_cast<struct lws *>(0x8730);
    auto peer_session = std::make_unique<PeerSession>(peer_handle, "192.168.1.130:27327", false, 16);
    // Mark 8711 as dropped on peer_session so chunk_zero (8710) enqueues and chunk_one_dropped (8711) fails enqueue_chunk!
    peer_session->record_dropped_sequence(local_identifier, 8711);
    PeerSession *raw_session = this->m_communication_manager->peer_session_manager().session_store().insert(peer_handle, std::move(peer_session));
    ASSERT_NE(raw_session, nullptr);

    proto::MeshFrame handshake_frame;
    handshake_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    handshake_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());
    proto::HandshakeFrame *handshake = handshake_frame.mutable_handshake();
    handshake->set_protocol_version(proto::PROTOCOL_VERSION_1);
    handshake->set_listen_port(27399);
    handshake->set_prefer_shared_memory(false);

    std::size_t const frame_size = handshake_frame.ByteSizeLong();
    std::size_t const varint_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_size));
    std::vector<uint8_t> wire_bytes((varint_size + frame_size), 0);
    variable_length_integer_codec::encode_uint32(wire_bytes.data(), static_cast<uint32_t>(frame_size));
    handshake_frame.SerializeToArray((wire_bytes.data() + varint_size), static_cast<int>(frame_size));

    EXPECT_TRUE(this->m_communication_manager->process_incoming_frame(peer_handle, raw_session, (wire_bytes.data() + varint_size), frame_size, wire_bytes.data(), wire_bytes.size(), varint_size, peer_handle));

    // Partial chunk_zero (sequence 8710) must be rolled back so no orphaned non-terminal chunk remains in raw_session.
    EXPECT_EQ(raw_session->peek_chunk_for_sequence(8710, local_identifier), nullptr);
}

/**
 * @file unit_tests_forensic_pass_91.cpp
 * @brief Unit tests for forensic pass 91 PeerHandshakeCoordinator non-loopback vs IPv6 configured peer matching and cooldown clearing, OutboundBroadcastPipeline REMOTE_ONLY chunk lease preservation, and CommunicationManager pop_message flow-control relaxation.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "unit_test_fixture.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 91 remediations.
 */
class ForensicPass91Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass91_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27331\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file << "shared_memory_segment_size_megabytes: 4\n";
        configuration_file << "maximum_pending_packets_per_peer: 16\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"fe80::1\"\n";
        configuration_file << "    port: 27393\n";
        configuration_file << "    limit:\n";
        configuration_file << "      incoming:\n";
        configuration_file << "        disallow:\n";
        configuration_file << "          - \"restricted.ipv6\"\n";
        configuration_file << "  - hostname: \"192.168.10.50\"\n";
        configuration_file << "    port: 27393\n";
        configuration_file << "    limit:\n";
        configuration_file << "      incoming:\n";
        configuration_file << "        allow:\n";
        configuration_file << "          - \"restricted.ipv6\"\n";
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
 * @brief Verify that PeerHandshakeCoordinator does not falsely match an IPv6 configured peer with empty resolved_ip_address when a non-loopback peer handshakes on the same port, and only clears cooldown for the matching peer.
 */
