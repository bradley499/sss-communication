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
TEST_F(PeerHandshakeCoordinatorTest, PeerHandshakeCoordinatorGuardsEmptyIpAddressAndDeferredQueueEnforcesSubjectLimit)
{
    std::filesystem::path const loopback_configuration_path = ((std::filesystem::temp_directory_path() / "sss_tests") / "pass94_loopback_test.yaml");
    std::ofstream configuration_file(loopback_configuration_path);
    configuration_file << "listen_port: 27334\n";
    configuration_file << "known_peers:\n";
    configuration_file << "  - hostname: \"127.0.0.1\"\n";
    configuration_file << "    port: 27335\n";
    configuration_file << "    limit:\n";
    configuration_file << "      incoming:\n";
    configuration_file << "        allow:\n";
    configuration_file << "          - \"loopback.only\"\n";
    configuration_file.close();

    TestCommunicationManager manager(loopback_configuration_path);

    // Create an inbound session from a non-loopback address on an inactive handle (so ip_address_string is "").
    auto *remote_handle = reinterpret_cast<struct lws *>(0x9401);
    auto remote_session = std::make_unique<PeerSession>(remote_handle, "192.168.50.10:50000", false, 16);
    PeerSession *raw_remote_session = manager.peer_session_manager().session_store().insert(remote_handle, std::move(remote_session));
    ASSERT_NE(raw_remote_session, nullptr);

    NodeIdentifier const remote_identifier = {0x94, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};

    proto::MeshFrame handshake_frame;
    handshake_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    handshake_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());
    proto::HandshakeFrame *handshake = handshake_frame.mutable_handshake();
    handshake->set_protocol_version(proto::PROTOCOL_VERSION_1);
    handshake->set_listen_port(27335);

    std::size_t const frame_size = handshake_frame.ByteSizeLong();
    std::size_t const varint_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_size));
    std::vector<uint8_t> wire_bytes((varint_size + frame_size), 0);
    variable_length_integer_codec::encode_uint32(wire_bytes.data(), static_cast<uint32_t>(frame_size));
    handshake_frame.SerializeToArray((wire_bytes.data() + varint_size), static_cast<int>(frame_size));

    manager.handle_incoming_payload(remote_handle, wire_bytes.data(), wire_bytes.size());

    // Because ip_address_string was empty (handle not registered in reactor), it must NOT falsely match
    // the configured 127.0.0.1:27335 loopback peer limit.
    EXPECT_FALSE(raw_remote_session->limit().incoming.has_restrictions());

    // Verify MeshDeferredRelayQueue::drain prunes a pending peer whose limit is updated to disallow the relay subject.
    PeerLimit disallow_relay_limit;
    disallow_relay_limit.passing = SubjectFilter({"allowed.topic"}, {});
    raw_remote_session->set_limit(disallow_relay_limit);

    SlotDescriptor slot = manager.arena().acquire_slot(64);
    ASSERT_TRUE(slot.is_valid());
    auto chunk_descriptor = std::make_shared<MessageDescriptor>(std::move(slot), nullptr, 16, 16, 1, 15, 9400, 0, 1, ReliabilityMode::RELIABLE, manager.now(), true, "forbidden.relay.topic", remote_identifier);

    MeshPendingReliableRelay pending_relay;
    pending_relay.source_identifier = remote_identifier;
    pending_relay.sequence_number = 9400;
    pending_relay.subject = "forbidden.relay.topic";
    pending_relay.chunk_descriptors.push_back(chunk_descriptor);
    pending_relay.pending_peers.push_back(remote_handle);
    pending_relay.creation_time = manager.now();

    manager.outbound_pipeline().relay_router().relay_tracker().add_relay(std::move(pending_relay));
    EXPECT_EQ(manager.outbound_pipeline().relay_router().relay_tracker().relay_count(), 1u);

    while (raw_remote_session->pop_next_chunk() != nullptr)
    {
    }
    manager.outbound_pipeline().drain_pending_reliable_relays();

    EXPECT_EQ(manager.outbound_pipeline().relay_router().relay_tracker().relay_count(), 0u);
    EXPECT_EQ(raw_remote_session->pending_count(), 0u);

    std::error_code error_code;
    std::filesystem::remove(loopback_configuration_path, error_code);
}

/**
 * @brief Verify that PeerHandshakeCoordinator::synchronize_active_sequences adds a shared memory peer lease for a newly joined local shared memory peer even when the active sequence in CentralRegistry has TargetFilter::ALL (because only local shared memory peers existed when the message was broadcast).
 */

TEST_F(PeerHandshakeCoordinatorTest, PeerHandshakeCoordinatorSynchronizeActiveSequencesAddsLeaseForTargetFilterAllSharedMemoryChunk)
{
    auto *first_local_handle = reinterpret_cast<struct lws *>(0x9501);
    PeerSession *first_local_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, first_local_handle, "127.0.0.1:27391", false);
    ASSERT_NE(first_local_session, nullptr);
    NodeIdentifier const first_local_identifier = {0x95, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    first_local_session->set_remote_identifier(first_local_identifier);
    first_local_session->set_is_local_shared_memory(true);
    this->m_communication_manager->peer_session_manager().session_store().update_snapshot();

    // Broadcast a reliable message when only first_local_session is connected.
    // Because has_remote_peers is false, the shared memory chunk in CentralRegistry has TargetFilter::ALL.
    std::vector<uint8_t> const payload = {0x11, 0x22, 0x33, 0x44};
    ASSERT_TRUE(this->m_communication_manager->broadcast("shm.sync.all", payload, ReliabilityMode::RELIABLE));

    SharedMemoryManager *shared_memory = this->m_communication_manager->transport_context().shared_memory_manager();
    ASSERT_NE(shared_memory, nullptr);
    EXPECT_TRUE(shared_memory->has_active_lease(this->m_communication_manager->node_identifier_bytes(), 1));

    // Now a second local shared memory peer completes handshake and triggers synchronize_active_sequences.
    auto *second_local_handle = reinterpret_cast<struct lws *>(0x9502);
    auto second_local_session = std::make_unique<PeerSession>(second_local_handle, "127.0.0.1:27392", false, 16);
    PeerSession *raw_second_local = this->m_communication_manager->peer_session_manager().session_store().insert(second_local_handle, std::move(second_local_session));
    ASSERT_NE(raw_second_local, nullptr);

    NodeIdentifier const second_local_identifier = {0x95, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    NodeIdentifier const boot_identifier = this->m_communication_manager->transport_context().machine_boot_identifier();

    proto::MeshFrame handshake_frame;
    handshake_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    handshake_frame.set_source_universally_unique_identifier(second_local_identifier.data(), second_local_identifier.size());
    proto::HandshakeFrame *handshake = handshake_frame.mutable_handshake();
    handshake->set_protocol_version(proto::PROTOCOL_VERSION_1);
    handshake->set_listen_port(27392);
    handshake->set_prefer_shared_memory(true);
    handshake->set_machine_boot_identifier(boot_identifier.data(), boot_identifier.size());

    std::size_t const frame_size = handshake_frame.ByteSizeLong();
    std::size_t const varint_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_size));
    std::vector<uint8_t> wire_bytes((varint_size + frame_size), 0);
    variable_length_integer_codec::encode_uint32(wire_bytes.data(), static_cast<uint32_t>(frame_size));
    handshake_frame.SerializeToArray((wire_bytes.data() + varint_size), static_cast<int>(frame_size));

    this->m_communication_manager->handle_incoming_payload(second_local_handle, wire_bytes.data(), wire_bytes.size());

    EXPECT_TRUE(raw_second_local->is_handshake_completed());
    EXPECT_TRUE(raw_second_local->is_local_shared_memory());

    // When first_local_identifier acknowledges sequence 1, the lease must STILL remain active
    // because second_local_identifier was added to the lease during synchronize_active_sequences!
    shared_memory->acknowledge_payload(this->m_communication_manager->node_identifier_bytes(), 1, first_local_identifier);
    EXPECT_TRUE(shared_memory->has_active_lease(this->m_communication_manager->node_identifier_bytes(), 1));

    // Once second_local_identifier also acknowledges sequence 1, the lease is fully released.
    shared_memory->acknowledge_payload(this->m_communication_manager->node_identifier_bytes(), 1, second_local_identifier);
    EXPECT_FALSE(shared_memory->has_active_lease(this->m_communication_manager->node_identifier_bytes(), 1));
}

/**
 * @file unit_tests_forensic_pass_99.cpp
 * @brief Unit tests for forensic pass 99 remediations.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "messaging/relay_acknowledgment_coordinator.hpp"
#include "transport/peer_session.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

/**
 * @brief Test fixture for forensic pass 99 remediations.
 */
class ForensicPass99Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass99_test.yaml");

        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27399\n";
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
 * @brief Verify that PeerHandshakeCoordinator::synchronize_active_sequences records dropped sequence when enqueue fails.
 */

TEST_F(PeerHandshakeCoordinatorTest, SynchronizeActiveSequencesRecordsDroppedSequenceOnEnqueueFailure)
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
    auto new_session = std::make_unique<PeerSession>(dummy_websocket, "127.0.0.1:27398", false,
                                                     2); // Capacity 2, while descriptor has 2 chunks and pending queue pre-loaded to 1
    session_store.insert(dummy_websocket, std::move(new_session));

    PeerSession *const session = session_store.find(dummy_websocket);
    ASSERT_NE(session, nullptr);

    MemoryArena arena(4096, 64, 4096, 4096);
    SlotDescriptor prefill_slot = arena.acquire_slot(64);
    ASSERT_TRUE(prefill_slot.is_valid());

    auto prefill_descriptor = std::make_shared<MessageDescriptor>();
    prefill_descriptor->reset(std::move(prefill_slot), nullptr, 0, 32, 1, 31, 9900, 0, 1, ReliabilityMode::RELIABLE, context.now(), true, "test/pass99/prefill", context.node_identifier_bytes());

    bool const prefilled = session->enqueue_chunk(prefill_descriptor, false, 0, context.now());
    ASSERT_TRUE(prefilled);
    ASSERT_EQ(session->pending_count(), 1u);

    // Sequence 9901 has 2 chunks: chunk 0 and chunk 1
    SlotDescriptor slot_zero = arena.acquire_slot(64);
    ASSERT_TRUE(slot_zero.is_valid());
    SlotDescriptor slot_one = arena.acquire_slot(64);
    ASSERT_TRUE(slot_one.is_valid());

    uint64_t const sequence_number = 9901;
    auto descriptor_zero = std::make_shared<MessageDescriptor>();
    descriptor_zero->reset(std::move(slot_zero), nullptr, 0, 32, 1, 31, sequence_number, 0, 2, ReliabilityMode::RELIABLE, context.now(), false, "test/pass99/drop", context.node_identifier_bytes());

    auto descriptor_one = std::make_shared<MessageDescriptor>();
    descriptor_one->reset(std::move(slot_one), nullptr, 0, 32, 1, 31, sequence_number, 1, 2, ReliabilityMode::RELIABLE, context.now(), true, "test/pass99/drop", context.node_identifier_bytes());

    std::vector<std::shared_ptr<MessageDescriptor>> chunks = {descriptor_zero, descriptor_one};
    central_registry.register_sequence(sequence_number, chunks);
    ASSERT_TRUE(central_registry.is_full_message(sequence_number));

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());
    mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    mesh_frame.mutable_handshake()->set_listen_port(27398);
    mesh_frame.mutable_handshake()->set_prefer_shared_memory(false);

    bool const accepted = coordinator.handle_handshake(dummy_websocket, nullptr, nullptr, remote_identifier, mesh_frame, 2);

    EXPECT_TRUE(accepted);
    EXPECT_TRUE(session->is_sequence_dropped(context.node_identifier_bytes(), sequence_number));
}
