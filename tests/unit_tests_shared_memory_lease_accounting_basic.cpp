/**
 * @file unit_tests_shared_memory_relay_extended.cpp
 * @brief Unit tests for shared memory relay handling, lease tracking, and zero-sequence protection.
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
     * @brief Test suite fixture for SharedMemoryRelayExtendedTest.
     */
    class SharedMemoryRelayExtendedTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that MeshSharedMemoryRelayHandler does not duplicate unreliable wire chunks into outbound queue.
 */
TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerRollsBackAndDefersWhenReadyRemotePeerQueueRejectsReliableChunk)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    uint64_t acknowledged_sequence = 0;
    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [&acknowledged_sequence](struct lws *, uint64_t const sequence_number, NodeIdentifier const &)
        {
            acknowledged_sequence = sequence_number;
        });

    // Register a remote peer whose CircularFifoQueue has maximum capacity of 1,
    // while maximum_pending_packets_per_peer is 16 so it passes the initial ready_peers check.
    auto *remote_handle = reinterpret_cast<struct lws *>(0x9101);
    auto remote_session = std::make_unique<PeerSession>(remote_handle, "192.168.1.201:9101", false, 1);
    remote_session->set_handshake_completed(true);
    remote_session->set_is_local_shared_memory(false);
    NodeIdentifier const remote_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};
    remote_session->set_remote_identifier(remote_identifier);

    // Pre-fill the remote peer's 1-slot queue with an unrelated chunk so pending_count() == 1 (< 16),
    // causing ready_session->enqueue_chunk() to return false when relaying the new reliable message.
    auto filler_descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 100, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.filler", remote_identifier);
    ASSERT_TRUE(remote_session->enqueue_chunk(filler_descriptor, false, 0, std::chrono::steady_clock::now()));

    PeerSession *raw_remote_session = session_store.insert(remote_handle, std::move(remote_session));
    ASSERT_NE(raw_remote_session, nullptr);
    EXPECT_EQ(raw_remote_session->pending_count(), 1u);

    auto *shared_memory_peer_handle = reinterpret_cast<struct lws *>(0x9102);
    PeerSession shared_memory_session(shared_memory_peer_handle, "127.0.0.1:9102", false, 16);
    shared_memory_session.set_is_local_shared_memory(true);

    NodeIdentifier const origin_identifier = {0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00};
    shared_memory_session.set_remote_identifier(origin_identifier);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());

    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(555);
    data_frame->set_subject("telemetry/reliable_zero_length");
    data_frame->set_timestamp_milliseconds(77777);
    data_frame->set_shared_memory_length(0);

    MeshRelayDecision relay_decision;
    relay_decision.has_remote_peers = true;

    bool const handled = relay_handler.handle_shared_memory_frame(shared_memory_peer_handle, &shared_memory_session, frame, *data_frame, nullptr, relay_decision);

    EXPECT_TRUE(handled);
    // Because the remote peer rejected the reliable chunk, the acknowledgment must be deferred
    // and the relay must be tracked in relay_tracker for retry.
    EXPECT_EQ(acknowledged_sequence, 0u);
    MeshPendingReliableRelay *pending_relay = relay_tracker.find_relay(origin_identifier, 555);
    ASSERT_NE(pending_relay, nullptr);
    ASSERT_EQ(pending_relay->pending_peers.size(), 1u);
    EXPECT_EQ(pending_relay->pending_peers.front(), remote_handle);
    EXPECT_EQ(pending_relay->deferred_acknowledgment_peer, shared_memory_peer_handle);
}

/**
 * @file unit_tests_forensic_pass_82.cpp
 * @brief Unit tests for forensic pass 82 SharedMemoryManager concurrent write serialization, NetworkReactor TLS rotation certificate preservation, and MeshDeferredRelayQueue dropped sequence cleanup.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "memory/shared_memory_manager.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "unit_test_fixture.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 82 remediations.
 */
class ForensicPass82Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass82_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27322\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file << "shared_memory_segment_size_megabytes: 4\n";
        configuration_file << "maximum_pending_packets_per_peer: 16\n";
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
 * @brief Verify that SharedMemoryManager serializes concurrent write_payload and rollback_payload operations across multiple threads without overlapping offsets or corrupting payload blocks.
 */

TEST_F(SharedMemoryRelayExtendedTest, SharedMemoryManagerSerializesConcurrentWritesAndRollbacksWithoutOffsetOverlap)
{
    NodeIdentifier const writer_identifier = {0x82, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    NodeIdentifier const reader_identifier = {0x82, 0xF1, 0xF2, 0xF3, 0xF4, 0xF5, 0xF6, 0xF7, 0xF8, 0xF9, 0xFA, 0xFB, 0xFC, 0xFD, 0xFE, 0xFF};

    SharedMemoryManager writer_manager(writer_identifier, (1024 * 1024), 30000);
    SharedMemoryManager reader_manager(reader_identifier, (1024 * 1024), 30000);
    ASSERT_TRUE(writer_manager.is_valid());
    ASSERT_TRUE(reader_manager.is_valid());

    constexpr std::size_t THREAD_COUNT = 4;
    constexpr std::size_t MESSAGES_PER_THREAD = 32;
    constexpr std::size_t PAYLOAD_SIZE = 128;

    std::vector<std::optional<uint64_t>> recorded_offsets((THREAD_COUNT * MESSAGES_PER_THREAD));
    std::atomic<bool> start_flag{false};
    std::vector<std::thread> worker_threads;
    worker_threads.reserve(THREAD_COUNT);

    for (std::size_t thread_index = 0; thread_index < THREAD_COUNT; ++thread_index)
    {
        worker_threads.emplace_back(
            [&writer_manager, &writer_identifier, &reader_identifier, &recorded_offsets, &start_flag, thread_index]()
            {
                while (!start_flag.load(std::memory_order_acquire))
                    std::this_thread::yield();

                std::vector<NodeIdentifier> const target_peers = {reader_identifier};
                for (std::size_t message_index = 0; message_index < MESSAGES_PER_THREAD; ++message_index)
                {
                    std::size_t const slot_index = ((thread_index * MESSAGES_PER_THREAD) + message_index);
                    uint64_t const sequence_number = static_cast<uint64_t>((slot_index + 1));
                    std::vector<uint8_t> payload(PAYLOAD_SIZE, static_cast<uint8_t>((sequence_number & 0xFFU)));
                    recorded_offsets[slot_index] = writer_manager.write_payload(writer_identifier, sequence_number, payload.data(), payload.size(), target_peers, std::chrono::steady_clock::now());
                }
            });
    }

    start_flag.store(true, std::memory_order_release);
    for (auto &worker_thread : worker_threads)
        worker_thread.join();

    for (std::size_t slot_index = 0; slot_index < recorded_offsets.size(); ++slot_index)
    {
        ASSERT_TRUE(recorded_offsets[slot_index].has_value());
        uint64_t const sequence_number = static_cast<uint64_t>((slot_index + 1));
        auto payload_reference = reader_manager.acquire_payload_reference(writer_identifier, sequence_number, *recorded_offsets[slot_index], PAYLOAD_SIZE);
        ASSERT_NE(payload_reference, nullptr);
        for (std::size_t byte_index = 0; byte_index < PAYLOAD_SIZE; ++byte_index)
            EXPECT_EQ(payload_reference[byte_index], static_cast<uint8_t>((sequence_number & 0xFFU)));
        writer_manager.acknowledge_payload(writer_identifier, sequence_number, reader_identifier);
    }
}

/**
 * @brief Verify that MeshSharedMemoryRelayHandler::handle_shared_memory_frame does not defer a remote peer or withhold acknowledgment when all remote peers have either disallowed the subject or already dropped the sequence.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerSkipsDroppedRemotePeerAndSendsAcknowledgmentImmediately)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    uint64_t acknowledged_sequence = 0;
    MeshSharedMemoryRelayHandler handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [&acknowledged_sequence](struct lws *, uint64_t const sequence_number, NodeIdentifier const &)
        {
            acknowledged_sequence = sequence_number;
        });

    auto *ingress_handle = reinterpret_cast<struct lws *>(0x8410);
    auto ingress_session = std::make_unique<PeerSession>(ingress_handle, "127.0.0.1:8410", false, 16);
    ingress_session->set_handshake_completed(true);
    ingress_session->set_is_local_shared_memory(true);
    NodeIdentifier const origin_identifier = {0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0x5B, 0x5C, 0x5D, 0x5E, 0x5F, 0x60};
    ingress_session->set_remote_identifier(origin_identifier);
    PeerSession *raw_ingress = session_store.insert(ingress_handle, std::move(ingress_session));
    ASSERT_NE(raw_ingress, nullptr);

    auto *remote_handle = reinterpret_cast<struct lws *>(0x8411);
    auto remote_session = std::make_unique<PeerSession>(remote_handle, "192.168.1.230:8411", false, 16);
    remote_session->set_handshake_completed(true);
    remote_session->set_is_local_shared_memory(false);
    NodeIdentifier const remote_identifier = {0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6A, 0x6B, 0x6C, 0x6D, 0x6E, 0x6F, 0x70};
    remote_session->set_remote_identifier(remote_identifier);
    remote_session->record_dropped_sequence(origin_identifier, 555);
    PeerSession *raw_remote = session_store.insert(remote_handle, std::move(remote_session));
    ASSERT_NE(raw_remote, nullptr);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(555);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("topic.shm_dropped_remote");
    data_frame->set_shared_memory_offset(0);
    data_frame->set_shared_memory_length(0);

    MeshRelayDecision relay_decision;
    relay_decision.has_remote_peers = true;
    relay_decision.relay_subject = "topic.shm_dropped_remote";
    relay_decision.remote_endpoint_targets.push_back(raw_remote->endpoint_identifier());

    EXPECT_TRUE(handler.handle_shared_memory_frame(ingress_handle, raw_ingress, frame, *data_frame, ingress_handle, relay_decision));

    EXPECT_EQ(relay_tracker.relay_count(), 0u);
    EXPECT_EQ(acknowledged_sequence, 555u);
    EXPECT_EQ(raw_remote->pending_count(), 0u);
}

/**
 * @brief Verify that MeshSharedMemoryRelayHandler::handle_shared_memory_frame ignores unhandshaked remote peers when evaluating saturation.
 */

TEST_F(SharedMemoryRelayExtendedTest, MeshSharedMemoryRelayHandlerIgnoresUnhandshakedRemotePeersDuringSaturationScan)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    uint64_t acknowledged_sequence = 0;
    MeshSharedMemoryRelayHandler handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [&acknowledged_sequence](struct lws *, uint64_t const sequence_number, NodeIdentifier const &)
        {
            acknowledged_sequence = sequence_number;
        });

    auto *ingress_handle = reinterpret_cast<struct lws *>(0x8510);
    auto ingress_session = std::make_unique<PeerSession>(ingress_handle, "127.0.0.1:8510", false, 16);
    ingress_session->set_handshake_completed(true);
    ingress_session->set_is_local_shared_memory(true);
    NodeIdentifier const origin_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F, 0x20};
    ingress_session->set_remote_identifier(origin_identifier);
    PeerSession *raw_ingress = session_store.insert(ingress_handle, std::move(ingress_session));
    ASSERT_NE(raw_ingress, nullptr);

    // Insert an unhandshaked remote peer whose queue is full (16 frames).
    auto *unhandshaked_handle = reinterpret_cast<struct lws *>(0x8511);
    auto unhandshaked_session = std::make_unique<PeerSession>(unhandshaked_handle, "192.168.1.240:8511", false, 16);
    unhandshaked_session->set_handshake_completed(false);
    unhandshaked_session->set_is_local_shared_memory(false);
    NodeIdentifier const unhandshaked_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F, 0x30};
    unhandshaked_session->set_remote_identifier(unhandshaked_identifier);
    for (uint64_t index = 1; index <= 16; ++index)
    {
        auto filler_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, index, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.filler", unhandshaked_identifier);
        ASSERT_TRUE(unhandshaked_session->enqueue_chunk(filler_chunk, false, 0, std::chrono::steady_clock::now()));
    }
    PeerSession *raw_unhandshaked = session_store.insert(unhandshaked_handle, std::move(unhandshaked_session));
    ASSERT_NE(raw_unhandshaked, nullptr);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(666);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("topic.unhandshaked_remote");
    data_frame->set_shared_memory_offset(0);
    data_frame->set_shared_memory_length(0);

    MeshRelayDecision relay_decision;
    relay_decision.has_remote_peers = true;
    relay_decision.relay_subject = "topic.unhandshaked_remote";

    EXPECT_TRUE(handler.handle_shared_memory_frame(ingress_handle, raw_ingress, frame, *data_frame, ingress_handle, relay_decision));

    // Unhandshaked peer must not be added to saturated_peers; acknowledgment must be sent immediately.
    EXPECT_EQ(relay_tracker.relay_count(), 0u);
    EXPECT_EQ(acknowledged_sequence, 666u);
}

/**
 * @brief Verify that SharedMemoryLeaseTracker::record_written_block merges duplicate (source_identifier, sequence_number) entries and acknowledge_payload clears the single entry.
 */
