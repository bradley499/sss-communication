/**
 * @file unit_tests_deferred_relay_queue.cpp
 * @brief Unit tests for MeshDeferredRelayQueue deferral, deduplication, and chunk retransmission.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "fixtures/test_communication_fixture.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

namespace sss::communication
{
    /**
     * @brief Test suite fixture for DeferredRelayQueueTest.
     */
    class DeferredRelayQueueTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that MeshDeferredRelayQueue dispatches deferred acknowledgment on stale relay timeout eviction.
 */
TEST_F(DeferredRelayQueueTest, MeshDeferredRelayQueueEvictStaleDispatchesDeferredAcknowledgment)
{
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;
    PeerSessionStore session_store;

    struct lws *const fake_upstream_websocket = reinterpret_cast<struct lws *>(0x12345678);
    struct lws *const fake_pending_peer_websocket = reinterpret_cast<struct lws *>(0x87654321);

    uint64_t acknowledged_sequence = 0;
    NodeIdentifier acknowledged_identifier{};
    struct lws *acknowledged_websocket = nullptr;

    auto acknowledgment_sender = [&acknowledged_sequence, &acknowledged_identifier, &acknowledged_websocket](struct lws *target_websocket, uint64_t const sequence_number, NodeIdentifier const &source_identifier)
    {
        acknowledged_websocket = target_websocket;
        acknowledged_sequence = sequence_number;
        acknowledged_identifier = source_identifier;
    };

    auto service_callback = []()
    {
    };
    auto descriptor_factory = [](uint64_t, uint64_t, std::size_t, std::string const &, int64_t, NodeIdentifier const &) -> std::shared_ptr<MessageDescriptor>
    {
        return nullptr;
    };

    MeshDeferredRelayQueue deferred_queue(this->m_communication_manager->transport_context(), this->m_communication_manager->network_reactor(), session_store, this->m_communication_manager->descriptor_pool(), outbound_queue, relay_tracker, service_callback, acknowledgment_sender, descriptor_factory);

    NodeIdentifier const source_node_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    uint64_t const test_sequence_number = 42;

    MeshPendingReliableRelay pending_relay;
    pending_relay.source_identifier = source_node_identifier;
    pending_relay.sequence_number = test_sequence_number;
    pending_relay.subject = "telemetry.status";
    pending_relay.origin_timestamp_milliseconds = 1000;
    pending_relay.creation_time = (std::chrono::steady_clock::now() - std::chrono::milliseconds(35000));
    pending_relay.deferred_acknowledgment_peer = fake_upstream_websocket;
    pending_relay.pending_peers.push_back(fake_pending_peer_websocket);

    relay_tracker.add_relay(std::move(pending_relay));
    EXPECT_EQ(relay_tracker.pending_relays().size(), 1);

    deferred_queue.evict_stale(std::chrono::steady_clock::now());

    EXPECT_EQ(relay_tracker.pending_relays().size(), 0);
    EXPECT_EQ(acknowledged_websocket, fake_upstream_websocket);
    EXPECT_EQ(acknowledged_sequence, test_sequence_number);
    EXPECT_EQ(acknowledged_identifier, source_node_identifier);
}

/**
 * @brief Verify that MeshDeferredRelayQueue safely handles null callbacks during drain and eviction.
 */
TEST_F(DeferredRelayQueueTest, MeshDeferredRelayQueueNullCallbacksProtection)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    MeshDeferredRelayQueue deferred_queue(context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker, nullptr, nullptr, nullptr);

    MeshPendingReliableRelay relay;
    relay.sequence_number = 99;
    relay.source_identifier.fill(3);
    relay.deferred_acknowledgment_peer = reinterpret_cast<struct lws *>(0x1234);
    relay.needs_shared_memory_write = true;
    relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(16, 0);
    relay.creation_time = std::chrono::steady_clock::now();

    relay_tracker.add_relay(std::move(relay));

    EXPECT_NO_THROW(deferred_queue.drain());
    EXPECT_NO_THROW(deferred_queue.evict_stale((std::chrono::steady_clock::now() + std::chrono::hours(1))));
}

/**
 * @brief Verify that MeshDeferredRelayQueue evict_stale handles duplicate expired streams cleanly.
 */
TEST_F(DeferredRelayQueueTest, MeshDeferredRelayQueueEvictStaleDeduplicatesCandidateStreams)
{
    auto &relay_tracker = this->m_communication_manager->outbound_pipeline().relay_router().relay_tracker();

    auto *dummy_source = reinterpret_cast<struct lws *>(0x9001);
    auto *dummy_downstream_a = reinterpret_cast<struct lws *>(0x9002);
    auto *dummy_downstream_b = reinterpret_cast<struct lws *>(0x9003);

    NodeIdentifier source_identifier{};
    source_identifier.fill(0x66);

    MeshPendingReliableRelay expired_relay_first{};
    expired_relay_first.source_identifier = source_identifier;
    expired_relay_first.sequence_number = 991;
    expired_relay_first.source_websocket_instance = dummy_source;
    expired_relay_first.pending_peers.push_back(dummy_downstream_a);
    expired_relay_first.creation_time = (std::chrono::steady_clock::now() - std::chrono::hours(1));

    MeshPendingReliableRelay expired_relay_second{};
    expired_relay_second.source_identifier = source_identifier;
    expired_relay_second.sequence_number = 992;
    expired_relay_second.source_websocket_instance = dummy_source;
    expired_relay_second.pending_peers.push_back(dummy_downstream_b);
    expired_relay_second.creation_time = (std::chrono::steady_clock::now() - std::chrono::hours(1));

    relay_tracker.add_relay(std::move(expired_relay_first));
    relay_tracker.add_relay(std::move(expired_relay_second));
    ASSERT_EQ(relay_tracker.relay_count(), 2);

    this->m_communication_manager->mesh_engine().evict_stale_reassemblies(std::chrono::steady_clock::now());

    EXPECT_EQ(relay_tracker.relay_count(), 0);
}

/**
 * @brief Verify that MeshDeferredRelayQueue drain removes a peer that dropped the sequence without popping already-enqueued chunks of that sequence from the peer's transmission queue.
 */
TEST_F(DeferredRelayQueueTest, MeshDeferredRelayQueueDrainRemovesDroppedPeerWithoutPoppingExistingChunks)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;
    NetworkReactor reactor;

    uint64_t acknowledged_sequence = 0;
    MeshDeferredRelayQueue deferred_queue(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [&acknowledged_sequence](struct lws *, uint64_t const sequence_number, NodeIdentifier const &)
        {
            acknowledged_sequence = sequence_number;
        },
        [](uint64_t, uint64_t, std::size_t, std::string const &, int64_t, NodeIdentifier const &)
        {
            return nullptr;
        });

    auto *remote_handle = reinterpret_cast<struct lws *>(0x8201);
    auto remote_session = std::make_unique<PeerSession>(remote_handle, "192.168.1.202:8201", false, 16);
    remote_session->set_handshake_completed(true);
    remote_session->set_is_local_shared_memory(false);

    NodeIdentifier const origin_identifier = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x01};

    // Enqueue chunk 0 first, then mark the sequence as dropped on the peer session.
    auto chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 777, 0, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.drop_check", origin_identifier);
    ASSERT_TRUE(remote_session->enqueue_chunk(chunk_zero, false, 0, std::chrono::steady_clock::now()));
    remote_session->record_dropped_sequence(origin_identifier, 777);
    ASSERT_TRUE(remote_session->is_sequence_dropped(origin_identifier, 777));

    PeerSession *raw_remote_session = session_store.insert(remote_handle, std::move(remote_session));
    ASSERT_NE(raw_remote_session, nullptr);

    auto chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 777, 1, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.drop_check", origin_identifier);

    MeshPendingReliableRelay pending_relay;
    pending_relay.sequence_number = 777;
    pending_relay.source_identifier = origin_identifier;
    pending_relay.subject = "topic.drop_check";
    pending_relay.chunk_descriptors.push_back(chunk_one);
    pending_relay.pending_peers.push_back(remote_handle);
    pending_relay.deferred_acknowledgment_peer = reinterpret_cast<struct lws *>(0x8202);
    pending_relay.creation_time = std::chrono::steady_clock::now();

    relay_tracker.add_relay(std::move(pending_relay));
    EXPECT_EQ(relay_tracker.pending_relays().size(), 1u);

    deferred_queue.drain();

    // The dropped peer should be removed from pending_peers and the relay entry completed.
    EXPECT_EQ(relay_tracker.pending_relays().size(), 0u);
    EXPECT_EQ(acknowledged_sequence, 777u);
}

/**
 * @brief Verify that MeshDeferredRelayQueue::drain releases deferred_payload_storage once remote chunk_descriptors are sliced and shared memory write is complete.
 */
TEST_F(DeferredRelayQueueTest, MeshDeferredRelayQueueReleasesDeferredPayloadStorageOnceSlicedAndSharedMemoryWritten)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    MeshDeferredRelayQueue deferred_queue(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](struct lws *, uint64_t, NodeIdentifier const &)
        {
        },
        [](uint64_t, uint64_t, std::size_t, std::string const &, int64_t, NodeIdentifier const &)
        {
            return std::make_shared<MessageDescriptor>();
        });

    auto *saturated_handle = reinterpret_cast<struct lws *>(0x8520);
    auto saturated_session = std::make_unique<PeerSession>(saturated_handle, "192.168.1.250:8520", false, 16);
    saturated_session->set_handshake_completed(true);
    saturated_session->set_is_local_shared_memory(false);
    NodeIdentifier const remote_identifier = {0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F, 0x50};
    saturated_session->set_remote_identifier(remote_identifier);
    for (uint64_t index = 1; index <= 16; ++index)
    {
        auto filler_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, index, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.filler", remote_identifier);
        ASSERT_TRUE(saturated_session->enqueue_chunk(filler_chunk, false, 0, std::chrono::steady_clock::now()));
    }
    PeerSession *raw_saturated = session_store.insert(saturated_handle, std::move(saturated_session));
    ASSERT_NE(raw_saturated, nullptr);

    NodeIdentifier const origin_identifier = {0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0x5B, 0x5C, 0x5D, 0x5E, 0x5F, 0x60};

    MeshPendingReliableRelay relay;
    relay.source_identifier = origin_identifier;
    relay.sequence_number = 707;
    relay.subject = "topic.reclaim_storage";
    relay.origin_timestamp_milliseconds = 1000;
    relay.pending_peers = {saturated_handle};
    relay.needs_shared_memory_write = false;
    relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(256, 0xAB);
    relay.creation_time = std::chrono::steady_clock::now();
    relay_tracker.add_relay(std::move(relay));

    deferred_queue.drain();

    // The peer is still saturated, so the relay remains pending with sliced chunk_descriptors,
    // and deferred_payload_storage must be released immediately after slicing.
    ASSERT_EQ(relay_tracker.relay_count(), 1u);
    EXPECT_FALSE(relay_tracker.pending_relays().front().chunk_descriptors.empty());
    EXPECT_EQ(relay_tracker.pending_relays().front().deferred_payload_storage, nullptr);
}

/**
 * @brief Verify that MeshDeferredRelayQueue::process_deferred_shared_memory_relay clears needs_shared_memory_write when target peers are empty or shared memory is unavailable so the relay completes cleanly.
 */
TEST_F(DeferredRelayQueueTest, MeshDeferredRelayQueueClearsUnexecutableSharedMemoryWriteAndCompletesRelay)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    bool service_outbound_invoked = false;
    uint64_t acknowledged_sequence = 0;

    MeshDeferredRelayQueue deferred_queue(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        [&service_outbound_invoked]()
        {
            service_outbound_invoked = true;
        },
        [&acknowledged_sequence](struct lws *, uint64_t const sequence_number, NodeIdentifier const &)
        {
            acknowledged_sequence = sequence_number;
        },
        [](uint64_t, uint64_t, std::size_t, std::string const &, int64_t, NodeIdentifier const &) -> std::shared_ptr<MessageDescriptor>
        {
            return nullptr;
        });

    NodeIdentifier const source_identifier = {0x86, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    auto *ingress_stream = reinterpret_cast<struct lws *>(0x8610);
    reactor.pause_stream(ingress_stream);
    ASSERT_TRUE(reactor.is_stream_paused(ingress_stream));

    MeshPendingReliableRelay relay;
    relay.source_websocket_instance = ingress_stream;
    relay.deferred_acknowledgment_peer = ingress_stream;
    relay.source_identifier = source_identifier;
    relay.sequence_number = 8610;
    relay.subject = "topic.unexecutable_shm";
    relay.needs_shared_memory_write = true;
    // Empty deferred_shared_memory_target_peers makes the shared memory write permanently unexecutable.
    relay.deferred_shared_memory_target_peers.clear();
    relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(32, 0xAB);

    relay_tracker.add_relay(std::move(relay));
    ASSERT_EQ(relay_tracker.relay_count(), 1u);

    deferred_queue.drain();

    EXPECT_EQ(relay_tracker.relay_count(), 0u);
    EXPECT_EQ(acknowledged_sequence, 8610u);
    EXPECT_FALSE(reactor.is_stream_paused(ingress_stream));
    EXPECT_FALSE(service_outbound_invoked);
}

/**
 * @brief Verify that MeshDeferredRelayQueue::drain enforces TargetFilter on missing_chunks (preventing LOCAL_SHARED_MEMORY_ONLY chunks from being enqueued on remote peers and REMOTE_ONLY chunks on local shared memory peers) and releases the shared memory lease when a deferred local shared memory peer disallows the subject.
 */
TEST_F(DeferredRelayQueueTest, MeshDeferredRelayQueueEnforcesTargetFilterOnMissingChunksAndReleasesLeaseOnDisallowedSubject)
{
    auto *local_shm_handle = reinterpret_cast<struct lws *>(0x9801);
    PeerSession *local_shm_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, local_shm_handle, "127.0.0.1:27411", false);
    ASSERT_NE(local_shm_session, nullptr);
    NodeIdentifier const local_shm_identifier = {0x98, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    local_shm_session->set_remote_identifier(local_shm_identifier);
    local_shm_session->set_is_local_shared_memory(true);

    auto *remote_handle = reinterpret_cast<struct lws *>(0x9802);
    PeerSession *remote_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, remote_handle, "192.168.80.10:27412", false);
    ASSERT_NE(remote_session, nullptr);
    NodeIdentifier const remote_identifier = {0x98, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    remote_session->set_remote_identifier(remote_identifier);
    remote_session->set_is_local_shared_memory(false);

    NodeIdentifier const origin_identifier = this->m_communication_manager->node_identifier_bytes();
    SharedMemoryManager *shared_memory = this->m_communication_manager->transport_context().shared_memory_manager();
    ASSERT_NE(shared_memory, nullptr);

    std::vector<uint8_t> const payload = {0xAA, 0xBB, 0xCC, 0xDD};
    auto const optional_offset = shared_memory->write_payload(origin_identifier, 9800, payload.data(), payload.size(), {local_shm_identifier}, this->m_communication_manager->now());
    ASSERT_TRUE(optional_offset.has_value());
    EXPECT_TRUE(shared_memory->has_active_lease(origin_identifier, 9800));

    auto shm_descriptor = this->m_communication_manager->outbound_pipeline().create_shared_memory_descriptor(9800, optional_offset.value(), payload.size(), "mixed.deferred.topic", 1000, origin_identifier, ReliabilityMode::RELIABLE, MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);
    ASSERT_NE(shm_descriptor, nullptr);

    SlotDescriptor wire_slot = this->m_communication_manager->arena().acquire_slot(64);
    ASSERT_TRUE(wire_slot.is_valid());
    auto remote_descriptor = std::make_shared<MessageDescriptor>(std::move(wire_slot), nullptr, 16, 16, 1, 15, 9800, 0, 1, ReliabilityMode::RELIABLE, this->m_communication_manager->now(), true, "mixed.deferred.topic", origin_identifier);
    remote_descriptor->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);

    // Record shm_descriptor for local_shm_handle and remote_descriptor for remote_handle.
    // Because both have chunk_index == 0, insert_chunk_descriptor_ordered retains shm_descriptor (LOCAL_SHARED_MEMORY_ONLY).
    // When drain() runs, remote_session must NOT receive shm_descriptor (TargetFilter::LOCAL_SHARED_MEMORY_ONLY),
    // and when local_shm_session updates its outgoing filter to disallow "mixed.deferred.topic",
    // drain() must release local_shm_identifier's shared memory lease!
    this->m_communication_manager->outbound_pipeline().relay_router().relay_tracker().record_or_update_pending_chunk(shm_descriptor, local_shm_handle, this->m_communication_manager->now());
    this->m_communication_manager->outbound_pipeline().relay_router().relay_tracker().record_or_update_pending_chunk(remote_descriptor, remote_handle, this->m_communication_manager->now());

    PeerLimit disallow_outgoing_limit;
    disallow_outgoing_limit.outgoing = SubjectFilter({"allowed.only"}, {});
    local_shm_session->set_limit(disallow_outgoing_limit);

    while (local_shm_session->pop_next_chunk() != nullptr)
    {
    }
    while (remote_session->pop_next_chunk() != nullptr)
    {
    }

    this->m_communication_manager->outbound_pipeline().drain_pending_reliable_relays();

    EXPECT_FALSE(shared_memory->has_active_lease(origin_identifier, 9800));
    EXPECT_EQ(local_shm_session->pending_count(), 0u);
    EXPECT_EQ(remote_session->pending_count(), 0u);
}
