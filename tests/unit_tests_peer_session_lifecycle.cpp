/**
 * @file unit_tests_peer_session_lifecycle.cpp
 * @brief Unit tests for peer session state, mutation callbacks, and session store lifetime.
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
     * @brief Test suite fixture for PeerSessionLifecycleTest.
     */
    class PeerSessionLifecycleTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that PeerSession destructor disconnects any active child stream.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionDestructorDisconnectsActiveChildStream)
{
    struct lws *const fake_root_websocket = reinterpret_cast<struct lws *>(0x11110000);
    struct lws *const fake_child_stream_websocket = reinterpret_cast<struct lws *>(0x22220000);

    struct lws *disconnected_websocket = nullptr;
    auto disconnect_controller = [&disconnected_websocket](struct lws *target_websocket)
    {
        disconnected_websocket = target_websocket;
    };

    {
        PeerSession session(fake_root_websocket, "127.0.0.1:9001", false, 16);
        session.set_stream_disconnect_controller(disconnect_controller);
        session.attach_active_stream(fake_child_stream_websocket, 1, test_node_identifier);
        EXPECT_EQ(session.active_stream_websocket_instance(), fake_child_stream_websocket);
    }

    EXPECT_EQ(disconnected_websocket, fake_child_stream_websocket);
}

/**
 * @brief Verify that PeerSession move-assignment disconnects any previous active child stream.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionMoveAssignmentDisconnectsPreviousActiveChildStream)
{
    struct lws *const fake_root_websocket_first = reinterpret_cast<struct lws *>(0x10000000);
    struct lws *const fake_child_stream_websocket_first = reinterpret_cast<struct lws *>(0x20000000);
    struct lws *const fake_root_websocket_second = reinterpret_cast<struct lws *>(0x30000000);

    struct lws *disconnected_websocket = nullptr;
    auto disconnect_controller = [&disconnected_websocket](struct lws *target_websocket)
    {
        disconnected_websocket = target_websocket;
    };

    PeerSession session_first(fake_root_websocket_first, "127.0.0.1:9001", false, 16);
    session_first.set_stream_disconnect_controller(disconnect_controller);
    session_first.attach_active_stream(fake_child_stream_websocket_first, 1, test_node_identifier);

    PeerSession session_second(fake_root_websocket_second, "127.0.0.1:9002", false, 16);

    EXPECT_EQ(disconnected_websocket, nullptr);
    session_first = std::move(session_second);
    EXPECT_EQ(disconnected_websocket, fake_child_stream_websocket_first);
}

/**
 * @brief Verify that PeerSession triggers mutation callbacks on identifier mutations.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionMutationCallbackOnIdentifierChange)
{
    PeerSession session(nullptr, "127.0.0.1:9000", false, 64, PeerLimit{});
    uint32_t mutation_count = 0;

    session.set_on_mutation_callback(
        [&mutation_count]()
        {
            ++mutation_count;
        });

    session.set_endpoint_identifier(EndpointIdentifier{42});
    EXPECT_EQ(mutation_count, 1U);

    NodeIdentifier new_identifier{};
    new_identifier.fill(7);
    session.set_remote_identifier(new_identifier);
    EXPECT_EQ(mutation_count, 2U);
}

/**
 * @brief Verify that PeerSession::set_is_local_shared_memory triggers the on_mutation_callback.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionSetChannelTypeInvokesMutationCallback)
{
    auto *dummy_handle = reinterpret_cast<struct lws *>(0xABCD);
    PeerSession session(dummy_handle, "test-peer", false, 100);

    bool callback_invoked = false;
    session.set_on_mutation_callback(
        [&callback_invoked]()
        {
            callback_invoked = true;
        });

    session.set_is_local_shared_memory(true);
    EXPECT_TRUE(callback_invoked);
}

/**
 * @brief Verify that PeerSession set_peer_address invokes the mutation callback.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionSetPeerAddressInvokesMutationCallback)
{
    PeerSession session(nullptr, "127.0.0.1:39998", true, 64, PeerLimit());
    bool mutation_callback_invoked = false;

    session.set_on_mutation_callback(
        [&mutation_callback_invoked]()
        {
            mutation_callback_invoked = true;
        });

    session.set_peer_address("127.0.0.1:39999");
    EXPECT_TRUE(mutation_callback_invoked);
    EXPECT_EQ(session.peer_address(), "127.0.0.1:39999");
}

/**
 * @brief Verify that PeerSession delegates maximum_pending_frames cleanly to transmission queue.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionDelegatesMaximumPendingFrames)
{
    std::size_t const expected_limit = 128;
    PeerSession session(nullptr, "127.0.0.1:39999", true, expected_limit, PeerLimit());

    EXPECT_EQ(session.maximum_pending_frames(), expected_limit);

    PeerSession moved_session(std::move(session));
    EXPECT_EQ(moved_session.maximum_pending_frames(), expected_limit);
}

/**
 * @brief Verify that PeerSession move operations clear mutation callbacks on the moved-from instance.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionMoveOperationsResetMutationCallback)
{
    auto *dummy_websocket = reinterpret_cast<struct lws *>(0xABCD01);
    PeerSession source_session(dummy_websocket, "127.0.0.1:9000", true, 64, PeerLimit{});

    bool callback_executed = false;
    source_session.set_on_mutation_callback(
        [&callback_executed]()
        {
            callback_executed = true;
        });

    PeerSession moved_session(std::move(source_session));

    EXPECT_FALSE(callback_executed);
    EXPECT_FALSE(source_session.is_handshake_completed());
    EXPECT_EQ(source_session.websocket_instance(), nullptr);

    auto *other_websocket = reinterpret_cast<struct lws *>(0xABCD02);
    PeerSession target_session(other_websocket, "127.0.0.1:9001", true, 64, PeerLimit{});

    target_session = std::move(moved_session);

    EXPECT_FALSE(callback_executed);
    EXPECT_EQ(moved_session.websocket_instance(), nullptr);
}

/**
 * @brief Verify that PeerSession move operations clear remote_identifier on the moved-from instance.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionMoveOperationsResetRemoteIdentifier)
{
    auto *dummy_websocket = reinterpret_cast<struct lws *>(0x8002);
    PeerSession source_session(dummy_websocket, "127.0.0.1:8002", true, 64);

    NodeIdentifier const sample_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};
    source_session.set_remote_identifier(sample_identifier);
    EXPECT_EQ(source_session.remote_identifier(), sample_identifier);

    // Move construct target_session
    PeerSession moved_session(std::move(source_session));
    EXPECT_EQ(moved_session.remote_identifier(), sample_identifier);

    // Moved-from source_session must have its remote_identifier zeroed out
    NodeIdentifier const empty_identifier{};
    EXPECT_EQ(source_session.remote_identifier(), empty_identifier);

    // Move assign into assigned_session
    auto *dummy_websocket_two = reinterpret_cast<struct lws *>(0x8003);
    PeerSession assigned_session(dummy_websocket_two, "127.0.0.1:8003", false, 32);

    assigned_session = std::move(moved_session);
    EXPECT_EQ(assigned_session.remote_identifier(), sample_identifier);
    EXPECT_EQ(moved_session.remote_identifier(), empty_identifier);
}

/**
 * @brief Verify that PeerSession::nullify_stream_references resets active chunk bytes sent even when aborted sequence is already popped.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionNullifyStreamReferencesResetsActiveChunkBytesSentWhenSequencePopped)
{
    auto *root_websocket = reinterpret_cast<struct lws *>(0x9001);
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0x9002);

    PeerSession session(root_websocket, "127.0.0.1:27400", true, 16);

    NodeIdentifier const source_identifier = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x00};

    session.attach_active_stream(child_stream_websocket, 42, source_identifier);
    session.advance_active_chunk_bytes_sent(128);
    EXPECT_EQ(session.active_chunk_bytes_sent(), 128u);

    // Nullify the active child stream when no chunks of sequence 42 remain in the queue
    session.nullify_stream_references(child_stream_websocket);

    EXPECT_EQ(session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(session.active_stream_sequence_number(), 0u);
    EXPECT_EQ(session.active_chunk_bytes_sent(), 0u);
}

/**
 * @brief Verify that PeerSession::enqueue_chunk stream eviction callback resets active chunk bytes sent.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionEnqueueChunkActiveStreamEvictionResetsActiveChunkBytesSent)
{
    auto *root_websocket = reinterpret_cast<struct lws *>(0x9010);
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0x9011);

    PeerSession session(root_websocket, "127.0.0.1:27401", true, 1);

    NodeIdentifier const source_identifier = {0xAA, 0xBB, 0xCC, 0xDD, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00, 0xEE, 0xFF};

    auto first_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 77, 0, 3, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "topic.test", source_identifier);

    auto blocking_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 88, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.other", source_identifier);

    auto second_chunk_of_active_sequence = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 77, 1, 3, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "", source_identifier);

    // Fill the queue of capacity 1 with blocking_chunk (sequence 88)
    EXPECT_TRUE(session.enqueue_chunk(blocking_chunk, false, 0, std::chrono::steady_clock::now()));

    // Attach active stream for sequence 77 (whose chunk 0 was already popped or partially sent)
    session.attach_active_stream(child_stream_websocket, 77, source_identifier);
    session.bind_active_chunk(first_chunk.get());
    session.advance_active_chunk_bytes_sent(24);
    EXPECT_EQ(session.active_chunk_bytes_sent(), 24u);

    bool stream_disconnected = false;
    session.set_stream_disconnect_controller(
        [&stream_disconnected, child_stream_websocket](struct lws *instance)
        {
            if (instance == child_stream_websocket)
                stream_disconnected = true;
        });

    // Enqueueing chunk 1 of sequence 77 fails due to saturation (capacity 1) and triggers active stream abort for sequence 77
    EXPECT_FALSE(session.enqueue_chunk(second_chunk_of_active_sequence, false, 0, std::chrono::steady_clock::now()));

    EXPECT_TRUE(stream_disconnected);
    EXPECT_EQ(session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(session.active_stream_sequence_number(), 0u);
    EXPECT_EQ(session.active_chunk_bytes_sent(), 0u);
}

/**
 * @brief Verify that PeerSession::request_write does not invoke write notifier twice when active stream equals root websocket instance.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionRequestWriteAvoidsDuplicateNotificationWhenActiveStreamMatchesRootHandle)
{
    auto *root_websocket = reinterpret_cast<struct lws *>(0x9020);
    PeerSession session(root_websocket, "127.0.0.1:27402", true, 16);

    NodeIdentifier const source_identifier = {0x01, 0x01, 0x01, 0x01, 0x02, 0x02, 0x02, 0x02, 0x03, 0x03, 0x03, 0x03, 0x04, 0x04, 0x04, 0x04};

    std::vector<struct lws *> notified_handles;
    session.set_write_notifier(
        [&notified_handles](struct lws *instance)
        {
            notified_handles.push_back(instance);
        });

    session.attach_active_stream(root_websocket, 15, source_identifier);
    session.request_write();

    ASSERT_EQ(notified_handles.size(), 1u);
    EXPECT_EQ(notified_handles[0], root_websocket);
}

/**
 * @brief Verify that PeerSessionStore safely handles null instances, empty addresses, empty identifiers, and invalid endpoints.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionStoreNullAndEmptyInputProtection)
{
    PeerSessionStore store;
    NodeIdentifier const empty_identifier{};

    EXPECT_EQ(store.find(static_cast<struct lws *>(nullptr)), nullptr);
    EXPECT_EQ(store.find(EndpointIdentifier::INVALID), nullptr);
    EXPECT_FALSE(store.erase(nullptr));

    std::lock_guard<sss::communication::concurrency::RecursiveMutex> session_lock(store.mutex());
    EXPECT_EQ(store.find_locked(static_cast<struct lws *>(nullptr)), nullptr);
    EXPECT_EQ(store.find_locked(EndpointIdentifier::INVALID), nullptr);
    EXPECT_EQ(store.find_by_address_locked(""), nullptr);
    EXPECT_EQ(store.find_by_identifier_locked(empty_identifier), nullptr);
    EXPECT_FALSE(store.erase_locked(nullptr));
}

/**
 * @brief Verify that PeerSessionStore safely rejects null websocket instances and null session pointers on insertion.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionStoreInsertNullProtection)
{
    PeerSessionStore session_store;
    auto *dummy_handle = reinterpret_cast<struct lws *>(0x8001);

    EXPECT_EQ(session_store.insert(nullptr, std::make_unique<PeerSession>(dummy_handle, "127.0.0.1:8001", false, 16)), nullptr);
    EXPECT_EQ(session_store.insert(dummy_handle, nullptr), nullptr);
    EXPECT_EQ(session_store.insert_locked(nullptr, std::make_unique<PeerSession>(dummy_handle, "127.0.0.1:8001", false, 16)), nullptr);
    EXPECT_EQ(session_store.insert_locked(dummy_handle, nullptr), nullptr);
}

/**
 * @brief Verify that PeerSessionStore::erase, clear, and overwrite detach the mutation callback from removed PeerSession instances.
 */
TEST_F(PeerSessionLifecycleTest, PeerSessionStoreDetachesMutationCallbackBeforeDestructionOrReplacement)
{
    PeerSessionStore session_store;

    auto *first_websocket = reinterpret_cast<struct lws *>(0xA001);
    auto first_session = std::make_unique<PeerSession>(first_websocket, "127.0.0.1:27501", true, 16);
    first_session->set_handshake_completed(true);

    // When first_session is destroyed during erase, its stream_disconnect_controller runs.
    // Verify that even if stream_disconnect_controller mutates the session being destroyed, it does not trigger PeerSessionStore::update_snapshot().
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0xA002);
    NodeIdentifier const remote_identifier = {0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0, 0xC0, 0xD0, 0xE0, 0xF0, 0x01};
    first_session->set_remote_identifier(remote_identifier);
    first_session->attach_active_stream(child_stream_websocket, 55, remote_identifier);

    PeerSession *raw_first_session = first_session.get();
    bool disconnect_invoked = false;
    session_store.set_stream_disconnect_controller(
        [&disconnect_invoked, raw_first_session](struct lws *)
        {
            disconnect_invoked = true;
            // Mutating session inside destructor callback must not invoke a dangling or reentrant store callback
            raw_first_session->set_handshake_completed(false);
        });

    session_store.insert(first_websocket, std::move(first_session));
    ASSERT_NE(session_store.routing_snapshot(), nullptr);
    EXPECT_EQ(session_store.routing_snapshot()->connected_peers.size(), 1u);

    EXPECT_TRUE(session_store.erase(first_websocket));
    EXPECT_TRUE(disconnect_invoked);
    ASSERT_NE(session_store.routing_snapshot(), nullptr);
    EXPECT_TRUE(session_store.routing_snapshot()->connected_peers.empty());
}

/**
 * @brief Verify that multi-lane PeerSession routes chunks consistently by subject hash and keeps streams open after sequence release.
 */
TEST_F(PeerSessionLifecycleTest, MultiLaneSubjectRoutingOwnershipAndReleasePreservesStream)
{
    auto *root_websocket = reinterpret_cast<struct lws *>(0xB001);
    PeerSessionStore session_store;
    auto session = std::make_unique<PeerSession>(root_websocket, "127.0.0.1:27600", true, 32, PeerLimit{}, 4);
    EXPECT_EQ(session->reliable_stream_pool_size(), 4u);

    MemoryArena test_arena(262144, 65536, 0);
    std::vector<uint8_t> const multi_chunk_payload((80 * 1024), 0x4A);
    auto sliced_chunks = message_slicer::slice(test_arena, test_node_identifier, "sensor/lidar", multi_chunk_payload.data(), multi_chunk_payload.size(), ReliabilityMode::RELIABLE, 101ULL, std::chrono::steady_clock::now(), nullptr);
    ASSERT_GE(sliced_chunks.size(), 2u);
    EXPECT_EQ(sliced_chunks[0]->subject(), "sensor/lidar");
    EXPECT_TRUE(sliced_chunks[1]->subject().empty());
    EXPECT_NE(sliced_chunks[0]->subject_hash(), 0ULL);
    EXPECT_EQ(sliced_chunks[0]->subject_hash(), sliced_chunks[1]->subject_hash());

    std::size_t const chunk_zero_lane = session->resolve_lane_index(*sliced_chunks[0]);
    std::size_t const chunk_one_lane = session->resolve_lane_index(*sliced_chunks[1]);
    EXPECT_EQ(chunk_zero_lane, chunk_one_lane);
    EXPECT_LT(chunk_zero_lane, 4u);

    auto *lane_zero_stream = reinterpret_cast<struct lws *>(0xB100);
    auto *lane_one_stream = reinterpret_cast<struct lws *>(0xB101);
    auto *lane_two_stream = reinterpret_cast<struct lws *>(0xB102);

    session->attach_lane_stream(0, lane_zero_stream);
    session->attach_lane_stream(1, lane_one_stream);
    session->attach_lane_stream(2, lane_two_stream);

    EXPECT_TRUE(session->owns_stream(lane_zero_stream));
    EXPECT_TRUE(session->owns_stream(lane_one_stream));
    EXPECT_TRUE(session->owns_stream(lane_two_stream));
    EXPECT_FALSE(session->owns_stream(reinterpret_cast<struct lws *>(0xB199)));
    ASSERT_TRUE(session->find_lane_index_by_stream(lane_one_stream).has_value());
    EXPECT_EQ(session->find_lane_index_by_stream(lane_one_stream).value(), 1u);
    EXPECT_EQ(session->active_stream_handles().size(), 3u);

    session->bind_lane_sequence(1, 50ULL, test_node_identifier);
    session->bind_lane_chunk(1, sliced_chunks[0].get());
    session->advance_lane_chunk_bytes_sent(1, 32u);
    EXPECT_EQ(session->lane_chunk_bytes_sent(1), 32u);

    session->release_lane_sequence(1);
    EXPECT_EQ(session->reliable_stream_lane(1).stream_websocket_instance, lane_one_stream);
    EXPECT_EQ(session->reliable_stream_lane(1).active_sequence_number, 0ULL);
    EXPECT_EQ(session->lane_chunk_bytes_sent(1), 0u);

    PeerSession *inserted_session = session_store.insert(root_websocket, std::move(session));
    ASSERT_NE(inserted_session, nullptr);
    struct lws *resolved_parent = nullptr;
    EXPECT_EQ(session_store.resolve_session(lane_two_stream, resolved_parent), inserted_session);
    EXPECT_EQ(resolved_parent, root_websocket);
}

/**
 * @brief Verify that nullifying one lane stream isolates sibling lanes and idle stream closure records no drop.
 */
TEST_F(PeerSessionLifecycleTest, NullifyStreamReferencesIsolatesFailingLaneAndIdleStream)
{
    auto *root_websocket = reinterpret_cast<struct lws *>(0xC001);
    auto *lane_zero_stream = reinterpret_cast<struct lws *>(0xC100);
    auto *lane_one_stream = reinterpret_cast<struct lws *>(0xC101);
    auto *lane_two_stream = reinterpret_cast<struct lws *>(0xC102);

    PeerSession session(root_websocket, "127.0.0.1:27601", true, 32, PeerLimit{}, 4);
    session.attach_lane_stream(0, lane_zero_stream);
    session.bind_lane_sequence(0, 10ULL, test_node_identifier);
    session.attach_lane_stream(1, lane_one_stream);
    session.bind_lane_sequence(1, 20ULL, test_node_identifier);
    session.attach_lane_stream(2, lane_two_stream);

    auto chunk_sequence_ten = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 9, 10ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic/alpha", test_node_identifier);
    auto chunk_sequence_twenty = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 9, 20ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic/beta", test_node_identifier);

    EXPECT_TRUE(session.enqueue_chunk(chunk_sequence_ten, false, 0));
    EXPECT_TRUE(session.enqueue_chunk(chunk_sequence_twenty, false, 0));
    EXPECT_EQ(session.pending_count(), 2u);

    // Closing active lane 1 purges only sequence 20 while preserving lanes 0 and 2
    session.nullify_stream_references(lane_one_stream);
    EXPECT_EQ(session.reliable_stream_lane(1).stream_websocket_instance, nullptr);
    EXPECT_EQ(session.reliable_stream_lane(1).active_sequence_number, 0ULL);
    EXPECT_TRUE(session.is_sequence_dropped(test_node_identifier, 20ULL));
    EXPECT_FALSE(session.is_sequence_dropped(test_node_identifier, 10ULL));
    EXPECT_EQ(session.reliable_stream_lane(0).stream_websocket_instance, lane_zero_stream);
    EXPECT_EQ(session.reliable_stream_lane(0).active_sequence_number, 10ULL);
    EXPECT_EQ(session.reliable_stream_lane(2).stream_websocket_instance, lane_two_stream);
    EXPECT_EQ(session.pending_count(), 1u);

    // Closing idle lane 2 releases its handle without recording any dropped sequence
    session.nullify_stream_references(lane_two_stream);
    EXPECT_EQ(session.reliable_stream_lane(2).stream_websocket_instance, nullptr);
    EXPECT_FALSE(session.is_sequence_dropped(test_node_identifier, 10ULL));
    EXPECT_EQ(session.pending_count(), 1u);
}
