/**
 * @file unit_tests_relay_acknowledgment.cpp
 * @brief Unit tests for reliable relay acknowledgments and flow control stream resumption.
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
     * @brief Test suite fixture for RelayAcknowledgmentCoordinatorTest.
     */
    class RelayAcknowledgmentCoordinatorTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that RelayAcknowledgmentCoordinator rejects sending acknowledgments for sequence zero.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, RelayAcknowledgmentCoordinatorSequenceZeroProtection)
{
    struct lws *const fake_websocket_handle = reinterpret_cast<struct lws *>(0x1234);
    NodeIdentifier const origin_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

    auto &relay_router = this->m_communication_manager->outbound_pipeline().relay_router();
    relay_router.send_acknowledgment(fake_websocket_handle, 0, origin_identifier);

    EXPECT_EQ(relay_router.pending_acknowledgments().size(), 0u);
}

/**
 * @brief Verify that RelayAcknowledgmentCoordinator resumes session ingress pause state on child stream.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, ResumeFlowControlledStreamsResumesSessionChildStream)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    NetworkReactor &reactor = this->m_communication_manager->network_reactor();
    PeerSessionStore &session_store = this->m_communication_manager->mesh_engine().session_manager().session_store();

    auto *session_websocket = reinterpret_cast<struct lws *>(0x805001);
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0x805002);

    PeerSession *session = this->m_communication_manager->register_mock_peer(session_websocket, "127.0.0.1:26299", true);
    ASSERT_NE(session, nullptr);
    session->set_handshake_completed(true);
    session->attach_active_stream(child_stream_websocket, 1, test_node_identifier);

    session->set_stream_pause_controller(
        [&reactor](struct lws *stream_handle, bool const paused)
        {
            if (paused)
                reactor.pause_stream(stream_handle);
            else
                reactor.resume_stream(stream_handle);
        });

    session->set_ingress_paused(true);
    EXPECT_TRUE(reactor.is_stream_paused(child_stream_websocket));
    EXPECT_TRUE(reactor.is_stream_paused(session_websocket));

    this->m_communication_manager->mesh_engine().outbound_pipeline().relay_router().resume_flow_controlled_streams();

    EXPECT_FALSE(reactor.is_stream_paused(child_stream_websocket));
    EXPECT_FALSE(reactor.is_stream_paused(session_websocket));
}

/**
 * @brief Verify that CommunicationManager::process resumes flow-controlled streams during poll pass after arena saturation relaxes.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, CommunicationManagerProcessResumesFlowControlledStreamsAfterArenaRelaxation)
{
    auto *paused_stream = reinterpret_cast<struct lws *>(0x8620);
    this->m_communication_manager->network_reactor().pause_stream(paused_stream);
    ASSERT_TRUE(this->m_communication_manager->network_reactor().is_stream_paused(paused_stream));

    // Executing a poll pass when arena saturation is below resume threshold and no relays/assemblies are pending
    // must resume the paused stream even if no new inbound assemblies were drained.
    EXPECT_FALSE(this->m_communication_manager->process(0));
    EXPECT_FALSE(this->m_communication_manager->network_reactor().is_stream_paused(paused_stream));
}

/**
 * @brief Verify that CommunicationManager::pop_message resumes flow-controlled streams even when the queue is already empty.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, CommunicationManagerPopMessageResumesFlowControlledStreamsWhenEmpty)
{
    auto *paused_stream = reinterpret_cast<struct lws *>(0x9120);
    this->m_communication_manager->network_reactor().pause_stream(paused_stream);
    ASSERT_TRUE(this->m_communication_manager->network_reactor().is_stream_paused(paused_stream));

    auto const popped = this->m_communication_manager->pop_message();
    EXPECT_FALSE(popped.has_value());
    EXPECT_FALSE(this->m_communication_manager->network_reactor().is_stream_paused(paused_stream));
}

/**
 * @brief Verify that MeshRelayRouter::relay_wire_frame does not defer a peer to saturated_peers or pause the ingress stream when the target peer rejected the chunk because the sequence was already dropped.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, MeshRelayRouterRelayWireFrameSkipsDeferralAndIngressPauseWhenTargetPeerDroppedSequence)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);

    MeshRelayRouter relay_router(
        context, reactor, session_store, descriptor_pool, outbound_queue,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        });

    auto *ingress_handle = reinterpret_cast<struct lws *>(0x8310);
    auto ingress_session = std::make_unique<PeerSession>(ingress_handle, "192.168.1.210:8310", false, 16);
    ingress_session->set_handshake_completed(true);
    NodeIdentifier const origin_identifier = {0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0, 0xC0, 0xD0, 0xE0, 0xF0, 0x01};
    ingress_session->set_remote_identifier(origin_identifier);
    PeerSession *raw_ingress_session = session_store.insert(ingress_handle, std::move(ingress_session));
    ASSERT_NE(raw_ingress_session, nullptr);

    auto *target_handle = reinterpret_cast<struct lws *>(0x8311);
    auto target_session = std::make_unique<PeerSession>(target_handle, "192.168.1.211:8311", false, 16);
    target_session->set_handshake_completed(true);
    NodeIdentifier const target_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F, 0x30};
    target_session->set_remote_identifier(target_identifier);
    target_session->record_dropped_sequence(origin_identifier, 888);
    ASSERT_TRUE(target_session->is_sequence_dropped(origin_identifier, 888));

    PeerSession *raw_target_session = session_store.insert(target_handle, std::move(target_session));
    ASSERT_NE(raw_target_session, nullptr);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(888);
    data_frame->set_chunk_index(1);
    data_frame->set_total_chunks(2);
    data_frame->set_payload("continuation");

    std::vector<uint8_t> const raw_wire_bytes = {0x04, 0x08, 0x01, 0x10, 0x02};
    MeshRelayDecision relay_decision;
    relay_decision.has_remote_peers = true;
    relay_decision.relay_subject = "topic.dropped_relay";
    relay_decision.remote_endpoint_targets.push_back(raw_target_session->endpoint_identifier());

    EXPECT_TRUE(relay_router.relay_wire_frame(ingress_handle, frame, *data_frame, raw_wire_bytes.data(), raw_wire_bytes.size(), 1, relay_decision));

    // Because the sequence was already dropped on target_session, no pending relay should be created.
    EXPECT_EQ(relay_router.pending_reliable_relays().size(), 0u);
    EXPECT_TRUE(reactor.paused_streams().empty());
}

/**
 * @brief Verify that MeshIngressDispatcher safely handles acknowledgment frames with zero sequence.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, MeshIngressDispatcherAcknowledgmentZeroSequenceProtection)
{
    auto *dummy_handle = reinterpret_cast<struct lws *>(0xABCD);
    auto session = std::make_unique<PeerSession>(dummy_handle, "test-peer", false, 100);
    session->set_handshake_completed(true);

    proto::MeshFrame frame;
    NodeIdentifier source_identifier{};
    source_identifier.fill(7);
    frame.set_source_universally_unique_identifier(source_identifier.data(), source_identifier.size());

    auto *acknowledgment = frame.mutable_acknowledgment();
    acknowledgment->set_sequence_number(0);

    std::string serialized_frame;
    ASSERT_TRUE(frame.SerializeToString(&serialized_frame));

    std::vector<std::pair<Message, struct lws *>> completed_messages;
    MeshIngressDispatcher &dispatcher = this->m_communication_manager->mesh_engine().inbound_pipeline().ingress_dispatcher();
    EXPECT_TRUE(dispatcher.process_incoming_frame(dummy_handle, session.get(), reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), 0, nullptr, completed_messages));
}

/**
 * @brief Verify that MeshIngressDispatcher sends an acknowledgment for a malformed shared memory frame with non-zero sequence number and invalid chunk metadata so the sender's shared memory lease is released immediately.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, MeshIngressDispatcherAcknowledgesSharedMemoryFrameWithInvalidChunkBounds)
{
    auto *peer_websocket = reinterpret_cast<struct lws *>(0xB001);
    PeerSession *session = this->m_communication_manager->register_mock_peer(peer_websocket, "127.0.0.1:27502", false);
    ASSERT_NE(session, nullptr);

    NodeIdentifier const remote_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F, 0x30};
    session->set_remote_identifier(remote_identifier);
    session->set_is_local_shared_memory(true);

    // Construct a shared memory DataFrame with sequence_number = 88, but invalid total_chunks = 0
    proto::MeshFrame malformed_shared_memory_frame;
    malformed_shared_memory_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    malformed_shared_memory_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());

    auto *data_frame = malformed_shared_memory_frame.mutable_data();
    data_frame->set_sequence_number(88);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(0); // Invalid total_chunks
    data_frame->set_subject("shm/malformed/bounds");
    data_frame->set_shared_memory_offset(64);
    data_frame->set_shared_memory_length(128);

    std::size_t const protobuf_size = malformed_shared_memory_frame.ByteSizeLong();
    std::size_t const varint_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
    std::vector<uint8_t> wire_buffer((varint_size + protobuf_size));
    variable_length_integer_codec::encode_uint32(wire_buffer.data(), static_cast<uint32_t>(protobuf_size));
    ASSERT_TRUE(malformed_shared_memory_frame.SerializeToArray((wire_buffer.data() + varint_size), static_cast<int>(protobuf_size)));

    std::size_t const pending_before = session->pending_count();
    bool const processed = this->m_communication_manager->process_incoming_frame(peer_websocket, session, (wire_buffer.data() + varint_size), protobuf_size, wire_buffer.data(), wire_buffer.size(), varint_size, nullptr);

    EXPECT_TRUE(processed);
    // Verify that an acknowledgment frame was enqueued on the peer session
    EXPECT_EQ(session->pending_count(), (pending_before + 1));
}

/**
 * @brief Verify that ReliableRelayTracker::record_acknowledgment rejects null WebSocket handles and invalid or local-node EndpointIdentifiers.
 */
TEST_F(RelayAcknowledgmentCoordinatorTest, ReliableRelayTrackerRejectsInvalidHandlesAndEndpointsInRecordAcknowledgment)
{
    ReliableRelayTracker relay_tracker;
    NodeIdentifier const valid_origin = {0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    auto const current_time = std::chrono::steady_clock::now();

    // Null websocket_instance must be rejected
    relay_tracker.record_acknowledgment(static_cast<struct lws *>(nullptr), 101, valid_origin, current_time);
    EXPECT_TRUE(relay_tracker.pending_acknowledgments().empty());

    // INVALID and LOCAL_NODE EndpointIdentifiers must be rejected
    relay_tracker.record_acknowledgment(EndpointIdentifier::INVALID, 102, valid_origin, current_time);
    relay_tracker.record_acknowledgment(EndpointIdentifier::LOCAL_NODE, 103, valid_origin, current_time);
    EXPECT_TRUE(relay_tracker.pending_acknowledgments().empty());

    // Valid EndpointIdentifier and valid WebSocket handle must be recorded
    auto *valid_handle = reinterpret_cast<struct lws *>(0x9201);
    relay_tracker.record_acknowledgment(valid_handle, 104, valid_origin, current_time);
    relay_tracker.record_acknowledgment(static_cast<EndpointIdentifier>(5), 105, valid_origin, current_time);
    EXPECT_EQ(relay_tracker.pending_acknowledgments().size(), 2u);
}
