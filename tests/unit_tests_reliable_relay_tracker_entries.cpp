/**
 * @file unit_tests_reliable_relay_tracking.cpp
 * @brief Unit tests for ReliableRelayTracker state sanitization, order enforcement, and deferred target peer management.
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
     * @brief Test suite fixture for ReliableRelayTrackerTest.
     */
    class ReliableRelayTrackerTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that ReliableRelayTracker rejects sequence zero and empty node identifiers for acknowledgments.
 */
TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerZeroSequenceAndEmptyIdentifierProtection)
{
    ReliableRelayTracker relay_tracker;

    struct lws *const fake_websocket_handle = reinterpret_cast<struct lws *>(0x1234);
    NodeIdentifier const empty_identifier{};
    NodeIdentifier const valid_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    auto const timestamp = std::chrono::steady_clock::now();

    relay_tracker.record_acknowledgment(fake_websocket_handle, 0, valid_identifier, timestamp);
    relay_tracker.record_acknowledgment(fake_websocket_handle, 42, empty_identifier, timestamp);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 0u);

    relay_tracker.record_acknowledgment(EndpointIdentifier(99), 0, valid_identifier, timestamp);
    relay_tracker.record_acknowledgment(EndpointIdentifier(99), 42, empty_identifier, timestamp);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 0u);

    EXPECT_EQ(relay_tracker.find_relay(empty_identifier, 0), nullptr);
    EXPECT_EQ(relay_tracker.find_relay(valid_identifier, 0), nullptr);
    EXPECT_EQ(relay_tracker.find_relay(empty_identifier, 42), nullptr);

    relay_tracker.prune_dropped_sequence_peer(empty_identifier, 0, fake_websocket_handle);
    relay_tracker.prune_dropped_sequence_peer(valid_identifier, 0, fake_websocket_handle);
    relay_tracker.prune_dropped_sequence_peer(empty_identifier, 42, fake_websocket_handle);
    EXPECT_EQ(relay_tracker.relay_count(), 0u);
}

/**
 * @brief Verify that ReliableRelayTracker rejects zero sequences and empty identifiers in add_relay and record_or_update_pending_chunk.
 */

TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerAddRelayInvalidProtection)
{
    ReliableRelayTracker tracker;

    MeshPendingReliableRelay invalid_sequence_relay;
    invalid_sequence_relay.sequence_number = 0;
    invalid_sequence_relay.source_identifier.fill(1);
    tracker.add_relay(std::move(invalid_sequence_relay));
    EXPECT_TRUE(tracker.pending_relays().empty());

    MeshPendingReliableRelay invalid_identifier_relay;
    invalid_identifier_relay.sequence_number = 10;
    tracker.add_relay(std::move(invalid_identifier_relay));
    EXPECT_TRUE(tracker.pending_relays().empty());

    tracker.record_or_update_pending_chunk(nullptr, nullptr, std::chrono::steady_clock::now());
    EXPECT_TRUE(tracker.pending_relays().empty());
}

/**
 * @file unit_tests_forensic_pass_73.cpp
 * @brief Unit tests for forensic pass 73 edge case remediations.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/transport_layer_security_certificate.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

/**
 * @brief Test fixture for forensic pass 73 edge case remediations.
 */
class ForensicPass73Suite : public ::testing::Test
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
        this->m_configuration_path = create_test_configuration("pass73_test.yaml", 27306);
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
 * @brief Verify that ReliableRelayTracker prune_dropped_sequence_peer clears deferred_acknowledgment_peer when all peers are pruned.
 */

TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerPruneDroppedPeerClearsDeferredAck)
{
    ReliableRelayTracker relay_tracker;

    auto *dummy_peer = reinterpret_cast<struct lws *>(0x8001);
    auto *dummy_source = reinterpret_cast<struct lws *>(0x8002);

    NodeIdentifier source_identifier{};
    source_identifier.fill(0x44);

    MeshPendingReliableRelay pending_relay{};
    pending_relay.source_identifier = source_identifier;
    pending_relay.sequence_number = 777;
    pending_relay.source_websocket_instance = dummy_source;
    pending_relay.deferred_acknowledgment_peer = dummy_source;
    pending_relay.pending_peers.push_back(dummy_peer);
    pending_relay.creation_time = std::chrono::steady_clock::now();

    relay_tracker.add_relay(std::move(pending_relay));
    ASSERT_EQ(relay_tracker.relay_count(), 1);

    relay_tracker.prune_dropped_sequence_peer(source_identifier, 777, dummy_peer);

    MeshPendingReliableRelay *found_relay = relay_tracker.find_relay(source_identifier, 777);
    ASSERT_NE(found_relay, nullptr);
    EXPECT_TRUE(found_relay->pending_peers.empty());
    EXPECT_EQ(found_relay->deferred_acknowledgment_peer, nullptr);
}

/**
 * @brief Verify that ReliableRelayTracker::record_or_update_pending_chunk rejects null connection handles.
 */

TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerRecordOrUpdatePendingChunkRejectsNullConnectionHandle)
{
    ReliableRelayTracker tracker;
    NodeIdentifier const origin_identifier = {0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F, 0x40};

    auto descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 999, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.null_handle", origin_identifier);

    tracker.record_or_update_pending_chunk(descriptor, nullptr, std::chrono::steady_clock::now());
    EXPECT_EQ(tracker.relay_count(), 0u);
}

/**
 * @file unit_tests_forensic_pass_84.cpp
 * @brief Unit tests for forensic pass 84 dropped sequence saturation pre-checks across OutboundBroadcastPipeline, MeshRelayRouter, MeshSharedMemoryRelayHandler, PeerHandshakeCoordinator, and ReliableRelayTracker::add_relay sanitization.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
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

/**
 * @brief Test fixture for forensic pass 84 remediations.
 */
class ForensicPass84Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass84_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27324\n";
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
 * @brief Verify that OutboundBroadcastPipeline::service_outbound_queue and MeshRelayRouter::relay_wire_frame do not defer a saturated peer into ReliableRelayTracker when the sequence has already been marked dropped by that peer.
 */

TEST_F(ReliableRelayTrackerTest, SaturatedPeerPreChecksSkipDeferralWhenSequenceIsAlreadyDropped)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    PeerSessionStore &session_store = this->m_communication_manager->peer_session_manager().session_store();
    OutboundBroadcastPipeline &outbound_pipeline = this->m_communication_manager->outbound_pipeline();

    auto *saturated_handle = reinterpret_cast<struct lws *>(0x8401);
    auto saturated_session = std::make_unique<PeerSession>(saturated_handle, "192.168.1.220:8401", false, 16);
    saturated_session->set_handshake_completed(true);
    saturated_session->set_is_local_shared_memory(false);

    NodeIdentifier const remote_identifier = {0x84, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    saturated_session->set_remote_identifier(remote_identifier);

    // Fill the 16-slot transmission queue completely so pending_count() >= effective_maximum (16).
    for (uint64_t index = 1; index <= 16; ++index)
    {
        auto filler_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, index, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.filler", remote_identifier);
        ASSERT_TRUE(saturated_session->enqueue_chunk(filler_chunk, false, 0, std::chrono::steady_clock::now()));
    }

    NodeIdentifier const local_identifier = context.node_identifier_bytes();
    uint64_t const dropped_sequence_number = 777;
    saturated_session->record_dropped_sequence(local_identifier, dropped_sequence_number);
    ASSERT_TRUE(saturated_session->is_sequence_dropped(local_identifier, dropped_sequence_number));

    PeerSession *raw_session = session_store.insert(saturated_handle, std::move(saturated_session));
    ASSERT_NE(raw_session, nullptr);
    ASSERT_EQ(raw_session->pending_count(), 16u);

    auto dropped_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, dropped_sequence_number, 1, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.dropped", local_identifier);

    ASSERT_TRUE(outbound_pipeline.outbound_queue().push(dropped_chunk));
    outbound_pipeline.service_outbound_queue();

    // Even though pending_count() == effective_maximum, the sequence is dropped on raw_session, so it must not be deferred.
    EXPECT_EQ(outbound_pipeline.relay_router().pending_reliable_relays().size(), 0u);

    // Also verify MeshRelayRouter::relay_wire_frame saturation pre-check with a dropped sequence.
    NodeIdentifier const relay_origin = {0x94, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    uint64_t const dropped_relay_sequence = 778;
    raw_session->record_dropped_sequence(relay_origin, dropped_relay_sequence);
    ASSERT_TRUE(raw_session->is_sequence_dropped(relay_origin, dropped_relay_sequence));

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(relay_origin.data(), relay_origin.size());
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(dropped_relay_sequence);
    data_frame->set_chunk_index(1);
    data_frame->set_total_chunks(2);
    data_frame->set_payload("dropped_continuation");

    std::vector<uint8_t> const raw_wire_bytes = {0x04, 0x08, 0x01, 0x10, 0x02};
    MeshRelayDecision relay_decision;
    relay_decision.has_remote_peers = true;
    relay_decision.relay_subject = "topic.dropped_relay";
    relay_decision.remote_endpoint_targets.push_back(raw_session->endpoint_identifier());

    auto *ingress_handle = reinterpret_cast<struct lws *>(0x8402);
    EXPECT_TRUE(outbound_pipeline.relay_router().relay_wire_frame(ingress_handle, frame, *data_frame, raw_wire_bytes.data(), raw_wire_bytes.size(), 1, relay_decision));

    EXPECT_EQ(outbound_pipeline.relay_router().pending_reliable_relays().size(), 0u);
}

/**
 * @brief Verify that ReliableRelayTracker::add_relay strips nullptr and duplicate peer handles and ignores empty non-SHM relays.
 */
