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
TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerAddRelaySanitizesNullAndDuplicatePeersAndRejectsEmptyRelays)
{
    ReliableRelayTracker tracker;
    NodeIdentifier const source_identifier = {0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7A, 0x7B, 0x7C, 0x7D, 0x7E, 0x7F, 0x80};

    // Relay with only nullptr in pending_peers and needs_shared_memory_write == false must be ignored.
    MeshPendingReliableRelay empty_relay;
    empty_relay.source_identifier = source_identifier;
    empty_relay.sequence_number = 101;
    empty_relay.pending_peers = {nullptr, nullptr};
    empty_relay.needs_shared_memory_write = false;
    tracker.add_relay(std::move(empty_relay));
    EXPECT_EQ(tracker.relay_count(), 0u);

    // Relay with duplicate valid peers and nullptr must deduplicate and strip nullptr.
    auto *valid_peer = reinterpret_cast<struct lws *>(0x8420);
    MeshPendingReliableRelay valid_relay;
    valid_relay.source_identifier = source_identifier;
    valid_relay.sequence_number = 102;
    valid_relay.pending_peers = {nullptr, valid_peer, valid_peer, nullptr};
    valid_relay.needs_shared_memory_write = false;
    tracker.add_relay(std::move(valid_relay));

    ASSERT_EQ(tracker.relay_count(), 1u);
    ASSERT_EQ(tracker.pending_relays().front().pending_peers.size(), 1u);
    EXPECT_EQ(tracker.pending_relays().front().pending_peers.front(), valid_peer);
}

/**
 * @file unit_tests_forensic_pass_85.cpp
 * @brief Unit tests for forensic pass 85 ReliableRelayTracker::add_relay sequence merging, MeshSharedMemoryRelayHandler handshake completion checks, and MeshDeferredRelayQueue deferred payload storage reclamation.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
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
 * @brief Test fixture for forensic pass 85 remediations.
 */
class ForensicPass85Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass85_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27325\n";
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
 * @brief Verify that ReliableRelayTracker::add_relay merges duplicate (source_identifier, sequence_number) entries and preserves prune_dropped_sequence_peer invariant.
 */

TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerAddRelayMergesMatchingSequenceEntries)
{
    ReliableRelayTracker tracker;
    NodeIdentifier const source_identifier = {0x85, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};

    auto *peer_alpha = reinterpret_cast<struct lws *>(0x8501);
    auto *peer_beta = reinterpret_cast<struct lws *>(0x8502);
    auto *source_stream = reinterpret_cast<struct lws *>(0x8503);

    MeshPendingReliableRelay first_relay;
    first_relay.source_identifier = source_identifier;
    first_relay.sequence_number = 9001;
    first_relay.pending_peers = {peer_alpha};
    tracker.add_relay(std::move(first_relay));
    ASSERT_EQ(tracker.relay_count(), 1u);

    auto chunk_descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 9001, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.merged", source_identifier);

    MeshPendingReliableRelay second_relay;
    second_relay.source_websocket_instance = source_stream;
    second_relay.source_identifier = source_identifier;
    second_relay.sequence_number = 9001;
    second_relay.subject = "topic.merged";
    second_relay.origin_timestamp_milliseconds = 123456;
    second_relay.chunk_descriptors = {chunk_descriptor};
    second_relay.pending_peers = {peer_beta};
    tracker.add_relay(std::move(second_relay));

    // Must merge into the single existing entry instead of creating a duplicate entry.
    ASSERT_EQ(tracker.relay_count(), 1u);
    auto const &merged_entry = tracker.pending_relays().front();
    EXPECT_EQ(merged_entry.source_websocket_instance, source_stream);
    EXPECT_EQ(merged_entry.subject, "topic.merged");
    EXPECT_EQ(merged_entry.origin_timestamp_milliseconds, 123456);
    ASSERT_EQ(merged_entry.chunk_descriptors.size(), 1u);
    ASSERT_EQ(merged_entry.pending_peers.size(), 2u);

    // Pruning peer_beta must find it in the single merged entry.
    tracker.prune_dropped_sequence_peer(source_identifier, 9001, peer_beta);
    ASSERT_EQ(tracker.pending_relays().front().pending_peers.size(), 1u);
    EXPECT_EQ(tracker.pending_relays().front().pending_peers.front(), peer_alpha);
}

/**
 * @file unit_tests_forensic_pass_86.cpp
 * @brief Unit tests for forensic pass 86 ReliableRelayTracker chunk ordering and deduplication, MeshDeferredRelayQueue missing-chunk filtering and unexecutable shared memory write clearing, and CommunicationManager poll pass flow-control relaxation.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/mesh_deferred_relay_queue.hpp"
#include "messaging/mesh_relay_router.hpp"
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
 * @brief Test fixture for forensic pass 86 remediations.
 */
class ForensicPass86Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass86_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27326\n";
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
 * @brief Verify that ReliableRelayTracker maintains chunk descriptors in ascending chunk_index order and MeshDeferredRelayQueue::drain skips chunks already queued in a peer session.
 */

TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerOrdersChunksAndDrainSkipsAlreadyQueuedChunks)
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
        [](uint64_t, uint64_t, std::size_t, std::string const &, int64_t, NodeIdentifier const &) -> std::shared_ptr<MessageDescriptor>
        {
            return nullptr;
        });

    NodeIdentifier const source_identifier = {0x86, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};

    auto *peer_alpha = reinterpret_cast<struct lws *>(0x8601);
    auto *peer_beta = reinterpret_cast<struct lws *>(0x8602);

    auto chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 8600, 0, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "topic.ordered", source_identifier);

    auto chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, 8600, 1, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "", source_identifier);

    // Record chunk 1 first, then chunk 0 out of order.
    relay_tracker.record_or_update_pending_chunk(chunk_one, peer_alpha, std::chrono::steady_clock::now());
    relay_tracker.record_or_update_pending_chunk(chunk_zero, peer_beta, std::chrono::steady_clock::now());

    ASSERT_EQ(relay_tracker.relay_count(), 1u);
    auto const &tracked_relay = relay_tracker.pending_relays().front();
    ASSERT_EQ(tracked_relay.chunk_descriptors.size(), 2u);
    EXPECT_EQ(tracked_relay.chunk_descriptors[0]->chunk_index(), 0u);
    EXPECT_EQ(tracked_relay.chunk_descriptors[1]->chunk_index(), 1u);
    EXPECT_EQ(tracked_relay.subject, "topic.ordered");

    // Suppose peer_alpha already has chunk_zero queued before saturating on chunk_one,
    // and now has 15 frames queued (1 slot remaining out of 16).
    auto session_alpha = std::make_unique<PeerSession>(peer_alpha, "127.0.0.1:8601", false, 16);
    session_alpha->set_handshake_completed(true);
    ASSERT_TRUE(session_alpha->enqueue_chunk(chunk_zero, false, 0, std::chrono::steady_clock::now()));
    for (uint64_t filler_sequence = 1; filler_sequence <= 14; ++filler_sequence)
    {
        auto filler_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 63, filler_sequence, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "topic.filler", source_identifier);
        ASSERT_TRUE(session_alpha->enqueue_chunk(filler_chunk, false, 0, std::chrono::steady_clock::now()));
    }
    ASSERT_EQ(session_alpha->pending_count(), 15u);
    PeerSession *raw_alpha = session_store.insert(peer_alpha, std::move(session_alpha));
    ASSERT_NE(raw_alpha, nullptr);

    // Drain should recognize that peer_alpha already contains chunk_zero and only needs chunk_one (1 slot),
    // enqueuing chunk_one without duplicating chunk_zero.
    deferred_queue.drain();

    EXPECT_EQ(raw_alpha->pending_count(), 16u);
    EXPECT_EQ(relay_tracker.relay_count(), 0u);
}

/**
 * @brief Verify that ReliableRelayTracker::add_relay sanitizes and deduplicates deferred_shared_memory_target_peers on both new and merged entries.
 */

TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerSanitizesAndMergesDeferredSharedMemoryTargetPeers)
{
    ReliableRelayTracker tracker;
    NodeIdentifier const source_identifier = {0x88, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F};
    NodeIdentifier const peer_alpha = {0x88, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F};
    NodeIdentifier const peer_beta = {0x88, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F};
    NodeIdentifier const empty_identifier{};

    MeshPendingReliableRelay first_relay;
    first_relay.source_identifier = source_identifier;
    first_relay.sequence_number = 8820;
    first_relay.needs_shared_memory_write = true;
    first_relay.deferred_shared_memory_target_peers = {empty_identifier, peer_alpha, peer_alpha};
    tracker.add_relay(std::move(first_relay));

    ASSERT_EQ(tracker.relay_count(), 1u);
    EXPECT_TRUE(tracker.pending_relays().front().needs_shared_memory_write);
    ASSERT_EQ(tracker.pending_relays().front().deferred_shared_memory_target_peers.size(), 1u);
    EXPECT_EQ(tracker.pending_relays().front().deferred_shared_memory_target_peers[0], peer_alpha);

    MeshPendingReliableRelay second_relay;
    second_relay.source_identifier = source_identifier;
    second_relay.sequence_number = 8820;
    second_relay.subject = "topic.merged_shm";
    second_relay.needs_shared_memory_write = true;
    second_relay.deferred_shared_memory_target_peers = {peer_alpha, peer_beta, empty_identifier};
    tracker.add_relay(std::move(second_relay));

    ASSERT_EQ(tracker.relay_count(), 1u);
    auto const &merged_relay = tracker.pending_relays().front();
    EXPECT_EQ(merged_relay.subject, "topic.merged_shm");
    ASSERT_EQ(merged_relay.deferred_shared_memory_target_peers.size(), 2u);
    EXPECT_EQ(merged_relay.deferred_shared_memory_target_peers[0], peer_alpha);
    EXPECT_EQ(merged_relay.deferred_shared_memory_target_peers[1], peer_beta);

    // A relay whose deferred_shared_memory_target_peers are all empty and has no pending_peers or source handle must be rejected.
    MeshPendingReliableRelay invalid_shm_relay;
    invalid_shm_relay.source_identifier = source_identifier;
    invalid_shm_relay.sequence_number = 8821;
    invalid_shm_relay.needs_shared_memory_write = true;
    invalid_shm_relay.deferred_shared_memory_target_peers = {empty_identifier};
    tracker.add_relay(std::move(invalid_shm_relay));
    EXPECT_EQ(tracker.relay_count(), 1u);
}

/**
 * @file unit_tests_forensic_pass_92.cpp
 * @brief Unit tests for forensic pass 92 MeshRelayRouter child stream and source identifier split-horizon filtering, CommunicationManager process iteration timeout clamping, and MeshSessionManager loopback endpoint matching.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "transport/peer_session.hpp"
#include "unit_test_fixture.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 92 remediations.
 */
class ForensicPass92Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass92_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27332\n";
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
 * @brief Verify that MeshRelayRouter::relay_wire_frame enforces split-horizon against both child stream handles and the origin source_identifier.
 */

TEST_F(ReliableRelayTrackerTest, MeshRelayRouterEnforcesSplitHorizonOnChildStreamAndSourceIdentifier)
{
    auto *parent_session_handle = reinterpret_cast<struct lws *>(0x9201);
    auto *child_stream_handle = reinterpret_cast<struct lws *>(0x9202);
    auto *origin_peer_handle = reinterpret_cast<struct lws *>(0x9203);

    NodeIdentifier const ingress_identifier = {0x92, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    NodeIdentifier const origin_identifier = {0x92, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};

    PeerSession *ingress_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, parent_session_handle, "192.168.10.92:27332", false);
    ASSERT_NE(ingress_session, nullptr);
    ingress_session->set_remote_identifier(ingress_identifier);
    ingress_session->attach_active_stream(child_stream_handle, 9200, origin_identifier);

    PeerSession *origin_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, origin_peer_handle, "192.168.10.93:27332", false);
    ASSERT_NE(origin_session, nullptr);
    origin_session->set_remote_identifier(origin_identifier);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(9200);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("topic.split_horizon");
    data_frame->set_payload("payload");
    data_frame->set_timestamp_milliseconds(1000);

    std::size_t const frame_size = frame.ByteSizeLong();
    std::size_t const varint_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_size));
    std::vector<uint8_t> wire_bytes((varint_size + frame_size), 0);
    variable_length_integer_codec::encode_uint32(wire_bytes.data(), static_cast<uint32_t>(frame_size));
    frame.SerializeToArray((wire_bytes.data() + varint_size), static_cast<int>(frame_size));

    // Construct a synthetic MeshRelayDecision that includes both ingress_session and origin_session endpoints,
    // and pass child_stream_handle as ingress_websocket_instance.
    MeshRelayDecision decision;
    decision.has_remote_peers = true;
    decision.relay_subject = "topic.split_horizon";
    decision.remote_endpoint_targets = {ingress_session->endpoint_identifier(), origin_session->endpoint_identifier()};

    EXPECT_TRUE(this->m_communication_manager->outbound_pipeline().relay_router().relay_wire_frame(child_stream_handle, frame, *data_frame, wire_bytes.data(), wire_bytes.size(), varint_size, decision));

    // Neither the parent session of child_stream_handle nor the origin node session may receive the echoed frame!
    EXPECT_EQ(ingress_session->pending_count(), 0u);
    EXPECT_EQ(origin_session->pending_count(), 0u);
}

/**
 * @brief Verify that ReliableRelayTracker preserves deferred_acknowledgment_peer when the last pending downstream peer disconnects via on_connection_destroyed so MeshDeferredRelayQueue::drain sends the deferred acknowledgment, and that process_deferred_shared_memory_relay filters out shared memory targets that dropped the sequence or disallowed the subject.
 */

TEST_F(ReliableRelayTrackerTest, ReliableRelayTrackerPreservesDeferredAcknowledgmentOnPurgeAndFiltersDeferredSharedMemoryTargets)
{
    auto *upstream_handle = reinterpret_cast<struct lws *>(0x9601);
    PeerSession *upstream_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, upstream_handle, "127.0.0.1:27395", false);
    ASSERT_NE(upstream_session, nullptr);
    NodeIdentifier const upstream_identifier = {0x96, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    upstream_session->set_remote_identifier(upstream_identifier);
    upstream_session->set_is_local_shared_memory(true);

    auto *downstream_handle = reinterpret_cast<struct lws *>(0x9602);
    PeerSession *downstream_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, downstream_handle, "192.168.60.10:27396", false);
    ASSERT_NE(downstream_session, nullptr);
    NodeIdentifier const downstream_identifier = {0x96, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    downstream_session->set_remote_identifier(downstream_identifier);

    auto *local_shm_handle = reinterpret_cast<struct lws *>(0x9603);
    PeerSession *local_shm_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, local_shm_handle, "127.0.0.1:27397", false);
    ASSERT_NE(local_shm_session, nullptr);
    NodeIdentifier const local_shm_identifier = {0x96, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F};
    local_shm_session->set_remote_identifier(local_shm_identifier);
    local_shm_session->set_is_local_shared_memory(true);

    // Mark sequence 9600 as dropped on local_shm_session so process_deferred_shared_memory_relay filters it out.
    local_shm_session->record_dropped_sequence(upstream_identifier, 9600);

    MeshPendingReliableRelay pending_relay;
    pending_relay.source_websocket_instance = upstream_handle;
    pending_relay.source_identifier = upstream_identifier;
    pending_relay.sequence_number = 9600;
    pending_relay.subject = "shm.deferred.ack";
    pending_relay.deferred_acknowledgment_peer = upstream_handle;
    pending_relay.needs_shared_memory_write = true;
    pending_relay.deferred_shared_memory_target_peers = {local_shm_identifier};
    pending_relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(std::vector<uint8_t>{0xAA, 0xBB});
    pending_relay.pending_peers.push_back(downstream_handle);
    pending_relay.creation_time = this->m_communication_manager->now();

    this->m_communication_manager->outbound_pipeline().relay_router().relay_tracker().add_relay(std::move(pending_relay));
    EXPECT_EQ(this->m_communication_manager->outbound_pipeline().relay_router().relay_tracker().relay_count(), 1u);

    while (upstream_session->pop_next_chunk() != nullptr)
    {
    }

    // Now disconnect downstream_handle (calling purge_peer_references and drain_pending_reliable_relays).
    // Because local_shm_session also dropped sequence 9600, process_deferred_shared_memory_relay filters out
    // local_shm_identifier without leaking a shared memory lease, and drain() sends the deferred acknowledgment to upstream_session!
    this->m_communication_manager->handle_destroy(downstream_handle);

    EXPECT_EQ(this->m_communication_manager->outbound_pipeline().relay_router().relay_tracker().relay_count(), 0u);
    SharedMemoryManager *shared_memory = this->m_communication_manager->transport_context().shared_memory_manager();
    ASSERT_NE(shared_memory, nullptr);
    EXPECT_FALSE(shared_memory->has_active_lease(upstream_identifier, 9600));
    EXPECT_EQ(upstream_session->pending_count(), 1u);
}
