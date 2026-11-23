#include <gtest/gtest.h>

#include "memory/shared_memory_lease_tracker.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test suite validating the SharedMemoryLeaseTracker component.
 */
class SharedMemoryLeaseTrackerSuite : public ::testing::Test
{
protected:
    NodeIdentifier m_source_node = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    NodeIdentifier m_peer_alpha = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20};
    NodeIdentifier m_peer_beta = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};
};

/**
 * @brief Verify construction defaults and timeout configuration.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, ConstructionAndTimeoutConfiguration)
{
    SharedMemoryLeaseTracker default_tracker;
    EXPECT_EQ(default_tracker.stale_lease_timeout(), 5000u);

    SharedMemoryLeaseTracker custom_tracker(3000);
    EXPECT_EQ(custom_tracker.stale_lease_timeout(), 3000u);
}

/**
 * @brief Verify recording written blocks and querying active lease status.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, RecordBlockAndQueryActiveLease)
{
    SharedMemoryLeaseTracker lease_tracker;
    auto const current_time = std::chrono::steady_clock::now();

    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 100));

    std::vector<NodeIdentifier> target_peers = {this->m_peer_alpha, this->m_peer_beta};
    bool const recorded = lease_tracker.record_written_block(this->m_source_node, 100, 1024, 4096, target_peers, current_time);

    EXPECT_TRUE(recorded);
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 100));
    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 101));
    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_peer_alpha, 100));
}

/**
 * @brief Verify multi-peer acknowledgment progression and complete clearance.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, MultiPeerAcknowledgmentCycle)
{
    SharedMemoryLeaseTracker lease_tracker;
    auto const current_time = std::chrono::steady_clock::now();

    std::vector<NodeIdentifier> target_peers = {this->m_peer_alpha, this->m_peer_beta};
    lease_tracker.record_written_block(this->m_source_node, 200, 2048, 1024, target_peers, current_time);

    // Alpha acknowledges; beta is still pending
    lease_tracker.acknowledge_payload(this->m_source_node, 200, this->m_peer_alpha);
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 200));

    // Acknowledging from non-pending peer is safe no-op
    NodeIdentifier const rogue_peer = {0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99};
    lease_tracker.acknowledge_payload(this->m_source_node, 200, rogue_peer);
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 200));

    // Beta acknowledges; all peers done, lease is removed
    lease_tracker.acknowledge_payload(this->m_source_node, 200, this->m_peer_beta);
    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 200));
}

/**
 * @brief Verify dynamically adding a peer to an active lease.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, AddPeerToActiveLease)
{
    SharedMemoryLeaseTracker lease_tracker;
    auto const current_time = std::chrono::steady_clock::now();

    // Cannot add peer to non-existent lease
    EXPECT_FALSE(lease_tracker.add_peer_lease(this->m_source_node, 300, this->m_peer_alpha));

    std::vector<NodeIdentifier> initial_peers = {this->m_peer_alpha};
    lease_tracker.record_written_block(this->m_source_node, 300, 0, 512, initial_peers, current_time);

    EXPECT_TRUE(lease_tracker.add_peer_lease(this->m_source_node, 300, this->m_peer_beta));

    // Adding same peer again returns true without duplicating
    EXPECT_TRUE(lease_tracker.add_peer_lease(this->m_source_node, 300, this->m_peer_beta));

    // Alpha acknowledges; beta is still required
    lease_tracker.acknowledge_payload(this->m_source_node, 300, this->m_peer_alpha);
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 300));

    lease_tracker.acknowledge_payload(this->m_source_node, 300, this->m_peer_beta);
    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 300));
}

/**
 * @brief Verify releasing peer leases on peer disconnection.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, ReleasePeerLeasesOnDisconnect)
{
    SharedMemoryLeaseTracker lease_tracker;
    auto const current_time = std::chrono::steady_clock::now();

    std::vector<NodeIdentifier> only_alpha = {this->m_peer_alpha};
    lease_tracker.record_written_block(this->m_source_node, 401, 0, 512, only_alpha, current_time);

    std::vector<NodeIdentifier> alpha_and_beta = {this->m_peer_alpha, this->m_peer_beta};
    lease_tracker.record_written_block(this->m_source_node, 402, 512, 512, alpha_and_beta, current_time);

    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 401));
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 402));

    // Alpha disconnects; lease 401 has no peers left, lease 402 still has beta
    lease_tracker.release_peer_leases(this->m_peer_alpha);

    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 401));
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 402));

    lease_tracker.release_peer_leases(this->m_peer_beta);
    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 402));
}

/**
 * @brief Verify byte range overlap detection for ring buffer allocation safety.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, IsRangeFreeOverlapDetection)
{
    SharedMemoryLeaseTracker lease_tracker;
    auto const current_time = std::chrono::steady_clock::now();

    // Initially all ranges are free
    EXPECT_TRUE(lease_tracker.is_range_free(0, 1000));
    EXPECT_TRUE(lease_tracker.is_range_free(1000, 2000));

    // Record lease occupying [1000, 2000) (offset 1000, size 1000)
    std::vector<NodeIdentifier> peers = {this->m_peer_alpha};
    lease_tracker.record_written_block(this->m_source_node, 500, 1000, 1000, peers, current_time);

    // Range strictly before: [0, 999) -> free
    EXPECT_TRUE(lease_tracker.is_range_free(0, 999));

    // Range strictly after: [2000, 3000) -> free
    EXPECT_TRUE(lease_tracker.is_range_free(2000, 1000));

    // Range overlapping beginning: [500, 1200) -> not free
    EXPECT_FALSE(lease_tracker.is_range_free(500, 700));

    // Range overlapping end: [1800, 2500) -> not free
    EXPECT_FALSE(lease_tracker.is_range_free(1800, 700));

    // Range entirely inside: [1200, 1500) -> not free
    EXPECT_FALSE(lease_tracker.is_range_free(1200, 300));

    // Range entirely engulfing lease: [500, 2500) -> not free
    EXPECT_FALSE(lease_tracker.is_range_free(500, 2000));
}

/**
 * @brief Verify expiration of stale leases based on monotonic timeout.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, EvictExpiredAndStaleLeases)
{
    SharedMemoryLeaseTracker lease_tracker(100);
    auto const start_time = std::chrono::steady_clock::now();

    std::vector<NodeIdentifier> peers = {this->m_peer_alpha};
    lease_tracker.record_written_block(this->m_source_node, 601, 0, 512, peers, start_time);

    auto const later_time = (start_time + std::chrono::milliseconds(50));
    lease_tracker.record_written_block(this->m_source_node, 602, 512, 512, peers, later_time);

    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 601));
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 602));

    // Evaluate at start_time + 120ms: lease 601 is stale (120ms > 100ms), 602 is fresh (70ms < 100ms)
    auto const evaluation_time = (start_time + std::chrono::milliseconds(120));
    lease_tracker.evict_stale_leases(evaluation_time);

    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 601));
    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 602));

    // Evaluate with explicit maximum lease duration of 50ms at later_time + 60ms
    lease_tracker.evict_expired_leases((later_time + std::chrono::milliseconds(60)), std::chrono::milliseconds(50));
    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 602));
}

/**
 * @brief Verify rollback of last written block invalidates header and adjusts write offset.
 */
TEST_F(SharedMemoryLeaseTrackerSuite, RollbackLastWrittenPayload)
{
    SharedMemoryLeaseTracker lease_tracker;
    auto const current_time = std::chrono::steady_clock::now();

    std::vector<uint8_t> buffer_memory(65536, 0xaa);
    uint64_t current_write_offset = (1024 + 2048);

    std::vector<NodeIdentifier> peers = {this->m_peer_alpha};
    lease_tracker.record_written_block(this->m_source_node, 700, 1024, 2048, peers, current_time);

    EXPECT_TRUE(lease_tracker.has_active_lease(this->m_source_node, 700));

    lease_tracker.rollback_payload(this->m_source_node, 700, buffer_memory.data(), buffer_memory.size(), current_write_offset);

    EXPECT_FALSE(lease_tracker.has_active_lease(this->m_source_node, 700));
    EXPECT_EQ(current_write_offset, 1024u);

    // Rollback non-matching sequence does not alter offset
    lease_tracker.rollback_payload(this->m_source_node, 999, buffer_memory.data(), buffer_memory.size(), current_write_offset);
    EXPECT_EQ(current_write_offset, 1024u);
}
