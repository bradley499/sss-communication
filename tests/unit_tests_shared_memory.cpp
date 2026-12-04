#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace
{
    NodeIdentifier make_shm_peer_identifier(uint8_t const last_byte) noexcept
    {
        NodeIdentifier identifier{};
        identifier[0] = 0xAAU;
        identifier[15] = last_byte;
        return identifier;
    }
} // namespace

/**
 * @brief Verify SharedMemoryManager guards against empty IDs, undersized capacities, and alignment/size overflows.
 */
TEST(SharedMemorySuite, SharedMemoryManagerConstructionAndInputGuards)
{
    NodeIdentifier const empty_identifier{};
    SharedMemoryManager empty_manager(empty_identifier, (1024ULL * 1024ULL), 5000U);
    EXPECT_FALSE(empty_manager.is_valid());

    NodeIdentifier const local_identifier = make_shm_peer_identifier(0x01U);
    SharedMemoryManager undersized_manager(local_identifier, 8ULL, 5000U);
    EXPECT_FALSE(undersized_manager.is_valid());

    SharedMemoryManager valid_manager(local_identifier, (64ULL * 1024ULL), 5000U);
    ASSERT_TRUE(valid_manager.is_valid());
    EXPECT_FALSE(valid_manager.shared_memory_name().empty());

    std::vector<uint8_t> const small_payload(64U, 0x42U);
    std::chrono::steady_clock::time_point const now_time = std::chrono::steady_clock::now();

    // Writing a payload larger than segment capacity must fail cleanly.
    std::vector<NodeIdentifier> const targets = {make_shm_peer_identifier(0x02U)};
    EXPECT_FALSE(valid_manager.write_payload(local_identifier, 1ULL, small_payload.data(), (1024ULL * 1024ULL), targets, now_time).has_value());

    // Acquiring reference with empty source identifier or zero sequence must return nullptr.
    EXPECT_EQ(valid_manager.acquire_payload_reference(empty_identifier, 1ULL, 0ULL, 64ULL), nullptr);
    EXPECT_EQ(valid_manager.acquire_payload_reference(local_identifier, 0ULL, 0ULL, 64ULL), nullptr);

    // Zero-length payload write with valid target peer succeeds and supports lease tracking.
    std::optional<uint64_t> const zero_offset = valid_manager.write_payload(local_identifier, 2ULL, nullptr, 0ULL, targets, now_time);
    ASSERT_TRUE(zero_offset.has_value());
    EXPECT_TRUE(valid_manager.has_active_lease(local_identifier, 2ULL));
    valid_manager.acknowledge_payload(local_identifier, 2ULL, targets.front());
    EXPECT_FALSE(valid_manager.has_active_lease(local_identifier, 2ULL));
}

/**
 * @brief Verify SharedMemoryManager unaligned checksum read/write, rollback, and peer crash reclamation.
 */
TEST(SharedMemorySuite, SharedMemoryManagerPayloadRoundTripRollbackAndCrashReclamation)
{
    NodeIdentifier const local_identifier = make_shm_peer_identifier(0x11U);
    NodeIdentifier const peer_a = make_shm_peer_identifier(0x12U);
    NodeIdentifier const peer_b = make_shm_peer_identifier(0x13U);

    SharedMemoryManager writer_manager(local_identifier, (128ULL * 1024ULL), 5000U);
    ASSERT_TRUE(writer_manager.is_valid());

    // Unaligned byte size exercises unaligned trailing CRC32 / checksum handling.
    std::vector<uint8_t> payload(333U);
    for (std::size_t index = 0U; index < payload.size(); ++index)
        payload[index] = static_cast<uint8_t>((index * 7U) ^ 0x5CU);

    std::chrono::steady_clock::time_point const now_time = std::chrono::steady_clock::now();
    std::optional<uint64_t> const offset = writer_manager.write_payload(local_identifier, 100ULL, payload.data(), payload.size(), {peer_a, peer_b}, now_time);
    ASSERT_TRUE(offset.has_value());
    EXPECT_TRUE(writer_manager.has_active_lease(local_identifier, 100ULL));

    // Reader acquires zero-copy reference verified against block checksum.
    std::shared_ptr<uint8_t const[]> acquired = writer_manager.acquire_payload_reference(local_identifier, 100ULL, offset.value(), payload.size());
    ASSERT_NE(acquired, nullptr);
    EXPECT_EQ(std::memcmp(acquired.get(), payload.data(), payload.size()), 0);
    acquired.reset();

    // Multi-peer lease stays alive until both peers acknowledge or disconnect.
    writer_manager.acknowledge_payload(local_identifier, 100ULL, peer_a);
    EXPECT_TRUE(writer_manager.has_active_lease(local_identifier, 100ULL));
    writer_manager.release_peer_leases(peer_b);
    EXPECT_FALSE(writer_manager.has_active_lease(local_identifier, 100ULL));

    // Rollback invalidates block header magic and clears lease immediately.
    std::optional<uint64_t> const offset_two = writer_manager.write_payload(local_identifier, 101ULL, payload.data(), payload.size(), {peer_a}, now_time);
    ASSERT_TRUE(offset_two.has_value());
    writer_manager.rollback_payload(local_identifier, 101ULL);
    EXPECT_FALSE(writer_manager.has_active_lease(local_identifier, 101ULL));
    EXPECT_EQ(writer_manager.acquire_payload_reference(local_identifier, 101ULL, offset_two.value(), payload.size()), nullptr);
}

/**
 * @brief Verify SharedMemoryManager dynamic late peer lease addition, overlap checks, and expiration eviction.
 */
TEST(SharedMemorySuite, SharedMemoryManagerLeaseTrackingOverlapAndEviction)
{
    NodeIdentifier const origin = make_shm_peer_identifier(0x21U);
    NodeIdentifier const peer_a = make_shm_peer_identifier(0x22U);
    NodeIdentifier const peer_b = make_shm_peer_identifier(0x23U);

    SharedMemoryManager manager(1000U);
    std::chrono::steady_clock::time_point const base_time = std::chrono::steady_clock::now();

    EXPECT_TRUE(manager.is_range_free(0ULL, 512ULL));
    ASSERT_TRUE(manager.record_written_block(origin, 10ULL, 100ULL, 200ULL, {peer_a}, base_time));
    EXPECT_TRUE(manager.has_active_lease(origin, 10ULL));
    EXPECT_FALSE(manager.is_range_free(150ULL, 100ULL));
    EXPECT_TRUE(manager.is_range_free(350ULL, 100ULL));

    // Dynamic late peer addition extends lease to peer_b.
    EXPECT_TRUE(manager.add_peer_lease(origin, 10ULL, peer_b));
    manager.acknowledge_payload(origin, 10ULL, peer_a);
    EXPECT_TRUE(manager.has_active_lease(origin, 10ULL));

    // Advance past stale timeout and verify expired lease eviction releases remaining range.
    manager.evict_stale_leases((base_time + std::chrono::milliseconds(1500)));
    EXPECT_FALSE(manager.has_active_lease(origin, 10ULL));
    EXPECT_TRUE(manager.is_range_free(100ULL, 200ULL));

    // Orphan cleanup must execute noexcept without disrupting unrelated shared memory names.
    EXPECT_NO_THROW(SharedMemoryManager::cleanup_orphaned_segments());
}

/**
 * @brief Verify SharedMemorySignalChannel AF_UNIX notification, zero-alloc packet helper, and acknowledgment round-trip.
 */
TEST(SharedMemorySuite, SharedMemorySignalChannelZeroAllocNotificationAndAckRoundTrip)
{
    NodeIdentifier const boot_id = get_machine_boot_identifier();
    NodeIdentifier const node_a_id = make_shm_peer_identifier(0x31U);
    NodeIdentifier const node_b_id = make_shm_peer_identifier(0x32U);

    SharedMemorySignalChannel channel_a(node_a_id, boot_id);
    SharedMemorySignalChannel channel_b(node_b_id, boot_id);
    ASSERT_TRUE(channel_a.is_valid());
    ASSERT_TRUE(channel_b.is_valid());

    EXPECT_TRUE(channel_a.probe_peer_available(node_b_id));
    EXPECT_FALSE(channel_a.probe_peer_available(make_shm_peer_identifier(0xFFU)));

    std::string const long_subject((MAXIMUM_SUBJECT_LENGTH + 50U), 'z');
    SharedMemorySignalPacket const clamped_packet = SharedMemorySignalChannel::make_notification_packet(node_a_id, node_a_id, 77ULL, 512ULL, 128ULL, long_subject, ReliabilityMode::RELIABLE, 9999ULL);
    EXPECT_EQ(clamped_packet.subject_length, MAXIMUM_SUBJECT_LENGTH);
    ASSERT_EQ(channel_a.send_packet(node_b_id, clamped_packet), SharedMemorySignalSendResult::SENT);

    std::vector<SharedMemoryNotification> received_notifications;
    std::vector<SharedMemoryAcknowledgment> received_acknowledgments;
    std::size_t const drained_count = channel_b.drain_incoming(
        [&received_notifications](SharedMemoryNotification const &notification)
        {
            received_notifications.push_back(notification);
        },
        [&received_acknowledgments](SharedMemoryAcknowledgment const &acknowledgment)
        {
            received_acknowledgments.push_back(acknowledgment);
        });
    EXPECT_EQ(drained_count, 1U);
    ASSERT_EQ(received_notifications.size(), 1U);
    EXPECT_EQ(received_notifications.front().sequence_number, 77ULL);
    EXPECT_EQ(received_notifications.front().subject.size(), MAXIMUM_SUBJECT_LENGTH);

    // Empty-subject notification packets are dropped cleanly at IPC decode time.
    SharedMemorySignalPacket const empty_subject_packet = SharedMemorySignalChannel::make_notification_packet(node_a_id, node_a_id, 78ULL, 512ULL, 0ULL, "", ReliabilityMode::RELIABLE, 10000ULL);
    EXPECT_EQ(empty_subject_packet.subject_length, 0U);
    ASSERT_EQ(channel_a.send_packet(node_b_id, empty_subject_packet), SharedMemorySignalSendResult::SENT);
    EXPECT_EQ(channel_b.drain_incoming(
                  [&received_notifications](SharedMemoryNotification const &notification)
                  {
                      received_notifications.push_back(notification);
                  },
                  [&received_acknowledgments](SharedMemoryAcknowledgment const &acknowledgment)
                  {
                      received_acknowledgments.push_back(acknowledgment);
                  }),
              0U);
    EXPECT_EQ(received_notifications.size(), 1U);

    ASSERT_EQ(channel_b.send_acknowledgment(node_a_id, node_a_id, 77ULL), SharedMemorySignalSendResult::SENT);
    (void)channel_a.drain_incoming(
        [](SharedMemoryNotification const &)
        {
        },
        [&received_acknowledgments](SharedMemoryAcknowledgment const &acknowledgment)
        {
            received_acknowledgments.push_back(acknowledgment);
        });
    ASSERT_EQ(received_acknowledgments.size(), 1U);
    EXPECT_EQ(received_acknowledgments.front().sequence_number, 77ULL);
    EXPECT_EQ(received_acknowledgments.front().origin_identifier, node_a_id);
}
