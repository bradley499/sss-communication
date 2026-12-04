#include "unit_test_fixture.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace
{
    /**
     * @brief Recording PeerSequenceDropObserver used to test PeerSession drop notifications.
     */
    class RecordingDropObserver final : public PeerSequenceDropObserver
    {
    public:
        std::size_t drop_count{0U};
        core::TransportHandle last_session_handle{core::TransportHandle::INVALID};
        NodeIdentifier last_source_identifier{};
        uint64_t last_sequence_number{0ULL};

        void on_sequence_dropped(core::TransportHandle const session_handle, NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept override
        {
            ++this->drop_count;
            this->last_session_handle = session_handle;
            this->last_source_identifier = source_identifier;
            this->last_sequence_number = sequence_number;
        }
    };

    NodeIdentifier make_peer_identifier(uint8_t const last_byte) noexcept
    {
        NodeIdentifier identifier{};
        identifier[15] = last_byte;
        return identifier;
    }
} // namespace

/**
 * @brief Verify PeerSession FIFO ordering, sequence-specific peek/pop, and atomic multi-chunk saturation prevention.
 */
TEST(PeerSessionAndTableSuite, PeerSessionQueueOrderingAndAtomicSequenceEnqueue)
{
    RecordingDropObserver drop_observer;
    core::TransportHandle const handle = core::make_transport_handle(0x1010ULL);
    PeerSession session(handle, "127.0.0.1:4101", false, 3U, PeerLimit{}, 2U, nullptr, nullptr, &drop_observer);

    NodeIdentifier const origin = make_peer_identifier(0x21U);
    std::chrono::steady_clock::time_point const base_time = std::chrono::steady_clock::now();

    std::shared_ptr<MessageDescriptor> chunk_a0 = make_test_descriptor(32U, 1U, 31U, 10ULL, 0U, 2U, ReliabilityMode::RELIABLE, base_time, false, "test/a", origin);
    std::shared_ptr<MessageDescriptor> chunk_a1 = make_test_descriptor(32U, 1U, 31U, 10ULL, 1U, 2U, ReliabilityMode::RELIABLE, base_time, true, "", origin);
    std::shared_ptr<MessageDescriptor> chunk_b0 = make_test_descriptor(32U, 1U, 31U, 20ULL, 0U, 2U, ReliabilityMode::RELIABLE, base_time, false, "test/b", origin);
    std::shared_ptr<MessageDescriptor> chunk_b1 = make_test_descriptor(32U, 1U, 31U, 20ULL, 1U, 2U, ReliabilityMode::RELIABLE, base_time, true, "", origin);

    ASSERT_TRUE(session.enqueue_sequence_atomic({chunk_a0, chunk_a1}, false, 100U, base_time));
    EXPECT_EQ(session.pending_count(), 2U);
    EXPECT_TRUE(session.contains_chunk(chunk_a0));

    // Only 1 slot remains; atomic enqueue of a 2-chunk sequence must reject completely without orphans.
    EXPECT_FALSE(session.enqueue_sequence_atomic({chunk_b0, chunk_b1}, false, 100U, base_time));
    EXPECT_EQ(session.pending_count(), 2U);
    EXPECT_TRUE(session.is_sequence_dropped(origin, 20ULL));
    EXPECT_EQ(drop_observer.drop_count, 1U);
    EXPECT_EQ(drop_observer.last_session_handle, handle);
    EXPECT_EQ(drop_observer.last_sequence_number, 20ULL);

    EXPECT_EQ(session.peek_chunk_for_sequence(10ULL, origin), chunk_a0);
    EXPECT_EQ(session.pop_chunk_for_sequence(10ULL, origin), chunk_a0);
    EXPECT_EQ(session.pop_next_chunk(), chunk_a1);
    EXPECT_TRUE(session.empty());
    EXPECT_EQ(session.pop_chunk_for_sequence(0ULL, origin), nullptr);
}

/**
 * @brief Verify PeerSession stagnant unreliable eviction deduplicates drop notifications and updates cursors.
 */
TEST(PeerSessionAndTableSuite, PeerSessionStagnantUnreliableEvictionAndDroppedHistoryCap)
{
    RecordingDropObserver drop_observer;
    core::TransportHandle const handle = core::make_transport_handle(0x1020ULL);
    PeerSession session(handle, "127.0.0.1:4102", false, 4U, PeerLimit{}, 1U, nullptr, nullptr, &drop_observer);

    NodeIdentifier const origin_a = make_peer_identifier(0x31U);
    NodeIdentifier const origin_b = make_peer_identifier(0x32U);
    std::chrono::steady_clock::time_point const start_time = std::chrono::steady_clock::now();

    std::shared_ptr<MessageDescriptor> u0 = make_test_descriptor(20U, 1U, 19U, 55ULL, 0U, 2U, ReliabilityMode::UNRELIABLE, start_time, false, "u/a", origin_a);
    std::shared_ptr<MessageDescriptor> u1 = make_test_descriptor(20U, 1U, 19U, 55ULL, 1U, 2U, ReliabilityMode::UNRELIABLE, start_time, true, "", origin_a);
    ASSERT_TRUE(session.enqueue_chunk(u0, false, 100U, start_time));
    ASSERT_TRUE(session.enqueue_chunk(u1, false, 100U, start_time));

    session.bind_active_chunk(u0.get());
    session.advance_active_chunk_bytes_sent(5U);
    EXPECT_EQ(session.active_chunk_bytes_sent(), 5U);

    // Advance past stagnation timeout and evict all chunks of sequence 55 cleanly.
    std::chrono::steady_clock::time_point const stale_time = (start_time + std::chrono::milliseconds(150));
    session.evict_stagnant_unreliable_chunks(100U, stale_time);
    EXPECT_TRUE(session.empty());
    EXPECT_EQ(session.active_chunk_bytes_sent(), 0U);
    EXPECT_EQ(drop_observer.drop_count, 1U);
    EXPECT_TRUE(session.is_sequence_dropped(origin_a, 55ULL));
    EXPECT_FALSE(session.is_sequence_dropped(origin_b, 55ULL));

    // Sequence zero must never be recorded as dropped.
    session.record_dropped_sequence(origin_a, 0ULL);
    EXPECT_FALSE(session.is_sequence_dropped(origin_a, 0ULL));

    // History evicts oldest entry FIFO once beyond DEFAULT_DROPPED_SEQUENCE_HISTORY_LIMIT.
    for (uint64_t sequence = 100ULL; sequence < (100ULL + PeerSession::DEFAULT_DROPPED_SEQUENCE_HISTORY_LIMIT + 5ULL); ++sequence)
        session.record_dropped_sequence(origin_b, sequence);
    EXPECT_FALSE(session.is_sequence_dropped(origin_b, 100ULL));
    EXPECT_TRUE(session.is_sequence_dropped(origin_b, (100ULL + PeerSession::DEFAULT_DROPPED_SEQUENCE_HISTORY_LIMIT + 4ULL)));
}

/**
 * @brief Verify unified StreamWriteCursor across control channel and persistent multi-lane streams.
 */
TEST(PeerSessionAndTableSuite, PeerSessionUnifiedStreamWriteCursorAndMultiLaneRouting)
{
    core::TransportHandle const session_handle = core::make_transport_handle(0x1030ULL);
    core::TransportHandle const lane_zero_stream = core::make_transport_handle(0x1031ULL);
    core::TransportHandle const lane_one_stream = core::make_transport_handle(0x1032ULL);

    PeerSession session(session_handle, "127.0.0.1:4103", true, 32U, PeerLimit{}, 2U);
    EXPECT_EQ(session.reliable_stream_pool_size(), 2U);

    NodeIdentifier const origin = make_peer_identifier(0x41U);
    std::chrono::steady_clock::time_point const now_time = std::chrono::steady_clock::now();
    std::shared_ptr<MessageDescriptor> chunk0 = make_test_descriptor(100U, 1U, 99U, 77ULL, 0U, 2U, ReliabilityMode::RELIABLE, now_time, false, "lane/test", origin);
    std::shared_ptr<MessageDescriptor> chunk1 = make_test_descriptor(100U, 1U, 99U, 77ULL, 1U, 2U, ReliabilityMode::RELIABLE, now_time, true, "", origin);

    session.attach_lane_stream(0U, lane_zero_stream);
    session.attach_lane_stream(1U, lane_one_stream);
    session.bind_lane_sequence(0U, 77ULL, origin);
    session.bind_active_chunk(chunk0.get(), 0U);
    session.advance_active_chunk_bytes_sent(40U, 0U);
    EXPECT_EQ(session.active_chunk_bytes_sent(0U), 40U);

    // Continuation chunk maps deterministically back to the bound active lane.
    EXPECT_EQ(session.resolve_lane_index(*chunk1), 0U);
    EXPECT_TRUE(session.owns_stream(lane_zero_stream));
    EXPECT_EQ(session.find_lane_index_by_stream(lane_one_stream), 1U);

    // Releasing lane sequence preserves underlying open stream handle.
    session.release_lane_sequence(0U);
    EXPECT_EQ(session.reliable_stream_lane(0U).stream_handle, lane_zero_stream);
    EXPECT_EQ(session.active_chunk_bytes_sent(0U), 0U);

    // Nullifying one failing lane isolates sibling lane and purges aborted sequence chunks.
    session.bind_lane_sequence(0U, 88ULL, origin);
    ASSERT_TRUE(session.enqueue_chunk(chunk0, false, 0U, now_time));
    ASSERT_TRUE(session.enqueue_chunk(make_test_descriptor(50U, 1U, 49U, 88ULL, 0U, 1U, ReliabilityMode::RELIABLE, now_time, true, "lane/eighty_eight", origin), false, 0U, now_time));

    session.nullify_stream_references(lane_zero_stream);
    EXPECT_FALSE(session.owns_stream(lane_zero_stream));
    EXPECT_TRUE(session.owns_stream(lane_one_stream));
    EXPECT_TRUE(session.is_sequence_dropped(origin, 88ULL));
    EXPECT_EQ(session.pending_count(), 1U);
}

/**
 * @brief Verify lazy SharedMemorySignalPacket retry queue allocates on demand and drains sequentially.
 */
TEST(PeerSessionAndTableSuite, PeerSessionLazySharedMemoryRetryQueue)
{
    PeerSession session(core::make_transport_handle(0x1040ULL), "127.0.0.1:4104", false, 32U);
    EXPECT_FALSE(session.has_pending_shared_memory_signals());

    NodeIdentifier const origin = make_peer_identifier(0x51U);
    SharedMemorySignalPacket const first_packet = SharedMemorySignalChannel::make_notification_packet(test_node_identifier, origin, 1ULL, 0ULL, 128ULL, "shm/one", ReliabilityMode::RELIABLE, 1000ULL);
    SharedMemorySignalPacket const second_packet = SharedMemorySignalChannel::make_notification_packet(test_node_identifier, origin, 2ULL, 128ULL, 256ULL, "shm/two", ReliabilityMode::RELIABLE, 1001ULL);

    ASSERT_TRUE(session.enqueue_pending_shared_memory_signal(first_packet));
    ASSERT_TRUE(session.enqueue_pending_shared_memory_signal(second_packet));
    EXPECT_TRUE(session.has_pending_shared_memory_signals());

    std::size_t attempts = 0U;
    std::size_t const drained = session.drain_pending_shared_memory_signals(
        [&attempts](SharedMemorySignalPacket const &packet) noexcept -> SharedMemorySignalSendResult
        {
            ++attempts;
            if (packet.sequence_number == 1ULL)
                return SharedMemorySignalSendResult::SENT;
            return SharedMemorySignalSendResult::WOULD_BLOCK;
        });

    EXPECT_EQ(drained, 1U);
    EXPECT_EQ(attempts, 2U);
    EXPECT_TRUE(session.has_pending_shared_memory_signals());

    std::size_t const drained_rest = session.drain_pending_shared_memory_signals(
        [](SharedMemorySignalPacket const &) noexcept -> SharedMemorySignalSendResult
        {
            return SharedMemorySignalSendResult::SENT;
        });
    EXPECT_EQ(drained_rest, 1U);
    EXPECT_FALSE(session.has_pending_shared_memory_signals());
}

/**
 * @brief Verify PeerTable lookups, automatic atomic connected-peers tracking, replacements, and cooldowns.
 */
TEST(PeerSessionAndTableSuite, PeerTableLookupsAtomicCounterAndCooldowns)
{
    NetworkReactor reactor;
    PeerTable table(&reactor);
    EXPECT_TRUE(table.empty());
    EXPECT_EQ(table.connected_peers_count(), 0U);

    core::TransportHandle const handle_one = core::make_transport_handle(0x2001ULL);
    core::TransportHandle const handle_two = core::make_transport_handle(0x2002ULL);
    NodeIdentifier const peer_id_one = make_peer_identifier(0x61U);

    std::unique_ptr<PeerSession> first = std::make_unique<PeerSession>(handle_one, "127.0.0.1:4201", false, 16U);
    first->set_remote_identifier(peer_id_one);
    PeerSession *const first_raw = table.insert(handle_one, std::move(first));
    ASSERT_NE(first_raw, nullptr);
    EXPECT_EQ(table.connected_peers_count(), 0U);

    first_raw->set_handshake_completed(true);
    EXPECT_EQ(table.connected_peers_count(), 1U);
    EXPECT_EQ(table.find(handle_one), first_raw);
    EXPECT_EQ(table.find(first_raw->endpoint_identifier()), first_raw);
    EXPECT_EQ(table.find_by_address("127.0.0.1:4201"), first_raw);
    EXPECT_EQ(table.find_by_identifier(peer_id_one), first_raw);

    std::unique_ptr<PeerSession> second = std::make_unique<PeerSession>(handle_two, "127.0.0.1:4202", true, 16U);
    second->set_handshake_completed(true);
    PeerSession *const second_raw = table.insert(handle_two, std::move(second));
    ASSERT_NE(second_raw, nullptr);
    EXPECT_EQ(table.connected_peers_count(), 2U);

    // Replacing an existing handle decrements counter on old completed session cleanly.
    std::unique_ptr<PeerSession> replacement = std::make_unique<PeerSession>(handle_one, "127.0.0.1:4201", false, 16U);
    core::EndpointIdentifier const old_endpoint = first_raw->endpoint_identifier();
    PeerSession *const replacement_raw = table.insert(handle_one, std::move(replacement));
    ASSERT_NE(replacement_raw, nullptr);
    EXPECT_EQ(table.find(old_endpoint), nullptr);
    EXPECT_EQ(table.connected_peers_count(), 1U);

    // Null / invalid guards and cooldown tracking.
    EXPECT_EQ(table.insert(core::TransportHandle::INVALID, nullptr), nullptr);
    EXPECT_FALSE(table.erase(core::TransportHandle::INVALID));

    std::chrono::steady_clock::time_point const timestamp = std::chrono::steady_clock::now();
    table.record_reconnect_cooldown("127.0.0.1:4201", timestamp);
    EXPECT_TRUE(table.is_reconnect_cooldown_active("127.0.0.1:4201", (timestamp + std::chrono::milliseconds(500)), std::chrono::milliseconds(3000)));
    EXPECT_FALSE(table.is_reconnect_cooldown_active("127.0.0.1:4201", (timestamp + std::chrono::milliseconds(3500)), std::chrono::milliseconds(3000)));
    table.clear_reconnect_cooldown("127.0.0.1:4201");
    EXPECT_FALSE(table.is_reconnect_cooldown_active("127.0.0.1:4201", (timestamp + std::chrono::milliseconds(500)), std::chrono::milliseconds(3000)));

    EXPECT_TRUE(table.erase(handle_two));
    EXPECT_EQ(table.connected_peers_count(), 0U);
    table.clear();
    EXPECT_TRUE(table.empty());
}

/**
 * @brief Verify PeerSession destructor and move assignment preserve reactor disconnect and zero-copy cursor state.
 */
TEST(PeerSessionAndTableSuite, PeerSessionMoveOperationsAndIngressPauseDeduplication)
{
    NetworkReactor reactor;
    core::TransportHandle const session_handle = core::make_transport_handle(0x3001ULL);
    core::TransportHandle const shared_stream = core::make_transport_handle(0x3002ULL);

    PeerSession first(session_handle, "127.0.0.1:4301", false, 16U, PeerLimit{}, 2U, &reactor);
    first.attach_lane_stream(0U, shared_stream);
    first.attach_lane_stream(1U, shared_stream);
    first.set_ingress_paused(true);
    EXPECT_TRUE(reactor.is_stream_paused(shared_stream));
    EXPECT_TRUE(reactor.is_stream_paused(session_handle));
    EXPECT_EQ(reactor.paused_streams().size(), 2U);

    PeerSession second(std::move(first));
    EXPECT_EQ(first.transport_handle(), core::TransportHandle::INVALID);
    EXPECT_EQ(second.transport_handle(), session_handle);
    EXPECT_EQ(second.active_stream_handles().size(), 1U);

    second.set_ingress_paused(false);
    EXPECT_TRUE(reactor.paused_streams().empty());
}
