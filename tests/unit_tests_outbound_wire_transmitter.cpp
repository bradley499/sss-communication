#include <gtest/gtest.h>

#include "messaging/outbound_wire_transmitter.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test suite validating the OutboundWireTransmitter component.
 */
class OutboundWireTransmitterSuite : public ::testing::Test
{
protected:
    NetworkReactor m_reactor;
    PeerSessionStore m_session_store;

    /**
     * @brief Helper to generate a wire-ready message descriptor.
     */
    static std::shared_ptr<MessageDescriptor> create_wire_descriptor(uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode = ReliabilityMode::UNRELIABLE)
    {
        return std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 9, sequence_number, chunk_index, total_chunks, reliability_mode, std::chrono::steady_clock::now(), ((chunk_index + 1) == total_chunks), "test/wire", test_node_identifier);
    }
};

/**
 * @brief Verify transmitter construction and callback configuration.
 */
TEST_F(OutboundWireTransmitterSuite, ConstructionAndCallbackSetup)
{
    bool callback_invoked = false;
    OutboundWireTransmitter wire_transmitter(this->m_reactor, this->m_session_store,
                                             [&](struct lws *)
                                             {
                                                 callback_invoked = true;
                                             });

    // Pumping null handle returns immediately without error or callback invocation
    wire_transmitter.pump_peer_transmission(nullptr);
    EXPECT_FALSE(callback_invoked);
}

/**
 * @brief Verify pumping transmission for unknown or unmapped connection handles.
 */
TEST_F(OutboundWireTransmitterSuite, PumpUnknownConnectionHandleReturnsGracefully)
{
    OutboundWireTransmitter wire_transmitter(this->m_reactor, this->m_session_store);

    auto *unknown_handle = reinterpret_cast<struct lws *>(0x12345);
    wire_transmitter.pump_peer_transmission(unknown_handle);

    // No sessions exist; operation is safe no-op
    EXPECT_EQ(this->m_session_store.size(), 0u);
}

/**
 * @brief Verify pumping transmission for an empty session is a no-op.
 */
TEST_F(OutboundWireTransmitterSuite, PumpEmptySessionIsNoOp)
{
    bool destroy_invoked = false;
    OutboundWireTransmitter wire_transmitter(this->m_reactor, this->m_session_store,
                                             [&](struct lws *)
                                             {
                                                 destroy_invoked = true;
                                             });

    auto *handle = reinterpret_cast<struct lws *>(0x5001);
    auto session = std::make_unique<PeerSession>(handle, "127.0.0.1:5001", false, 16);
    this->m_session_store.insert(handle, std::move(session));

    wire_transmitter.pump_peer_transmission(handle);

    EXPECT_FALSE(destroy_invoked);
    EXPECT_EQ(this->m_session_store.size(), 1u);
}

/**
 * @brief Verify socket write failure triggers connection destruction callback.
 */
TEST_F(OutboundWireTransmitterSuite, SocketWriteFailureTriggersDestructionCallback)
{
    struct lws *destroyed_handle = nullptr;
    OutboundWireTransmitter wire_transmitter(this->m_reactor, this->m_session_store,
                                             [&](struct lws *websocket_instance)
                                             {
                                                 destroyed_handle = websocket_instance;
                                             });

    auto *handle = reinterpret_cast<struct lws *>(0x5002);
    auto session = std::make_unique<PeerSession>(handle, "127.0.0.1:5002", false, 16);

    auto chunk = create_wire_descriptor(10, 0, 1, ReliabilityMode::UNRELIABLE);
    session->enqueue_chunk(chunk, false, 0, std::chrono::steady_clock::now());

    PeerSession *raw_session = this->m_session_store.insert(handle, std::move(session));
    ASSERT_NE(raw_session, nullptr);
    EXPECT_EQ(raw_session->pending_count(), 1u);

    // Pumping will attempt to write chunk; since handle is not registered in reactor, write returns -1
    wire_transmitter.pump_peer_transmission(handle);

    EXPECT_EQ(destroyed_handle, handle);
}

/**
 * @brief Verify child stream write failure disconnects stream without destroying primary session.
 */
TEST_F(OutboundWireTransmitterSuite, ChildStreamWriteFailureDisconnectsStreamSafely)
{
    bool primary_destroyed = false;
    OutboundWireTransmitter wire_transmitter(this->m_reactor, this->m_session_store,
                                             [&](struct lws *)
                                             {
                                                 primary_destroyed = true;
                                             });

    auto *primary_handle = reinterpret_cast<struct lws *>(0x5003);
    auto *child_stream_handle = reinterpret_cast<struct lws *>(0x6003);

    auto session = std::make_unique<PeerSession>(primary_handle, "127.0.0.1:5003", false, 16);
    session->set_handshake_completed(true);

    auto chunk = create_wire_descriptor(25, 0, 1, ReliabilityMode::RELIABLE);
    session->enqueue_chunk(chunk, false, 0, std::chrono::steady_clock::now());

    session->attach_active_stream(child_stream_handle, 25, test_node_identifier);

    PeerSession *raw_session = this->m_session_store.insert(primary_handle, std::move(session));
    ASSERT_NE(raw_session, nullptr);
    EXPECT_EQ(raw_session->active_stream_websocket_instance(), child_stream_handle);

    // Pumping attempts write to child stream; unregistered handle fails with -1
    wire_transmitter.pump_peer_transmission(primary_handle);

    // Primary connection must NOT be destroyed; stream references must be nullified
    EXPECT_FALSE(primary_destroyed);
    EXPECT_EQ(raw_session->active_stream_websocket_instance(), nullptr);
}

/**
 * @brief Verify that failing one reliable lane disconnects only that lane while leaving sibling lanes open.
 */
TEST_F(OutboundWireTransmitterSuite, MultiLaneChildStreamWriteFailureIsolatesSiblingLanes)
{
    bool primary_destroyed = false;
    OutboundWireTransmitter wire_transmitter(this->m_reactor, this->m_session_store,
                                             [&](struct lws *)
                                             {
                                                 primary_destroyed = true;
                                             });

    auto *primary_handle = reinterpret_cast<struct lws *>(0x5010);
    auto *lane_zero_stream = reinterpret_cast<struct lws *>(0x6010);
    auto *lane_one_stream = reinterpret_cast<struct lws *>(0x6011);

    auto session = std::make_unique<PeerSession>(primary_handle, "127.0.0.1:5010", false, 16, PeerLimit{}, 4);
    session->set_handshake_completed(true);

    std::string failing_subject;
    for (std::size_t topic_index = 0; topic_index < 64; ++topic_index)
    {
        std::string const candidate_subject = ("lane/probe_" + std::to_string(topic_index));
        MessageDescriptor const probe_descriptor(SlotDescriptor{}, nullptr, 0, 64, 1, 9, 30ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, candidate_subject, test_node_identifier);
        if (session->resolve_lane_index(probe_descriptor) == 0u)
        {
            failing_subject = candidate_subject;
            break;
        }
    }
    ASSERT_FALSE(failing_subject.empty());

    auto failing_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 64, 1, 9, 30ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, failing_subject, test_node_identifier);
    session->enqueue_chunk(failing_chunk, false, 0, std::chrono::steady_clock::now());

    session->attach_lane_stream(0, lane_zero_stream);
    session->bind_lane_sequence(0, 30ULL, test_node_identifier);
    session->attach_lane_stream(1, lane_one_stream);
    session->bind_lane_sequence(1, 31ULL, test_node_identifier);

    PeerSession *raw_session = this->m_session_store.insert(primary_handle, std::move(session));
    ASSERT_NE(raw_session, nullptr);

    // Pumping fails on unregistered lane_zero_stream (-1) without touching primary session or lane 1
    wire_transmitter.pump_peer_transmission(primary_handle);

    EXPECT_FALSE(primary_destroyed);
    EXPECT_EQ(raw_session->reliable_stream_lane(0).stream_websocket_instance, nullptr);
    EXPECT_EQ(raw_session->reliable_stream_lane(0).active_sequence_number, 0ULL);
    EXPECT_EQ(raw_session->reliable_stream_lane(1).stream_websocket_instance, lane_one_stream);
    EXPECT_EQ(raw_session->reliable_stream_lane(1).active_sequence_number, 31ULL);
}
