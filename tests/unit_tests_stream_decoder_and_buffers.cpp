/**
 * @file unit_tests_stream_decoder_and_buffers.cpp
 * @brief Unit tests for stream frame decoding, chunk parsing, and inbound stream buffers.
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
     * @brief Test suite fixture for StreamDecoderAndBufferTest.
     */
    class StreamDecoderAndBufferTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that InboundStreamBuffer validates null source pointers before mutating state or checking capacity.
 */
TEST_F(StreamDecoderAndBufferTest, InboundStreamBufferNullSourceArgumentValidationAndStateIntegrity)
{
    InboundStreamBuffer stream_buffer;
    std::vector<uint8_t> const initial_data = {1, 2, 3, 4, 5, 6, 7, 8};
    EXPECT_TRUE(stream_buffer.append(initial_data.data(), initial_data.size(), 100));
    EXPECT_EQ(stream_buffer.size(), 8u);

    stream_buffer.consume(4);
    EXPECT_EQ(stream_buffer.size(), 4u);

    EXPECT_FALSE(stream_buffer.append(nullptr, 10, 100));
    EXPECT_EQ(stream_buffer.size(), 4u);
    EXPECT_EQ(stream_buffer.data()[0], 5);

    EXPECT_FALSE(stream_buffer.append(nullptr, 200, 50));
    EXPECT_EQ(stream_buffer.size(), 4u);
    EXPECT_EQ(stream_buffer.data()[0], 5);
}

/**
 * @brief Verify that InboundStreamBuffer append guards against integer overflow.
 */
TEST_F(StreamDecoderAndBufferTest, InboundStreamBufferIntegerOverflowProtection)
{
    InboundStreamBuffer stream_buffer;
    uint8_t dummy_bytes[16] = {0};
    EXPECT_TRUE(stream_buffer.append(dummy_bytes, sizeof(dummy_bytes), 1024));
    EXPECT_EQ(stream_buffer.size(), 16);

    EXPECT_FALSE(stream_buffer.append(dummy_bytes, 1020, 1024));
}

/**
 * @file unit_tests_forensic_pass_71.cpp
 * @brief Unit tests for forensic pass 71 edge case remediations.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "messaging/message_slicer.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "transport/inbound_stream_buffer.hpp"
#include "transport/peer_session.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 71 edge case remediations.
 */
class ForensicPass71Suite : public ::testing::Test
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
        this->m_configuration_path = create_test_configuration("pass71_test.yaml", 27304);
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
 * @brief Verify that InboundStreamBuffer move constructor resets cursor on moved-from instance.
 */
TEST_F(StreamDecoderAndBufferTest, InboundStreamBufferMoveConstructorResetsCursor)
{
    InboundStreamBuffer initial_buffer;
    std::vector<uint8_t> sample_payload = {0x01, 0x02, 0x03, 0x04, 0x05};
    EXPECT_TRUE(initial_buffer.append(sample_payload.data(), sample_payload.size(), 1024));

    EXPECT_FALSE(initial_buffer.empty());
    EXPECT_EQ(initial_buffer.size(), 5);

    initial_buffer.consume(2);
    EXPECT_EQ(initial_buffer.size(), 3);

    InboundStreamBuffer moved_buffer(std::move(initial_buffer));

    EXPECT_EQ(moved_buffer.size(), 3);
    EXPECT_NE(moved_buffer.data(), nullptr);
    EXPECT_EQ(moved_buffer.data()[0], 0x03);

    EXPECT_TRUE(initial_buffer.empty());
    EXPECT_EQ(initial_buffer.size(), 0);
    EXPECT_EQ(initial_buffer.data(), nullptr);
}

/**
 * @brief Verify that InboundStreamBuffer move assignment operator resets cursor on moved-from instance.
 */
TEST_F(StreamDecoderAndBufferTest, InboundStreamBufferMoveAssignmentResetsCursor)
{
    InboundStreamBuffer first_buffer;
    std::vector<uint8_t> sample_payload = {0xAA, 0xBB, 0xCC, 0xDD};
    EXPECT_TRUE(first_buffer.append(sample_payload.data(), sample_payload.size(), 1024));
    first_buffer.consume(1);

    InboundStreamBuffer second_buffer;
    second_buffer = std::move(first_buffer);

    EXPECT_EQ(second_buffer.size(), 3);
    EXPECT_NE(second_buffer.data(), nullptr);
    EXPECT_EQ(second_buffer.data()[0], 0xBB);

    EXPECT_TRUE(first_buffer.empty());
    EXPECT_EQ(first_buffer.size(), 0);
    EXPECT_EQ(first_buffer.data(), nullptr);
}

/**
 * @brief Verify that InboundStreamBuffer move operations leave moved-from instance completely empty.
 */
TEST_F(StreamDecoderAndBufferTest, InboundStreamBufferMoveOperationsClearSourceStorage)
{
    InboundStreamBuffer source_buffer;
    std::vector<uint8_t> const sample_bytes = {0x01, 0x02, 0x03, 0x04, 0x05};
    EXPECT_TRUE(source_buffer.append(sample_bytes.data(), sample_bytes.size()));
    source_buffer.consume(2);
    ASSERT_EQ(source_buffer.size(), 3u);

    InboundStreamBuffer moved_constructed(std::move(source_buffer));
    EXPECT_TRUE(source_buffer.empty());
    EXPECT_EQ(source_buffer.size(), 0u);
    EXPECT_EQ(moved_constructed.size(), 3u);

    InboundStreamBuffer move_assigned;
    move_assigned = std::move(moved_constructed);
    EXPECT_TRUE(moved_constructed.empty());
    EXPECT_EQ(moved_constructed.size(), 0u);
    EXPECT_EQ(move_assigned.size(), 3u);
}

/**
 * @brief Verify that StreamFrameDecoder handles null websocket instance safely.
 */
TEST_F(StreamDecoderAndBufferTest, StreamFrameDecoderNullInstanceProtection)
{
    StreamFrameDecoder decoder;
    EXPECT_FALSE(decoder.has_accumulated_bytes(nullptr));
}

/**
 * @brief Verify that StreamFrameDecoder safely rejects invocations with empty frame handlers.
 */
TEST_F(StreamDecoderAndBufferTest, StreamFrameDecoderNullHandlerProtection)
{
    StreamFrameDecoder decoder;
    std::vector<uint8_t> fallback_buffer;
    uint8_t const sample_bytes[] = {0x05, 0x01, 0x02, 0x03, 0x04, 0x05};

    EXPECT_FALSE(decoder.decode_payload(nullptr, nullptr, fallback_buffer, sample_bytes, sizeof(sample_bytes), 65536, nullptr, nullptr));
}

/**
 * @brief Verify that StreamFrameDecoder rejects null inbound_data when payload_length is non-zero.
 */
TEST_F(StreamDecoderAndBufferTest, StreamFrameDecoderRejectsNullPointerOnNonZeroPayloadLength)
{
    StreamFrameDecoder decoder;
    std::vector<uint8_t> fallback_session_buffer;

    bool handler_called = false;
    auto handler = [&](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
    {
        handler_called = true;
        return true;
    };

    // Passing nullptr with non-zero length must return false immediately
    bool const result = decoder.decode_payload(nullptr, nullptr, fallback_session_buffer, nullptr, 100, 65536, handler);

    EXPECT_FALSE(result);
    EXPECT_FALSE(handler_called);

    // Passing nullptr with zero length returns true (empty payload)
    bool const empty_result = decoder.decode_payload(nullptr, nullptr, fallback_session_buffer, nullptr, 0, 65536, handler);

    EXPECT_TRUE(empty_result);
}
