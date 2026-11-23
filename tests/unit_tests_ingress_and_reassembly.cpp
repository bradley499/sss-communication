/**
 * @file unit_tests_ingress_and_reassembly.cpp
 * @brief Unit tests for mesh ingress dispatching, strict sequence buffering, and message reassembly.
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
     * @brief Test suite fixture for IngressAndReassemblyTest.
     */
    class IngressAndReassemblyTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that StrictSequenceBuffer rejects malformed chunks and deduplicates matching chunk indices.
 */
TEST_F(IngressAndReassemblyTest, StrictSequenceBufferMalformedAndDuplicateChunkHandling)
{
    StrictSequenceBuffer buffer(16);
    NodeIdentifier const source_identifier{10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120, 130, 140, 150, 160};
    uint64_t const sequence_number = 101;

    StrictPendingChunk zero_total_chunk;
    zero_total_chunk.chunk_index = 0;
    zero_total_chunk.total_chunks = 0;
    StrictBufferResult const zero_result = buffer.buffer_chunk(source_identifier, sequence_number, std::move(zero_total_chunk));
    EXPECT_EQ(zero_result, StrictBufferResult::INCONSISTENT_SEQUENCE);

    StrictPendingChunk out_of_bounds_chunk;
    out_of_bounds_chunk.chunk_index = 5;
    out_of_bounds_chunk.total_chunks = 3;
    StrictBufferResult const bounds_result = buffer.buffer_chunk(source_identifier, sequence_number, std::move(out_of_bounds_chunk));
    EXPECT_EQ(bounds_result, StrictBufferResult::INCONSISTENT_SEQUENCE);

    StrictPendingChunk valid_chunk_1;
    valid_chunk_1.chunk_index = 1;
    valid_chunk_1.total_chunks = 3;
    StrictBufferResult const valid_result_1 = buffer.buffer_chunk(source_identifier, sequence_number, std::move(valid_chunk_1));
    EXPECT_EQ(valid_result_1, StrictBufferResult::BUFFERED_WITH_BACKPRESSURE);

    StrictPendingChunk duplicate_chunk_1;
    duplicate_chunk_1.chunk_index = 1;
    duplicate_chunk_1.total_chunks = 3;
    StrictBufferResult const duplicate_result = buffer.buffer_chunk(source_identifier, sequence_number, std::move(duplicate_chunk_1));
    EXPECT_EQ(duplicate_result, StrictBufferResult::BUFFERED);

    StrictPendingChunk valid_chunk_2;
    valid_chunk_2.chunk_index = 2;
    valid_chunk_2.total_chunks = 3;
    StrictBufferResult const valid_result_2 = buffer.buffer_chunk(source_identifier, sequence_number, std::move(valid_chunk_2));
    EXPECT_EQ(valid_result_2, StrictBufferResult::BUFFERED_WITH_BACKPRESSURE);

    std::vector<StrictPendingChunk> extracted = buffer.take_sequence(source_identifier, sequence_number);
    EXPECT_EQ(extracted.size(), 2);
    EXPECT_EQ(extracted[0].chunk_index, 1);
    EXPECT_EQ(extracted[1].chunk_index, 2);
}

/**
 * @brief Verify that StrictSequenceBuffer rejects sequence zero, empty identifiers, and invalid endpoints.
 */
TEST_F(IngressAndReassemblyTest, StrictSequenceBufferZeroSequenceAndEmptyIdentifierProtection)
{
    StrictSequenceBuffer sequence_buffer(16);
    NodeIdentifier const empty_identifier{};
    NodeIdentifier const valid_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

    auto make_test_chunk = []()
    {
        StrictPendingChunk test_chunk;
        test_chunk.chunk_index = 1;
        test_chunk.total_chunks = 2;
        return test_chunk;
    };

    EXPECT_EQ(sequence_buffer.buffer_chunk(empty_identifier, 0, make_test_chunk()), StrictBufferResult::INCONSISTENT_SEQUENCE);
    EXPECT_EQ(sequence_buffer.buffer_chunk(valid_identifier, 0, make_test_chunk()), StrictBufferResult::INCONSISTENT_SEQUENCE);
    EXPECT_EQ(sequence_buffer.buffer_chunk(empty_identifier, 42, make_test_chunk()), StrictBufferResult::INCONSISTENT_SEQUENCE);
    EXPECT_EQ(sequence_buffer.sequence_count(), 0u);

    sequence_buffer.purge_sequence(empty_identifier, 0);
    sequence_buffer.purge_sequence(valid_identifier, 0);
    sequence_buffer.purge_sequence(empty_identifier, 42);

    EXPECT_TRUE(sequence_buffer.take_sequence(empty_identifier, 0).empty());
    EXPECT_TRUE(sequence_buffer.take_sequence(valid_identifier, 0).empty());
    EXPECT_TRUE(sequence_buffer.take_sequence(empty_identifier, 42).empty());

    sequence_buffer.purge_by_source_identifier(empty_identifier);
    EXPECT_EQ(sequence_buffer.sequence_count(), 0u);
}

/**
 * @brief Verify that MeshIngressDispatcher safely rejects null or empty frames.
 */
TEST_F(IngressAndReassemblyTest, MeshIngressDispatcherNullAndEmptyFrameProtection)
{
    EXPECT_FALSE(this->m_communication_manager->process_incoming_frame(nullptr, nullptr, nullptr, 0, nullptr, 0, 0));

    uint8_t dummy_data[1] = {0};
    EXPECT_FALSE(this->m_communication_manager->process_incoming_frame(nullptr, nullptr, dummy_data, 0, nullptr, 0, 0));

    EXPECT_FALSE(this->m_communication_manager->process_incoming_frame(nullptr, nullptr, nullptr, 10, nullptr, 0, 0));
}

/**
 * @brief Verify that MeshIngressDispatcher rejects strict chunks with null or empty wire buffers.
 */
TEST_F(IngressAndReassemblyTest, MeshIngressDispatcherStrictBufferingNullWireBytesProtection)
{
    auto *dummy_handle = reinterpret_cast<struct lws *>(0xABCD);
    auto session = std::make_unique<PeerSession>(dummy_handle, "test-peer", false, 100);
    session->set_handshake_completed(true);

    auto *other_handle = reinterpret_cast<struct lws *>(0xDCBA);
    PeerSession *other_session = this->m_communication_manager->register_mock_peer(other_handle, "strict-peer", false);
    ASSERT_TRUE((other_session != nullptr));
    other_session->set_handshake_completed(true);

    PeerLimit strict_limit{};
    strict_limit.passing.set_strict(true);
    other_session->set_limit(strict_limit);

    NodeIdentifier other_identifier{};
    other_identifier.fill(9);
    other_session->set_remote_identifier(other_identifier);

    proto::MeshFrame frame;
    NodeIdentifier source_identifier{};
    source_identifier.fill(7);
    frame.set_source_universally_unique_identifier(source_identifier.data(), source_identifier.size());

    auto *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(42);
    data_frame->set_chunk_index(1);
    data_frame->set_total_chunks(2);
    data_frame->set_payload("test_payload");

    std::string serialized_frame;
    ASSERT_TRUE(frame.SerializeToString(&serialized_frame));

    std::vector<std::pair<Message, struct lws *>> completed_messages;
    MeshIngressDispatcher &dispatcher = this->m_communication_manager->mesh_engine().inbound_pipeline().ingress_dispatcher();

    EXPECT_FALSE(dispatcher.process_incoming_frame(dummy_handle, session.get(), reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), nullptr, 0, 0, nullptr, completed_messages));

    this->m_communication_manager->disconnect_peer(other_handle);
}

/**
 * @brief Verify that ReassemblyManager has_context, get_subject, and evict_sequence return early on empty identifier or sequence zero.
 */
TEST_F(IngressAndReassemblyTest, ReassemblyManagerZeroSequenceOrEmptyIdentifierEarlyReturn)
{
    auto &reassembly_manager = this->m_communication_manager->mesh_engine().inbound_pipeline().reassembly_manager();

    NodeIdentifier empty_identifier{};
    NodeIdentifier valid_identifier{};
    valid_identifier.fill(0x55);

    EXPECT_FALSE(reassembly_manager.has_context(empty_identifier, 100));
    EXPECT_FALSE(reassembly_manager.has_context(valid_identifier, 0));
    EXPECT_FALSE(reassembly_manager.has_context(empty_identifier, 0));

    EXPECT_FALSE(reassembly_manager.get_subject(empty_identifier, 100).has_value());
    EXPECT_FALSE(reassembly_manager.get_subject(valid_identifier, 0).has_value());
    EXPECT_FALSE(reassembly_manager.get_subject(empty_identifier, 0).has_value());

    reassembly_manager.evict_sequence(empty_identifier, 100);
    reassembly_manager.evict_sequence(valid_identifier, 0);
    reassembly_manager.evict_sequence(empty_identifier, 0);
}

/**
 * @brief Verify that ReassemblyContext move constructor and move assignment clear inline chunks and subject on the moved-from instance to prevent double-return or use-after-free.
 */
TEST_F(IngressAndReassemblyTest, ReassemblyContextMoveOperationsClearInlineChunksAndSubjectOnMovedFromInstance)
{
    MemoryArena arena(65536, 4096, 65536);
    ReassemblyChunkPool chunk_pool(arena, 8192);

    ReassemblyContext source_context(&chunk_pool, 101, 2, ReliabilityMode::RELIABLE, nullptr, 16, 65536, std::chrono::steady_clock::now());

    std::vector<uint8_t> const payload_zero = {0xAA, 0xBB, 0xCC, 0xDD};
    ASSERT_TRUE(source_context.add_chunk(0, payload_zero.data(), payload_zero.size(), std::optional<std::string>("topic.move.test"), 12345));

    // Move construct destination_context from source_context
    ReassemblyContext destination_context(std::move(source_context));
    EXPECT_EQ(source_context.subject(), "");
    EXPECT_FALSE(source_context.has_chunk_zero());
    EXPECT_EQ(source_context.received_chunks_count(), 0u);

    // Resetting moved-from source_context with a valid chunk_pool must not return the slot owned by destination_context
    source_context.reset(&chunk_pool, 102, 1, ReliabilityMode::RELIABLE, nullptr, 16, 65536, std::chrono::steady_clock::now());

    // Now complete destination_context and verify its chunk 0 slot was not corrupted by source_context.reset()
    std::vector<uint8_t> const payload_one = {0x11, 0x22, 0x33, 0x44};
    ASSERT_TRUE(destination_context.add_chunk(1, payload_one.data(), payload_one.size(), std::nullopt, 12345));
    ASSERT_TRUE(destination_context.is_complete());

    NodeIdentifier const node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};
    auto assembled = destination_context.assemble(arena, node_identifier);
    ASSERT_TRUE(assembled.has_value());
    EXPECT_EQ(assembled->subject, "topic.move.test");
    ASSERT_EQ(assembled->payload_size, 8u);
    EXPECT_EQ(assembled->data()[0], 0xAA);
    EXPECT_EQ(assembled->data()[3], 0xDD);
    EXPECT_EQ(assembled->data()[4], 0x11);
    EXPECT_EQ(assembled->data()[7], 0x44);
}

/**
 * @file unit_tests_forensic_pass_87.cpp
 * @brief Unit tests for forensic pass 87 MeshIngressDispatcher strict-mode split-horizon and handshake checks, PeerHandshakeCoordinator multi-chunk synchronization rollback, and SharedMemoryLeaseTracker duplicate sequence lease merging.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "memory/shared_memory_lease_tracker.hpp"
#include "messaging/mesh_ingress_dispatcher.hpp"
#include "messaging/peer_handshake_coordinator.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "unit_test_fixture.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 87 remediations.
 */
class ForensicPass87Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass87_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27327\n";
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
 * @brief Verify that MeshIngressDispatcher purges buffered strict continuation chunks when the only strict peer allowing the subject is the ingress peer itself.
 */
TEST_F(IngressAndReassemblyTest, MeshIngressDispatcherPurgesStrictBufferedChunksWhenOnlyIngressPeerAllowsSubject)
{
    auto *ingress_handle = reinterpret_cast<struct lws *>(0x8701);
    auto *downstream_handle = reinterpret_cast<struct lws *>(0x8702);

    PeerLimit ingress_limit;
    ingress_limit.passing = SubjectFilter({"allowed.topic"}, {});
    PeerSession *ingress_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, ingress_handle, "192.168.1.101:27327", false, ingress_limit);
    ASSERT_NE(ingress_session, nullptr);
    NodeIdentifier const source_identifier = {0x87, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    ingress_session->set_remote_identifier(source_identifier);

    // Downstream peer has strict passing that disallows "allowed.topic".
    PeerLimit downstream_limit;
    downstream_limit.passing = SubjectFilter({"other.topic"}, {});
    PeerSession *downstream_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, downstream_handle, "192.168.1.102:27327", false, downstream_limit);
    ASSERT_NE(downstream_session, nullptr);
    NodeIdentifier const downstream_identifier = {0x87, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F};
    downstream_session->set_remote_identifier(downstream_identifier);

    NodeIdentifier const origin_identifier = {0x87, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x87, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F};

    auto encode_frame = [](proto::MeshFrame const &frame) -> std::vector<uint8_t>
    {
        std::size_t const frame_size = frame.ByteSizeLong();
        std::size_t const varint_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_size));
        std::vector<uint8_t> wire_bytes((varint_size + frame_size), 0);
        variable_length_integer_codec::encode_uint32(wire_bytes.data(), static_cast<uint32_t>(frame_size));
        frame.SerializeToArray((wire_bytes.data() + varint_size), static_cast<int>(frame_size));
        return wire_bytes;
    };

    // Send chunk 1 first (out of order) so it is buffered in StrictSequenceBuffer.
    proto::MeshFrame chunk_one_frame;
    chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_one_frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *chunk_one_data = chunk_one_frame.mutable_data();
    chunk_one_data->set_sequence_number(8700);
    chunk_one_data->set_chunk_index(1);
    chunk_one_data->set_total_chunks(2);
    chunk_one_data->set_payload("part_two");
    chunk_one_data->set_timestamp_milliseconds(1000);
    std::vector<uint8_t> const chunk_one_wire = encode_frame(chunk_one_frame);
    this->m_communication_manager->handle_incoming_payload(ingress_handle, chunk_one_wire.data(), chunk_one_wire.size());

    EXPECT_EQ(this->m_communication_manager->ingress_processor().reassembly_manager().strict_pending_sequence_count(), 1u);

    // Send chunk 0 with subject "allowed.topic" (allowed only on the ingress peer, disallowed on downstream peer).
    proto::MeshFrame chunk_zero_frame;
    chunk_zero_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_zero_frame.set_source_universally_unique_identifier(origin_identifier.data(), origin_identifier.size());
    proto::DataFrame *chunk_zero_data = chunk_zero_frame.mutable_data();
    chunk_zero_data->set_sequence_number(8700);
    chunk_zero_data->set_chunk_index(0);
    chunk_zero_data->set_total_chunks(2);
    chunk_zero_data->set_subject("allowed.topic");
    chunk_zero_data->set_payload("part_one_");
    chunk_zero_data->set_timestamp_milliseconds(1000);
    std::vector<uint8_t> const chunk_zero_wire = encode_frame(chunk_zero_frame);
    this->m_communication_manager->handle_incoming_payload(ingress_handle, chunk_zero_wire.data(), chunk_zero_wire.size());

    EXPECT_EQ(this->m_communication_manager->ingress_processor().reassembly_manager().strict_pending_sequence_count(), 0u);
    EXPECT_EQ(downstream_session->pending_count(), 0u);
    EXPECT_EQ(ingress_session->pending_count(), 0u);
}

/**
 * @file unit_tests_forensic_pass_93.cpp
 * @brief Unit tests for forensic pass 93 MeshIngressDispatcher strict-passing and incoming-limit handshake and split-horizon evaluation, MeshSharedMemoryRelayHandler remote_endpoint_targets filtering, and MeshSessionManager loopback reconnection check.
 */

#include <gtest/gtest.h>

#include "communication.pb.h"
#include "communication_test_access.hpp"
#include "messaging/mesh_ingress_dispatcher.hpp"
#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"
#include "unit_test_fixture.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 93 remediations.
 */
class ForensicPass93Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass93_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27333\n";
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
 * @brief Verify that MeshIngressDispatcher evicts the sequence globally when chunk 0 is rejected by the ingress peer's incoming limit and the only other peer in the store is unhandshaked.
 */
TEST_F(IngressAndReassemblyTest, MeshIngressDispatcherEvictsSequenceWhenOnlyUnhandshakedPeerAllowsIncomingSubject)
{
    auto *ingress_handle = reinterpret_cast<struct lws *>(0x9301);
    auto *unhandshaked_handle = reinterpret_cast<struct lws *>(0x9302);

    PeerLimit restricted_incoming_limit;
    restricted_incoming_limit.incoming = SubjectFilter({"allowed.topic"}, {});

    PeerSession *ingress_session = CommunicationTestAccess::register_mock_peer(*this->m_communication_manager, ingress_handle, "192.168.10.101:27333", false, restricted_incoming_limit);
    ASSERT_NE(ingress_session, nullptr);
    NodeIdentifier const source_identifier = {0x93, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F};
    ingress_session->set_remote_identifier(source_identifier);

    // Insert an unhandshaked peer with NO incoming restrictions (would allow "forbidden.topic" if handshaked).
    auto unhandshaked_session = std::make_unique<PeerSession>(unhandshaked_handle, "192.168.10.102:27333", true, 16);
    unhandshaked_session->set_handshake_completed(false);
    this->m_communication_manager->peer_session_manager().session_store().insert(unhandshaked_handle, std::move(unhandshaked_session));

    // First send chunk 1 of sequence 9300 so a reassembly context is created.
    proto::MeshFrame chunk_one_frame;
    chunk_one_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_one_frame.set_source_universally_unique_identifier(source_identifier.data(), source_identifier.size());
    proto::DataFrame *chunk_one_data = chunk_one_frame.mutable_data();
    chunk_one_data->set_sequence_number(9300);
    chunk_one_data->set_chunk_index(1);
    chunk_one_data->set_total_chunks(2);
    chunk_one_data->set_payload("chunk_one");
    chunk_one_data->set_timestamp_milliseconds(1000);

    std::size_t const frame_one_size = chunk_one_frame.ByteSizeLong();
    std::size_t const varint_one_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_one_size));
    std::vector<uint8_t> wire_bytes_one((varint_one_size + frame_one_size), 0);
    variable_length_integer_codec::encode_uint32(wire_bytes_one.data(), static_cast<uint32_t>(frame_one_size));
    chunk_one_frame.SerializeToArray((wire_bytes_one.data() + varint_one_size), static_cast<int>(frame_one_size));

    this->m_communication_manager->handle_incoming_payload(ingress_handle, wire_bytes_one.data(), wire_bytes_one.size());
    EXPECT_TRUE(this->m_communication_manager->ingress_processor().reassembly_manager().has_context(source_identifier, 9300));

    // Now send chunk 0 with disallowed subject "forbidden.topic". Because the only other peer is unhandshaked,
    // another_peer_allows_subject must be false and sequence 9300 must be evicted globally.
    proto::MeshFrame chunk_zero_frame;
    chunk_zero_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    chunk_zero_frame.set_source_universally_unique_identifier(source_identifier.data(), source_identifier.size());
    proto::DataFrame *chunk_zero_data = chunk_zero_frame.mutable_data();
    chunk_zero_data->set_sequence_number(9300);
    chunk_zero_data->set_chunk_index(0);
    chunk_zero_data->set_total_chunks(2);
    chunk_zero_data->set_subject("forbidden.topic");
    chunk_zero_data->set_payload("chunk_zero");
    chunk_zero_data->set_timestamp_milliseconds(1000);

    std::size_t const frame_zero_size = chunk_zero_frame.ByteSizeLong();
    std::size_t const varint_zero_size = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(frame_zero_size));
    std::vector<uint8_t> wire_bytes_zero((varint_zero_size + frame_zero_size), 0);
    variable_length_integer_codec::encode_uint32(wire_bytes_zero.data(), static_cast<uint32_t>(frame_zero_size));
    chunk_zero_frame.SerializeToArray((wire_bytes_zero.data() + varint_zero_size), static_cast<int>(frame_zero_size));

    this->m_communication_manager->handle_incoming_payload(ingress_handle, wire_bytes_zero.data(), wire_bytes_zero.size());

    EXPECT_FALSE(this->m_communication_manager->ingress_processor().reassembly_manager().has_context(source_identifier, 9300));
}
