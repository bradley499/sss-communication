#include <gtest/gtest.h>

#include "messaging/mesh_shared_memory_relay_handler.hpp"
#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test suite validating the MeshSharedMemoryRelayHandler component.
 */
class MeshSharedMemoryRelayHandlerSuite : public ::testing::Test
{
protected:
    std::filesystem::path m_configuration_path;
    std::unique_ptr<TestCommunicationManager> m_communication_manager;

    void SetUp() override
    {
        std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
        std::filesystem::create_directories(temporary_directory);
        this->m_configuration_path = (temporary_directory / "shm_relay_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 26201\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file << "shared_memory_segment_size_megabytes: 4\n";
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
 * @brief Verify creation of shared memory descriptors with proper wire formatting and target filters.
 */
TEST_F(MeshSharedMemoryRelayHandlerSuite, CreateSharedMemoryDescriptorFormatting)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [](struct lws *, uint64_t const, NodeIdentifier const &)
        {
        });

    EXPECT_EQ(relay_handler.total_shared_memory_messages_received(), 0u);

    auto descriptor = relay_handler.create_shared_memory_descriptor(1001, 2048, 4096, "sensors/imu", 123456789, test_node_identifier, ReliabilityMode::RELIABLE, MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);

    ASSERT_NE(descriptor, nullptr);
    EXPECT_EQ(descriptor->sequence_number(), 1001u);
    EXPECT_EQ(descriptor->subject(), "sensors/imu");
    EXPECT_EQ(descriptor->target_filter(), MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);
    EXPECT_TRUE(descriptor->is_terminal_chunk());
    EXPECT_EQ(descriptor->reliability_mode(), ReliabilityMode::RELIABLE);
}

/**
 * @brief Verify excessive payload length rejection and connection termination.
 */
TEST_F(MeshSharedMemoryRelayHandlerSuite, ExcessivePayloadLengthRejection)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    struct lws *destroyed_handle = nullptr;
    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [&](struct lws *handle)
        {
            destroyed_handle = handle;
        },
        [](struct lws *, uint64_t const, NodeIdentifier const &)
        {
        });

    auto *connection_handle = reinterpret_cast<struct lws *>(0x7001);
    PeerSession session(connection_handle, "127.0.0.1:7001", false, 16);

    proto::MeshFrame frame;
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(50);
    // Set length exceeding maximum allowed message size
    data_frame->set_shared_memory_length((this->m_communication_manager->configuration().maximum_message_size_bytes() + 1024));

    MeshRelayDecision relay_decision;
    bool const result = relay_handler.handle_shared_memory_frame(connection_handle, &session, frame, *data_frame, nullptr, relay_decision);

    EXPECT_FALSE(result);
    EXPECT_EQ(destroyed_handle, connection_handle);
}

/**
 * @brief Verify missing shared memory reference triggers downgrade and sends acknowledgment.
 */
TEST_F(MeshSharedMemoryRelayHandlerSuite, MissingSharedMemoryReferenceDowngradesPeerAndAcks)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    uint64_t acked_sequence = 0;
    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [&](struct lws *, uint64_t const sequence_number, NodeIdentifier const &)
        {
            acked_sequence = sequence_number;
        });

    auto *connection_handle = reinterpret_cast<struct lws *>(0x7002);
    PeerSession session(connection_handle, "127.0.0.1:7002", false, 16);
    session.set_is_local_shared_memory(true);

    proto::MeshFrame frame;
    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(777);
    data_frame->set_shared_memory_length(100);

    MeshRelayDecision relay_decision;
    bool const result = relay_handler.handle_shared_memory_frame(connection_handle, &session, frame, *data_frame, nullptr, relay_decision);

    EXPECT_TRUE(result);
    EXPECT_FALSE(session.is_local_shared_memory());
    EXPECT_EQ(acked_sequence, 777u);
}

/**
 * @brief Verify guard conditions in relay_reassembled_shared_memory_message prevent invalid writes.
 */
TEST_F(MeshSharedMemoryRelayHandlerSuite, RelayReassembledSharedMemoryMessageGuardConditions)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    bool service_queue_invoked = false;
    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        [&]()
        {
            service_queue_invoked = true;
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [](struct lws *, uint64_t const, NodeIdentifier const &)
        {
        });

    Message message;
    message.subject = "telemetry/status";
    message.payload_size = 64;
    message.payload = nullptr; // Null payload with non-zero size must be rejected

    MeshRelayDecision decision;
    decision.has_local_shared_memory_peers = true;
    decision.can_support_shared_memory = true;
    decision.target_local_shared_memory_peers.push_back(test_node_identifier);

    relay_handler.relay_reassembled_shared_memory_message(message, decision, 100);
    EXPECT_FALSE(service_queue_invoked);
    EXPECT_TRUE(outbound_queue.empty());

    // When no local peers exist, returns early
    decision.has_local_shared_memory_peers = false;
    message.payload = std::shared_ptr<uint8_t const[]>(new uint8_t[64]());
    relay_handler.relay_reassembled_shared_memory_message(message, decision, 101);
    EXPECT_FALSE(service_queue_invoked);
    EXPECT_TRUE(outbound_queue.empty());
}

/**
 * @brief Verify relay_reassembled_shared_memory_message writes to local shm and queues descriptor.
 */
TEST_F(MeshSharedMemoryRelayHandlerSuite, RelayReassembledSharedMemoryMessageWritesToLocalShmAndPushesToOutboundQueue)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();
    ASSERT_NE(context.shared_memory_manager(), nullptr);

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    bool service_invoked = false;
    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        [&]()
        {
            service_invoked = true;
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [](struct lws *, uint64_t const, NodeIdentifier const &)
        {
        });

    NodeIdentifier const local_peer = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};

    uint8_t raw_payload_bytes[] = {'S', 'H', 'M', '_', 'D', 'A', 'T', 'A'};
    auto payload_buffer = std::shared_ptr<uint8_t const[]>(new uint8_t[sizeof(raw_payload_bytes)]);
    std::memcpy(const_cast<uint8_t *>(payload_buffer.get()), raw_payload_bytes, sizeof(raw_payload_bytes));

    Message message;
    message.subject = "telemetry/high_rate";
    message.payload = payload_buffer;
    message.payload_size = sizeof(raw_payload_bytes);
    message.source_node_identifier = this->m_communication_manager->node_identifier_bytes();
    message.timestamp_milliseconds = 12345678;

    MeshRelayDecision decision;
    decision.has_local_shared_memory_peers = true;
    decision.can_support_shared_memory = true;
    decision.target_local_shared_memory_peers.push_back(local_peer);

    relay_handler.relay_reassembled_shared_memory_message(message, decision, 42);

    EXPECT_TRUE(service_invoked);
    EXPECT_FALSE(outbound_queue.empty());

    std::shared_ptr<MessageDescriptor> queued_chunk;
    EXPECT_TRUE(outbound_queue.pop(queued_chunk));
    ASSERT_NE(queued_chunk, nullptr);
    EXPECT_EQ(queued_chunk->sequence_number(), 42u);
    EXPECT_EQ(queued_chunk->subject(), "telemetry/high_rate");
    EXPECT_EQ(queued_chunk->target_filter(), MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);
}

/**
 * @brief Verify unreliable shared memory message is forwarded to ready remote network peers.
 */
TEST_F(MeshSharedMemoryRelayHandlerSuite, UnreliableSharedMemoryMessageForwardedToRemotePeers)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [](struct lws *, uint64_t const, NodeIdentifier const &)
        {
        });

    // Register a remote peer
    auto *remote_handle = reinterpret_cast<struct lws *>(0x8001);
    auto remote_session = std::make_unique<PeerSession>(remote_handle, "192.168.1.100:8001", false, 16);
    remote_session->set_handshake_completed(true);
    remote_session->set_is_local_shared_memory(false);
    NodeIdentifier const remote_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    remote_session->set_remote_identifier(remote_identifier);
    PeerSession *raw_remote_session = session_store.insert(remote_handle, std::move(remote_session));
    ASSERT_NE(raw_remote_session, nullptr);

    auto *shm_peer_handle = reinterpret_cast<struct lws *>(0x8002);
    PeerSession shm_session(shm_peer_handle, "127.0.0.1:8002", false, 16);
    shm_session.set_is_local_shared_memory(true);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
    NodeIdentifier const origin = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00};
    frame.set_source_universally_unique_identifier(origin.data(), origin.size());

    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(999);
    data_frame->set_subject("sensors/fast");
    data_frame->set_timestamp_milliseconds(55555);
    data_frame->set_shared_memory_length(0); // 0-length payload to simulate payload-free unreliable notification

    MeshRelayDecision relay_decision;
    relay_decision.has_remote_peers = true;

    bool const result = relay_handler.handle_shared_memory_frame(shm_peer_handle, &shm_session, frame, *data_frame, nullptr, relay_decision);

    EXPECT_TRUE(result);
    // Remote peer should now have the forwarded unreliable chunk queued for transmission
    EXPECT_EQ(raw_remote_session->pending_count(), 1u);
    auto queued_chunk = raw_remote_session->peek_next_chunk();
    ASSERT_NE(queued_chunk, nullptr);
    EXPECT_EQ(queued_chunk->sequence_number(), 999u);
    EXPECT_EQ(queued_chunk->reliability_mode(), ReliabilityMode::UNRELIABLE);
    EXPECT_EQ(queued_chunk->target_filter(), MessageDescriptor::TargetFilter::REMOTE_ONLY);
}

/**
 * @brief Verify truncated source node identifier is rejected from contaminating origin UUID.
 */
TEST_F(MeshSharedMemoryRelayHandlerSuite, TruncatedSourceIdentifierDoesNotContaminateOrigin)
{
    SharedTransportContext &context = this->m_communication_manager->transport_context();

    NetworkReactor reactor;
    PeerSessionStore session_store;
    auto descriptor_pool = std::make_shared<MessageDescriptorPool>(this->m_communication_manager->arena(), 16);
    MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> outbound_queue(16);
    ReliableRelayTracker relay_tracker;

    uint64_t acked_seq = 0;
    NodeIdentifier acked_origin{};
    MeshSharedMemoryRelayHandler relay_handler(
        context, reactor, session_store, descriptor_pool, outbound_queue, relay_tracker,
        []()
        {
        },
        [](Message, struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        [&](struct lws *, uint64_t const sequence_number, NodeIdentifier const &origin)
        {
            acked_seq = sequence_number;
            acked_origin = origin;
        });

    auto *connection_handle = reinterpret_cast<struct lws *>(0x8003);
    PeerSession session(connection_handle, "127.0.0.1:8003", false, 16);
    NodeIdentifier const immediate_peer = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10};
    session.set_remote_identifier(immediate_peer);

    proto::MeshFrame frame;
    // Set truncated identifier (only 4 bytes)
    uint8_t const truncated_uuid[] = {0xff, 0xee, 0xdd, 0xcc};
    frame.set_source_universally_unique_identifier(truncated_uuid, sizeof(truncated_uuid));

    proto::DataFrame *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(1234);
    data_frame->set_shared_memory_length(100);

    MeshRelayDecision relay_decision;
    relay_handler.handle_shared_memory_frame(connection_handle, &session, frame, *data_frame, nullptr, relay_decision);

    EXPECT_EQ(acked_seq, 1234u);
    // Because truncated UUID was rejected, acked_origin remains untouched immediate_peer
    EXPECT_EQ(acked_origin, immediate_peer);
}
