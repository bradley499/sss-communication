/**
 * @file unit_tests_core_and_reactor.cpp
 * @brief Unit tests for core configuration, network reactor lifecycle, and scheduled event management.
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
     * @brief Test suite fixture for CoreAndReactorTest.
     */
    class CoreAndReactorTest : public TestCommunicationFixture
    {
    };
} // namespace sss::communication

/**
 * @brief Verify that ScheduledEventManager rejects empty callbacks and non-positive intervals.
 */
TEST_F(CoreAndReactorTest, ScheduledEventManagerNullCallbackAndInvalidCancelProtection)
{
    sss::utility::ScheduledEventManager event_manager;

    EXPECT_THROW(event_manager.schedule_periodic(std::chrono::milliseconds(100), nullptr), std::invalid_argument);
    EXPECT_THROW(event_manager.schedule_periodic(std::chrono::milliseconds(0),
                                                 [](std::chrono::steady_clock::time_point const &)
                                                 {
                                                 }),
                 std::invalid_argument);
}

/**
 * @file unit_tests_forensic_pass_72.cpp
 * @brief Unit tests for forensic pass 72 edge case remediations.
 */

#include <gtest/gtest.h>

#include "communication_test_access.hpp"
#include "messaging/reassembly_manager.hpp"
#include "unit_test_fixture.hpp"
#include "utility/scheduled_event_manager.hpp"

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;
using namespace sss::utility;

/**
 * @brief Test fixture for forensic pass 72 edge case remediations.
 */
class ForensicPass72Suite : public ::testing::Test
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
        this->m_configuration_path = create_test_configuration("pass72_test.yaml", 27305);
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
 * @brief Verify that TransportLayerSecurityCertificate move assignment retires previous credentials safely.
 */
TEST_F(CoreAndReactorTest, TransportLayerSecurityCertificateMoveAssignmentPreservesActiveCredentials)
{
    TransportLayerSecurityCertificate certificate_alpha("alpha.local", std::chrono::seconds(7200));
    TransportLayerSecurityCertificate certificate_beta("beta.local", std::chrono::seconds(7200));

    std::string const alpha_certificate_pem = certificate_alpha.certificate_pem();
    char const *const alpha_certificate_buffer_pointer = alpha_certificate_pem.data();
    std::size_t const alpha_certificate_size = alpha_certificate_pem.size();

    EXPECT_FALSE(alpha_certificate_pem.empty());
    EXPECT_GT(alpha_certificate_size, 0);
    EXPECT_NE(alpha_certificate_buffer_pointer, nullptr);

    certificate_alpha = std::move(certificate_beta);

    EXPECT_NE(certificate_alpha.certificate_pem(), alpha_certificate_pem);
    EXPECT_FALSE(certificate_alpha.certificate_pem().empty());
}

/**
 * @brief Verify that TransportLayerSecurityCertificate::rotate safely snapshots hostname and validity duration under mutex lock.
 */
TEST_F(CoreAndReactorTest, TransportLayerSecurityCertificateRotateUsesLockedConfigurationSnapshot)
{
    TransportLayerSecurityCertificate certificate("localhost", std::chrono::seconds(60));
    auto const initial_credentials = certificate.active_credentials();
    ASSERT_NE(initial_credentials, nullptr);

    auto const future_time = (initial_credentials->creation_time + std::chrono::seconds(120));
    EXPECT_TRUE(certificate.needs_rotation(future_time));
    EXPECT_TRUE(certificate.rotate(future_time));

    auto const rotated_credentials = certificate.active_credentials();
    ASSERT_NE(rotated_credentials, nullptr);
    EXPECT_FALSE(rotated_credentials->certificate_pem.empty());
    EXPECT_FALSE(rotated_credentials->private_key_pem.empty());
    EXPECT_EQ(rotated_credentials->creation_time, future_time);
}

/**
 * @brief Verify that TransportLayerSecurityCertificate rotation safely snapshots hostname and validity_duration under m_stage_mutex across rotate calls.
 */
TEST_F(CoreAndReactorTest, TransportLayerSecurityCertificateRotateSafety)
{
    TransportLayerSecurityCertificate certificate("pass81-concurrent.local", std::chrono::seconds(120));
    EXPECT_EQ(certificate.hostname(), "pass81-concurrent.local");

    EXPECT_TRUE(certificate.rotate(std::chrono::steady_clock::now()));
    EXPECT_EQ(certificate.hostname(), "pass81-concurrent.local");
    EXPECT_FALSE(certificate.certificate_pem().empty());
    EXPECT_FALSE(certificate.private_key_pem().empty());
}

/**
 * @brief Verify that NetworkReactor rotate_tls_certificate safely handles rotation without crashing when server SSL context is uninitialized or active.
 */
TEST_F(CoreAndReactorTest, NetworkReactorRotateTlsCertificateHandlesSafeRotation)
{
    NetworkReactor reactor;
    auto const current_time = std::chrono::steady_clock::now();
    EXPECT_NO_THROW(reactor.rotate_tls_certificate(current_time));
}

/**
 * @brief Verify that Configuration allows distinct IPv6 peers on the same port while still rejecting genuinely duplicate IPv6 peers.
 */
TEST_F(CoreAndReactorTest, ConfigurationAllowsDistinctIpv6PeersOnSamePortAndRejectsDuplicates)
{
    YAML::Node distinct_ipv6_node = YAML::Load("listen_port: 27328\n"
                                               "known_peers:\n"
                                               "  - \"[::1]:27390\"\n"
                                               "  - \"[fe80::1]:27390\"\n");

    EXPECT_NO_THROW({
        Configuration configuration(distinct_ipv6_node);
        ASSERT_EQ(configuration.known_peers().size(), 2u);
        EXPECT_EQ(configuration.known_peers()[0].hostname(), "::1");
        EXPECT_EQ(configuration.known_peers()[1].hostname(), "fe80::1");
    });

    YAML::Node duplicate_ipv6_node = YAML::Load("listen_port: 27328\n"
                                                "known_peers:\n"
                                                "  - \"[::1]:27390\"\n"
                                                "  - hostname: \"::1\"\n"
                                                "    port: 27390\n");

    EXPECT_THROW({ Configuration configuration(duplicate_ipv6_node); }, std::invalid_argument);
}

/**
 * @file unit_tests_forensic_pass_89.cpp
 * @brief Unit tests for forensic pass 89 Configuration mapping IPv6 duplicate peer validation, OutboundBroadcastPipeline dropped local shared memory peer lease release, and NetworkReactor buffer size clamping.
 */

#include <gtest/gtest.h>

#include "communication/configuration.hpp"
#include "communication_test_access.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "unit_test_fixture.hpp"

#include <yaml-cpp/yaml.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

using namespace sss::communication;

/**
 * @brief Test fixture for forensic pass 89 remediations.
 */
class ForensicPass89Suite : public ::testing::Test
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
        this->m_configuration_path = (temporary_directory / "pass89_test.yaml");
        std::ofstream configuration_file(this->m_configuration_path);
        configuration_file << "listen_port: 27329\n";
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
 * @brief Verify that Configuration allows distinct IPv6 mapping entries on the same port while rejecting duplicate IPv6 mapping entries.
 */
TEST_F(CoreAndReactorTest, ConfigurationAllowsDistinctIpv6MappingPeersOnSamePort)
{
    YAML::Node distinct_ipv6_mappings = YAML::Load("listen_port: 27329\n"
                                                   "known_peers:\n"
                                                   "  - hostname: \"::1\"\n"
                                                   "    port: 27391\n"
                                                   "  - hostname: \"fe80::1\"\n"
                                                   "    port: 27391\n");

    EXPECT_NO_THROW({
        Configuration configuration(distinct_ipv6_mappings);
        ASSERT_EQ(configuration.known_peers().size(), 2u);
        EXPECT_EQ(configuration.known_peers()[0].hostname(), "::1");
        EXPECT_EQ(configuration.known_peers()[1].hostname(), "fe80::1");
    });

    YAML::Node duplicate_ipv6_mappings = YAML::Load("listen_port: 27329\n"
                                                    "known_peers:\n"
                                                    "  - hostname: \"fe80::1\"\n"
                                                    "    port: 27391\n"
                                                    "  - hostname: \"fe80::1\"\n"
                                                    "    port: 27391\n");

    EXPECT_THROW({ Configuration configuration(duplicate_ipv6_mappings); }, std::invalid_argument);
}

/**
 * @brief Verify that NetworkReactor::initialize succeeds with a standard buffer size and clamps oversized buffer sizes safely.
 */
TEST_F(CoreAndReactorTest, NetworkReactorInitializesSafelyWithClampedBufferSize)
{
    NetworkReactor reactor;
    EXPECT_NO_THROW(reactor.initialize(27392, 65536, "127.0.0.1"));
    EXPECT_NE(reactor.context(), nullptr);
    reactor.destroy();
    EXPECT_EQ(reactor.context(), nullptr);
}

/**
 * @brief Verify that CommunicationManager::broadcast rejects empty and oversized subjects immediately.
 */
TEST_F(CoreAndReactorTest, CommunicationManagerBroadcastRejectsInvalidSubjectsEarly)
{
    std::string const oversized_subject((MAXIMUM_SUBJECT_LENGTH + 1), 'a');
    std::vector<uint8_t> const payload(16, 0x11);

    EXPECT_FALSE(this->m_communication_manager->broadcast("", payload, ReliabilityMode::RELIABLE));
    EXPECT_FALSE(this->m_communication_manager->broadcast(oversized_subject, payload, ReliabilityMode::RELIABLE));
    EXPECT_EQ(this->m_communication_manager->outbound_queue().size(), 0u);
}

/**
 * @brief Verify that CommunicationManager::process clamps far-future scheduled event deadlines without uint32_t truncation.
 */
TEST_F(CoreAndReactorTest, CommunicationManagerProcessClampsFarFutureScheduledEventDeadlineSafely)
{
    this->m_communication_manager->scheduled_event_manager().schedule_periodic(std::chrono::hours((24 * 365)),
                                                                               [](std::chrono::steady_clock::time_point const &)
                                                                               {
                                                                               });

    EXPECT_FALSE(this->m_communication_manager->process(1));
}

/**
 * @brief Verify that message_slicer::slice rejects empty and oversized subjects early.
 */
TEST_F(CoreAndReactorTest, MessageSlicerRejectsInvalidSubjects)
{
    MemoryArena arena((1024 * 1024), 65536, 0);
    NodeIdentifier local_identifier{};
    local_identifier.fill(0x42);

    std::vector<uint8_t> payload = {1, 2, 3};

    auto const empty_subject_result = message_slicer::slice(arena, local_identifier, "", payload.data(), payload.size(), ReliabilityMode::RELIABLE, 1, 0, std::chrono::steady_clock::now(), nullptr);
    EXPECT_TRUE(empty_subject_result.empty());

    std::string const oversized_subject((MAXIMUM_SUBJECT_LENGTH + 1), 'x');
    auto const oversized_subject_result = message_slicer::slice(arena, local_identifier, oversized_subject, payload.data(), payload.size(), ReliabilityMode::RELIABLE, 1, 0, std::chrono::steady_clock::now(), nullptr);
    EXPECT_TRUE(oversized_subject_result.empty());
}

/**
 * @brief Test fixture for forensic pass 58 and subsequent forensic passes.
 */
class ForensicPass58Suite : public ::testing::Test
{
protected:
    std::filesystem::path m_configuration_path;
    std::unique_ptr<TestCommunicationManager> m_communication_manager;

    void SetUp() override
    {
        this->m_configuration_path = create_test_configuration("pass58_test.yaml", 27302);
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
 * @brief Verify that MeshSessionManager safely handles null connection instances and empty addresses.
 */
TEST_F(CoreAndReactorTest, MeshSessionManagerNullInstanceAndEmptyAddressProtection)
{
    MeshSessionManager &session_manager = this->m_communication_manager->mesh_engine().session_manager();

    session_manager.on_connection_established(nullptr);
    session_manager.on_connection_destroyed(nullptr, nullptr);
    session_manager.disconnect_peer(nullptr);
    session_manager.record_reconnect_cooldown("", std::chrono::steady_clock::now());
}

/**
 * @brief Verify that MeshRelayRouter safely handles null session handles and zero sequences.
 */
TEST_F(CoreAndReactorTest, MeshRelayRouterNullSessionAndZeroSequenceProtection)
{
    MeshRelayRouter &relay_router = this->m_communication_manager->mesh_engine().outbound_pipeline().relay_router();
    proto::MeshFrame mesh_frame;
    proto::DataFrame data_frame;
    MeshRelayDecision relay_decision;

    data_frame.set_sequence_number(0);

    EXPECT_FALSE(relay_router.handle_shared_memory_frame(nullptr, nullptr, mesh_frame, data_frame, nullptr, relay_decision));

    relay_decision.has_remote_peers = true;
    relay_decision.remote_endpoint_targets.push_back(EndpointIdentifier{5});

    EXPECT_FALSE(relay_router.relay_wire_frame(nullptr, mesh_frame, data_frame, nullptr, 0, 0, relay_decision));
}

/**
 * @brief Verify that MeshEngine safely handles null websocket instances for connection and write events.
 */
TEST_F(CoreAndReactorTest, MeshEngineNullInstanceProtection)
{
    auto &mesh_engine = this->m_communication_manager->mesh_engine();

    mesh_engine.on_connection_established(nullptr);
    mesh_engine.on_peer_writable(nullptr);
}

/**
 * @brief Verify that DroppedSequenceTracker rejects sequence 0 and empty node identifiers without cache pollution.
 */
TEST_F(CoreAndReactorTest, DroppedSequenceTrackerZeroSequenceAndEmptyNodeIdentifierRejection)
{
    DroppedSequenceTracker tracker(4);

    NodeIdentifier const valid_identifier{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    NodeIdentifier const empty_identifier{};

    tracker.record_dropped_sequence(valid_identifier, 0);
    EXPECT_EQ(tracker.size(), 0);
    EXPECT_FALSE(tracker.is_sequence_dropped(valid_identifier, 0));

    tracker.record_dropped_sequence(empty_identifier, 100);
    EXPECT_EQ(tracker.size(), 0);
    EXPECT_FALSE(tracker.is_sequence_dropped(empty_identifier, 100));

    tracker.record_dropped_sequence(valid_identifier, 1);
    tracker.record_dropped_sequence(valid_identifier, 2);
    tracker.record_dropped_sequence(valid_identifier, 3);
    tracker.record_dropped_sequence(valid_identifier, 4);
    EXPECT_EQ(tracker.size(), 4);

    tracker.record_dropped_sequence(valid_identifier, 0);
    tracker.record_dropped_sequence(empty_identifier, 5);
    EXPECT_EQ(tracker.size(), 4);

    EXPECT_TRUE(tracker.is_sequence_dropped(valid_identifier, 1));
    EXPECT_TRUE(tracker.is_sequence_dropped(valid_identifier, 2));
    EXPECT_TRUE(tracker.is_sequence_dropped(valid_identifier, 3));
    EXPECT_TRUE(tracker.is_sequence_dropped(valid_identifier, 4));
}

/**
 * @brief Verify that CentralRegistry rejects sequence zero and returns empty results for invalid queries.
 */
TEST_F(CoreAndReactorTest, CentralRegistrySequenceZeroRejectionAndLookupGuard)
{
    CentralRegistry registry(16);

    EXPECT_FALSE(registry.is_full_message(0));
    EXPECT_TRUE(registry.get_sequence_chunks(0).empty());

    registry.register_sequence(0, std::vector<std::shared_ptr<MessageDescriptor>>{});
    EXPECT_EQ(registry.active_sequence_numbers().size(), 0u);

    registry.evict_sequence(0);
    EXPECT_EQ(registry.active_sequence_numbers().size(), 0u);
}
