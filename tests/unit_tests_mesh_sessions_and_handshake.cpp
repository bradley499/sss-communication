#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace
{
    NodeIdentifier make_session_node_id(uint8_t const last_byte) noexcept
    {
        NodeIdentifier identifier{};
        identifier[0] = 0x77U;
        identifier[15] = last_byte;
        return identifier;
    }
} // namespace

/**
 * @brief Verify MeshSessionManager input guards, deduplication across resolved IP and loopback addresses, and cooldowns.
 */
TEST(MeshSessionsAndHandshakeSuite, ConnectionGuardsLoopbackDeduplicationAndCooldowns)
{
    std::filesystem::path const config_path = create_test_configuration("sh_guards.yaml", 35301);
    TestCommunicationManager manager(config_path);

    // Invalid / zero / empty arguments must reject or behave as safe no-ops.
    manager.peer_session_manager().on_connection_established(core::TransportHandle::INVALID);
    manager.peer_session_manager().on_connection_destroyed(core::TransportHandle::INVALID, {});
    EXPECT_THROW((void)PeerEndpoint("", 9000U), std::invalid_argument);
    manager.peer_session_manager().connect_to_peer(PeerEndpoint("127.0.0.1", 0U));
    manager.peer_session_manager().disconnect_peer(core::TransportHandle::INVALID);
    manager.peer_session_manager().send_handshake(core::TransportHandle::INVALID);

    // Loopback equivalence deduplicates dialing 127.0.0.1 when localhost:4601 is already active.
    core::TransportHandle const existing_handle = core::make_transport_handle(0x6001ULL);
    ASSERT_NE(CommunicationTestAccess::register_mock_peer(manager, existing_handle, "127.0.0.1:4601", true), nullptr);
    manager.peer_session_manager().connect_to_peer(PeerEndpoint("localhost", 4601U));
    EXPECT_EQ(manager.peer_sessions().size(), 1U);

    // IPv6 loopback normalization formats consistently and rejects duplicate dial when cooldown is active.
    manager.peer_session_manager().record_reconnect_cooldown("[::1]:4602", manager.now());
    manager.peer_session_manager().service_peer_reconnections(manager.now());
    EXPECT_EQ(manager.peer_sessions().size(), 1U);
}

/**
 * @brief Verify self-handshake and zero-UUID rejection disconnect and clean up session resources.
 */
TEST(MeshSessionsAndHandshakeSuite, HandshakeRejectsZeroIdentifierAndSelfLoopback)
{
    std::filesystem::path const config_path = create_test_configuration("sh_reject.yaml", 35302);
    TestCommunicationManager manager(config_path);

    core::TransportHandle const bad_zero_handle = core::make_transport_handle(0x6101ULL);
    PeerSession *const session_zero = CommunicationTestAccess::register_mock_peer(manager, bad_zero_handle, "127.0.0.1:4611", false, PeerLimit{}, false);
    ASSERT_NE(session_zero, nullptr);

    core::DecodedHandshakeFrame zero_frame;
    zero_frame.source_identifier = NodeIdentifier{};
    EXPECT_FALSE(manager.peer_session_manager().handle_handshake(bad_zero_handle, core::TransportHandle::INVALID, session_zero, zero_frame));
    EXPECT_TRUE(manager.peer_sessions().empty());

    core::TransportHandle const self_handle = core::make_transport_handle(0x6102ULL);
    PeerSession *const session_self = CommunicationTestAccess::register_mock_peer(manager, self_handle, "127.0.0.1:4612", false, PeerLimit{}, false);
    ASSERT_NE(session_self, nullptr);

    core::DecodedHandshakeFrame self_frame;
    self_frame.source_identifier = manager.node_identifier_bytes();
    EXPECT_FALSE(manager.peer_session_manager().handle_handshake(self_handle, core::TransportHandle::INVALID, session_self, self_frame));
    EXPECT_TRUE(manager.peer_sessions().empty());
}

/**
 * @brief Verify deterministic UUID priority collision resolution destroys loser session and child streams.
 */
TEST(MeshSessionsAndHandshakeSuite, HandshakeCollisionTieBreakerDestroysLoserAndChildStreams)
{
    std::filesystem::path const config_path = create_test_configuration("sh_collision.yaml", 35303);
    TestCommunicationManager manager(config_path);

    NodeIdentifier const local_larger = make_session_node_id(0x80U);
    NodeIdentifier const remote_smaller = make_session_node_id(0x10U);
    CommunicationTestAccess::set_node_identifier_bytes(manager, local_larger);

    // Local UUID > Remote UUID -> local keeps outbound session and closes incoming mirror session.
    core::TransportHandle const outbound_handle = core::make_transport_handle(0x6201ULL);
    core::TransportHandle const inbound_handle = core::make_transport_handle(0x6202ULL);
    core::TransportHandle const inbound_stream = core::make_transport_handle(0x6203ULL);

    PeerSession *const outbound_session = CommunicationTestAccess::register_mock_peer(manager, outbound_handle, "127.0.0.1:4621", true, PeerLimit{}, false);
    outbound_session->set_remote_identifier(remote_smaller);
    PeerSession *const inbound_session = CommunicationTestAccess::register_mock_peer(manager, inbound_handle, "", false, PeerLimit{}, false);
    inbound_session->attach_lane_stream(0U, inbound_stream);

    core::DecodedHandshakeFrame frame;
    frame.source_identifier = remote_smaller;
    frame.has_listen_port = true;
    frame.listen_port = 4621U;
    frame.is_supported_protocol_version = true;

    EXPECT_FALSE(manager.peer_session_manager().handle_handshake(inbound_handle, inbound_stream, inbound_session, frame));
    EXPECT_EQ(manager.peer_sessions().size(), 1U);
    EXPECT_EQ(manager.peer_sessions().front()->transport_handle(), outbound_handle);
    EXPECT_EQ(manager.peer_sessions().front()->peer_address(), "127.0.0.1:4621");
}

/**
 * @brief Verify active sequence synchronization enforces outgoing filters, skips oversized sequences, and rolls back on capacity limits.
 */
TEST(MeshSessionsAndHandshakeSuite, SynchronizeActiveSequencesFiltersAndCapacityGuards)
{
    std::filesystem::path const config_path = create_test_configuration("sh_sync.yaml", 35304);
    TestCommunicationManager manager(config_path);

    NodeIdentifier const peer_id = make_session_node_id(0x44U);
    PeerLimit peer_limit;
    peer_limit.outgoing = SubjectFilter({}, {"sync/blocked/item"});
    PeerSession *const peer = CommunicationTestAccess::register_mock_peer(manager, core::make_transport_handle(0x6301ULL), "127.0.0.1:4631", false, peer_limit, true, 2U);
    peer->set_remote_identifier(peer_id);

    std::vector<uint8_t> const small_payload = {0x11U, 0x22U};
    std::vector<std::shared_ptr<MessageDescriptor>> disallowed_chunks = manager.mesh_core().slice_data_frames("sync/blocked/item", small_payload.data(), small_payload.size(), ReliabilityMode::RELIABLE, 10ULL, manager.now());
    manager.active_sequences().register_sequence(10ULL, disallowed_chunks);

    // Oversized 3-chunk sequence exceeds peer capacity (2): skipped and recorded dropped.
    std::vector<std::shared_ptr<MessageDescriptor>> oversized_chunks;
    oversized_chunks.push_back(make_test_descriptor(32U, 1U, 31U, 11ULL, 0U, 3U, ReliabilityMode::RELIABLE, manager.now(), false, "sync/allowed/big", manager.node_identifier_bytes()));
    oversized_chunks.push_back(make_test_descriptor(32U, 1U, 31U, 11ULL, 1U, 3U, ReliabilityMode::RELIABLE, manager.now(), false, "", manager.node_identifier_bytes()));
    oversized_chunks.push_back(make_test_descriptor(32U, 1U, 31U, 11ULL, 2U, 3U, ReliabilityMode::RELIABLE, manager.now(), true, "", manager.node_identifier_bytes()));
    manager.active_sequences().register_sequence(11ULL, oversized_chunks);

    // Compact 1-chunk sequence fits after skipping sequence 11.
    std::vector<std::shared_ptr<MessageDescriptor>> fitting_chunks = manager.mesh_core().slice_data_frames("sync/allowed/small", small_payload.data(), small_payload.size(), ReliabilityMode::RELIABLE, 12ULL, manager.now());
    manager.active_sequences().register_sequence(12ULL, fitting_chunks);

    manager.peer_session_manager().synchronize_active_sequences(peer, peer_id);
    EXPECT_TRUE(peer->is_sequence_dropped(manager.node_identifier_bytes(), 11ULL));
    EXPECT_EQ(peer->pending_count(), 1U);
    ASSERT_NE(peer->peek_next_chunk(), nullptr);
    EXPECT_EQ(peer->peek_next_chunk()->sequence_number(), 12ULL);
}

/**
 * @brief Verify unknown_peers policy rejects disallowed unknown peers and applies fallback limits when allowed.
 */
TEST(MeshSessionsAndHandshakeSuite, UnknownPeersRejectAndFallbackLimitEnforcement)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);

    std::filesystem::path const deny_configuration_path = (temporary_directory / "sh_unknown_deny.yaml");
    {
        std::ofstream configuration_stream(deny_configuration_path);
        configuration_stream << "listen_port: 35305\n"
                             << "listen_address: \"0.0.0.0\"\n"
                             << "known_peers:\n"
                             << "  - hostname: \"127.0.0.1\"\n"
                             << "    port: 4701\n"
                             << "    limit:\n"
                             << "      incoming:\n"
                             << "        allow:\n"
                             << "          - \"known/topic\"\n"
                             << "unknown_peers:\n"
                             << "  allowed: false\n"
                             << "  limit:\n"
                             << "    incoming:\n"
                             << "      allow:\n"
                             << "        - \"unknown/unused\"\n";
    }

    TestCommunicationManager deny_manager(deny_configuration_path);
    CommunicationTestAccess::set_node_identifier_bytes(deny_manager, make_session_node_id(0x10U));
    deny_manager.process(1U);
    std::vector<core::TransportHandle> initial_handles;
    for (std::unique_ptr<PeerSession> const &existing_session : deny_manager.peer_sessions())
        if (existing_session != nullptr)
            initial_handles.push_back(existing_session->transport_handle());
    for (core::TransportHandle const initial_handle : initial_handles)
        deny_manager.mesh_engine().on_connection_destroyed(initial_handle);

    core::TransportHandle const unknown_handle = core::make_transport_handle(0x6401ULL);
    PeerSession *const unknown_session = CommunicationTestAccess::register_mock_peer(deny_manager, unknown_handle, "127.0.0.1", false, PeerLimit{}, false);
    ASSERT_NE(unknown_session, nullptr);

    core::DecodedHandshakeFrame unknown_frame;
    unknown_frame.source_identifier = make_session_node_id(0x51U);
    unknown_frame.has_listen_port = true;
    unknown_frame.listen_port = 4702U;
    unknown_frame.is_supported_protocol_version = true;

    EXPECT_FALSE(deny_manager.peer_session_manager().handle_handshake(unknown_handle, core::TransportHandle::INVALID, unknown_session, unknown_frame));
    EXPECT_TRUE(deny_manager.peer_sessions().empty());

    core::TransportHandle const portless_handle = core::make_transport_handle(0x6402ULL);
    PeerSession *const portless_session = CommunicationTestAccess::register_mock_peer(deny_manager, portless_handle, "127.0.0.1", false, PeerLimit{}, false);
    ASSERT_NE(portless_session, nullptr);

    core::DecodedHandshakeFrame portless_frame;
    portless_frame.source_identifier = make_session_node_id(0x52U);
    portless_frame.has_listen_port = false;
    portless_frame.is_supported_protocol_version = true;

    EXPECT_FALSE(deny_manager.peer_session_manager().handle_handshake(portless_handle, core::TransportHandle::INVALID, portless_session, portless_frame));
    EXPECT_TRUE(deny_manager.peer_sessions().empty());

    core::TransportHandle const known_handle = core::make_transport_handle(0x6403ULL);
    PeerSession *const known_session = CommunicationTestAccess::register_mock_peer(deny_manager, known_handle, "127.0.0.1", false, PeerLimit{}, false);
    ASSERT_NE(known_session, nullptr);

    core::DecodedHandshakeFrame known_frame;
    known_frame.source_identifier = make_session_node_id(0x53U);
    known_frame.has_listen_port = true;
    known_frame.listen_port = 4701U;
    known_frame.is_supported_protocol_version = true;

    EXPECT_TRUE(deny_manager.peer_session_manager().handle_handshake(known_handle, core::TransportHandle::INVALID, known_session, known_frame));
    ASSERT_EQ(deny_manager.peer_sessions().size(), 1U);
    EXPECT_TRUE(known_session->limit().incoming.is_allowed("known/topic"));
    EXPECT_FALSE(known_session->limit().incoming.is_allowed("other/topic"));

    std::filesystem::path const allow_configuration_path = (temporary_directory / "sh_unknown_allow.yaml");
    {
        std::ofstream configuration_stream(allow_configuration_path);
        configuration_stream << "listen_port: 35306\n"
                             << "listen_address: \"0.0.0.0\"\n"
                             << "known_peers: []\n"
                             << "unknown_peers:\n"
                             << "  allowed: true\n"
                             << "  limit:\n"
                             << "    incoming:\n"
                             << "      allow:\n"
                             << "        - \"unknown/in\"\n"
                             << "    outgoing:\n"
                             << "      disallow:\n"
                             << "        - \"unknown/secret\"\n";
    }

    TestCommunicationManager allow_manager(allow_configuration_path);
    core::TransportHandle const accepted_unknown_handle = core::make_transport_handle(0x6404ULL);
    PeerSession *const accepted_unknown_session = CommunicationTestAccess::register_mock_peer(allow_manager, accepted_unknown_handle, "127.0.0.1", false, PeerLimit{}, false);
    ASSERT_NE(accepted_unknown_session, nullptr);

    EXPECT_TRUE(allow_manager.peer_session_manager().handle_handshake(accepted_unknown_handle, core::TransportHandle::INVALID, accepted_unknown_session, unknown_frame));
    ASSERT_EQ(allow_manager.peer_sessions().size(), 1U);
    EXPECT_TRUE(accepted_unknown_session->limit().incoming.is_allowed("unknown/in"));
    EXPECT_FALSE(accepted_unknown_session->limit().incoming.is_allowed("other/in"));
    EXPECT_FALSE(accepted_unknown_session->limit().outgoing.is_allowed("unknown/secret"));
    EXPECT_TRUE(accepted_unknown_session->limit().outgoing.is_allowed("unknown/public"));
}
