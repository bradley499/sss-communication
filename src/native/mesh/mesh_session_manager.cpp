#include "mesh/mesh_session_manager.hpp"

#include "common/configuration.hpp"
#include "common/network_address_resolver.hpp"
#include "context/native_mesh_core.hpp"
#include "network/network_reactor.hpp"
#include "shared_memory/shared_memory_manager.hpp"
#include "shared_memory/shared_memory_signal_channel.hpp"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <string_view>
#include <utility>

namespace sss::communication
{
    namespace
    {
        using utility::format_peer_address;
        using utility::is_loopback_address;

        /**
         * @brief Character length of the "::ffff:" IPv4-mapped IPv6 address prefix.
         */
        constexpr std::size_t IPV4_MAPPED_IPV6_PREFIX_LENGTH = 7;

        /**
         * @brief Default reconnect cooldown window after failed dial or disconnection (milliseconds).
         */
        constexpr std::chrono::milliseconds RECONNECT_COOLDOWN_DURATION(3000);

        /**
         * @brief Minimum interval between outbound handshake retransmissions (milliseconds).
         */
        constexpr std::chrono::milliseconds MINIMUM_HANDSHAKE_RETRANSMIT_INTERVAL(500);

        /**
         * @brief Check whether an address matches a loopback endpoint on a specific port.
         * @param peer_address Address to test.
         * @param target_hostname Endpoint hostname.
         * @param target_ip_address Endpoint resolved IP.
         * @param port_suffix Suffix containing colon and port.
         * @returns True if the address matches via loopback.
         */
        bool matches_loopback_endpoint(std::string const &peer_address, std::string const &target_hostname, std::string const &target_ip_address, std::string const &port_suffix) noexcept
        {
            if ((peer_address.size() >= port_suffix.size()) && (peer_address.compare((peer_address.size() - port_suffix.size()), port_suffix.size(), port_suffix) == 0))
            {
                std::string const host_part = peer_address.substr(0, (peer_address.size() - port_suffix.size()));
                return (!host_part.empty() && is_loopback_address(host_part) && ((!target_hostname.empty() && is_loopback_address(target_hostname)) || (!target_ip_address.empty() && is_loopback_address(target_ip_address))));
            }
            return false;
        }

        /**
         * @brief Check whether a peer IP address string is empty or an unspecified wildcard address.
         * @param ip_address Peer IP address text to inspect.
         * @returns True if ip_address is empty, 0.0.0.0, or ::.
         */
        [[nodiscard]] bool is_unspecified_ip_address(std::string_view const ip_address) noexcept
        {
            return (ip_address.empty() || (ip_address == "0.0.0.0") || (ip_address == "::"));
        }

        /**
         * @brief Find the configured known peer matching the incoming peer IP address and listen port.
         * @param known_peers Configured known peer endpoints.
         * @param ip_address_string Peer IP address reported by the transport layer.
         * @param remote_listen_port Peer listen port declared in the handshake frame.
         * @returns Pointer to matching PeerEndpoint, or nullptr if none matched.
         */
        [[nodiscard]] PeerEndpoint const *find_matching_known_peer(std::vector<PeerEndpoint> const &known_peers, std::string const &ip_address_string, uint16_t const remote_listen_port)
        {
            if (remote_listen_port == 0U)
                return nullptr;

            std::string const remote_endpoint_address = format_peer_address(ip_address_string, remote_listen_port);
            for (PeerEndpoint const &configured_peer : known_peers)
            {
                if (configured_peer.port() != remote_listen_port)
                    continue;

                std::string const &configured_ip_address = configured_peer.resolved_ip_address();
                std::string const &configured_hostname = configured_peer.hostname();
                bool const matches_concrete_address = ((!configured_ip_address.empty() && (configured_ip_address == ip_address_string)) || (!configured_hostname.empty() && (configured_hostname == ip_address_string)) || (!ip_address_string.empty() && (configured_peer.canonical_address() == remote_endpoint_address)) || (!ip_address_string.empty() && ((!configured_ip_address.empty() && is_loopback_address(configured_ip_address)) || (!configured_hostname.empty() && is_loopback_address(configured_hostname))) && is_loopback_address(ip_address_string)));
                bool const matches_unspecified_listener = is_unspecified_ip_address(ip_address_string);
                if (matches_concrete_address || matches_unspecified_listener)
                    return &configured_peer;
            }

            return nullptr;
        }

        /**
         * @brief Check whether any active session matches the target port on a loopback interface.
         * @param session_store Session store to inspect.
         * @param port_suffix Port string formatted with leading colon.
         * @returns True if a matching loopback peer session exists.
         */
        bool has_matching_loopback_session(PeerTable const &session_store, std::string const &port_suffix) noexcept
        {
            for (std::unique_ptr<PeerSession> const &session : session_store.sessions())
            {
                if (!session)
                    continue;
                std::string const &existing_address = session->peer_address();
                if ((existing_address.size() >= port_suffix.size()) && (existing_address.compare((existing_address.size() - port_suffix.size()), port_suffix.size(), port_suffix) == 0))
                {
                    std::string const existing_host = existing_address.substr(0, (existing_address.size() - port_suffix.size()));
                    if (!existing_host.empty() && is_loopback_address(existing_host))
                        return true;
                }
            }
            return false;
        }
    } // namespace

    MeshSessionManager::MeshSessionManager(TransportServices &context, PeerTable &session_store, ActiveSequenceStore &active_sequences, PeerTransmitter &transmitter, MeshRouter &router, MeshConnectionHost &connection_host, PeerSequenceDropObserver *const drop_observer)
        : m_context(context),
          m_session_store(session_store),
          m_active_sequences(active_sequences),
          m_transmitter(transmitter),
          m_router(router),
          m_connection_host(connection_host),
          m_drop_observer(drop_observer),
          m_resolved_peer_addresses()
    {
    }

    void MeshSessionManager::on_connection_established(core::TransportHandle const websocket_instance)
    {
        if (websocket_instance == core::TransportHandle::INVALID)
            return;

        PeerSession *const existing_session = this->m_session_store.find(websocket_instance);

        if (this->m_context.reactor().is_active_handle(websocket_instance))
        {
            core::TransportHandle const parent_instance = this->m_context.reactor().parent_session_handle(websocket_instance);
            if ((parent_instance != core::TransportHandle::INVALID) && (parent_instance != websocket_instance))
            {
                PeerSession *const parent_session = this->m_session_store.find(parent_instance);
                if (parent_session != nullptr)
                {
                    if (!parent_session->empty())
                        parent_session->request_write();
                    return;
                }
            }
        }

        PeerSession *session_target = existing_session;
        if (session_target == nullptr)
        {
            std::string peer_address = this->m_context.reactor().peer_address_string(websocket_instance);
            if (peer_address.rfind("::ffff:", 0) == 0)
                peer_address = peer_address.substr(IPV4_MAPPED_IPV6_PREFIX_LENGTH);

            std::unique_ptr<PeerSession> new_session = std::make_unique<PeerSession>(websocket_instance, peer_address, false, this->m_context.configuration().maximum_pending_packets_per_peer(), this->m_context.configuration().unknown_peer_limit(), this->m_context.configuration().reliable_stream_pool_size());
            new_session->set_drop_observer(this->m_drop_observer);
            session_target = this->m_session_store.insert(websocket_instance, std::move(new_session));
        }

        if ((session_target != nullptr) && this->m_context.reactor().is_active_handle(websocket_instance))
            this->m_context.reactor().set_handshake_timeout(websocket_instance, static_cast<int>(this->m_context.configuration().handshake_timeout_seconds()));
        if (session_target != nullptr)
            session_target->set_drop_observer(this->m_drop_observer);

        this->send_handshake_internal(websocket_instance);
        this->m_context.reactor().request_write(websocket_instance);
    }

    void MeshSessionManager::on_connection_destroyed(core::TransportHandle const websocket_instance, std::vector<core::TransportHandle> const &active_child_streams)
    {
        if (websocket_instance == core::TransportHandle::INVALID)
            return;

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
            if (peer_session != nullptr)
                peer_session->nullify_stream_references(websocket_instance);

        NodeIdentifier disconnected_peer_identifier{};
        bool session_found = false;

        PeerSession *const session = this->m_session_store.find(websocket_instance);
        if (session != nullptr)
        {
            session_found = true;
            for (core::TransportHandle const active_child_stream : session->active_stream_handles())
                if ((active_child_stream != core::TransportHandle::INVALID) && (active_child_stream != websocket_instance))
                    this->m_context.reactor().disconnect(active_child_stream);

            if (session->is_handshake_completed())
                disconnected_peer_identifier = session->remote_identifier();

            if ((this->m_context.shared_memory_manager() != nullptr) && !core::is_node_identifier_empty(disconnected_peer_identifier))
                this->m_context.shared_memory_manager()->release_peer_leases(disconnected_peer_identifier);

            std::chrono::steady_clock::time_point const current_time = this->m_context.now();
            this->m_session_store.record_reconnect_cooldown(session->peer_address(), current_time);

            for (PeerEndpoint const &configured_peer : this->m_context.configuration().known_peers())
            {
                std::string const target_ip_address = this->resolve_peer_target_ip(configured_peer);
                std::string const configured_target_address = format_peer_address(target_ip_address, configured_peer.port());
                std::string const configured_hostname_address = format_peer_address(configured_peer.hostname(), configured_peer.port());
                std::string const configured_canonical_address = configured_peer.canonical_address();
                std::string const port_suffix = (":" + std::to_string(configured_peer.port()));

                bool matches_configured_peer = ((session->peer_address() == configured_target_address) || (session->peer_address() == configured_hostname_address) || (session->peer_address() == configured_canonical_address));
                if (!matches_configured_peer)
                    matches_configured_peer = matches_loopback_endpoint(session->peer_address(), configured_peer.hostname(), target_ip_address, port_suffix);

                if (matches_configured_peer)
                {
                    this->m_session_store.record_reconnect_cooldown(configured_hostname_address, current_time);
                    this->m_session_store.record_reconnect_cooldown(configured_target_address, current_time);
                    this->m_session_store.record_reconnect_cooldown(configured_canonical_address, current_time);
                    break;
                }
            }

            this->m_session_store.erase(websocket_instance);
        }

        if (session_found)
        {
            this->m_transmitter.purge_peer_acknowledgments(websocket_instance, active_child_streams, disconnected_peer_identifier);
            this->m_router.purge_peer_references(websocket_instance, active_child_streams, disconnected_peer_identifier);
        }
    }

    std::string MeshSessionManager::resolve_peer_target_ip(PeerEndpoint const &peer_endpoint)
    {
        auto const iterator = this->m_resolved_peer_addresses.find(peer_endpoint.hostname());
        if (iterator != this->m_resolved_peer_addresses.end())
            return iterator->second;

        if (!peer_endpoint.resolved_ip_address().empty())
            return peer_endpoint.resolved_ip_address();

        try
        {
            std::string const dynamic_resolved_ip_address = utility::resolve_hostname_to_ipv4(peer_endpoint.hostname());
            if (!dynamic_resolved_ip_address.empty())
            {
                this->m_resolved_peer_addresses.insert_or_assign(peer_endpoint.hostname(), dynamic_resolved_ip_address);
                return dynamic_resolved_ip_address;
            }
        }
        catch (std::exception const &)
        {
            // Fall through to configured hostname on resolver failure.
        }

        return peer_endpoint.hostname();
    }

    void MeshSessionManager::connect_to_peer(PeerEndpoint const &peer_endpoint)
    {
        if (peer_endpoint.hostname().empty() || (peer_endpoint.port() == 0))
            return;

        std::string const host_address = this->resolve_peer_target_ip(peer_endpoint);
        uint16_t const port_number = peer_endpoint.port();
        std::string const peer_address = format_peer_address(host_address, port_number);
        std::string const hostname_address = format_peer_address(peer_endpoint.hostname(), port_number);
        std::string const canonical_address = peer_endpoint.canonical_address();
        std::string const port_suffix = (":" + std::to_string(port_number));

        if ((this->m_session_store.find_by_address(peer_address) != nullptr) || (this->m_session_store.find_by_address(hostname_address) != nullptr) || (this->m_session_store.find_by_address(canonical_address) != nullptr))
            return;

        if ((!host_address.empty() && is_loopback_address(host_address)) || (!peer_endpoint.hostname().empty() && is_loopback_address(peer_endpoint.hostname())))
        {
            if (has_matching_loopback_session(this->m_session_store, port_suffix))
                return;
        }

        core::TransportHandle const websocket_instance = this->m_context.reactor().connect(host_address, port_number);
        if (websocket_instance != core::TransportHandle::INVALID)
        {
            std::unique_ptr<PeerSession> session = std::make_unique<PeerSession>(websocket_instance, peer_address, true, this->m_context.configuration().maximum_pending_packets_per_peer(), peer_endpoint.limit(), this->m_context.configuration().reliable_stream_pool_size());
            session->set_drop_observer(this->m_drop_observer);

            bool already_connected = ((this->m_session_store.find_by_address(peer_address) != nullptr) || (this->m_session_store.find_by_address(hostname_address) != nullptr) || (this->m_session_store.find_by_address(canonical_address) != nullptr));
            if (!already_connected && ((!host_address.empty() && is_loopback_address(host_address)) || (!peer_endpoint.hostname().empty() && is_loopback_address(peer_endpoint.hostname()))))
                already_connected = has_matching_loopback_session(this->m_session_store, port_suffix);

            if (already_connected)
            {
                this->m_context.reactor().disconnect(websocket_instance);
                return;
            }

            this->m_session_store.insert(websocket_instance, std::move(session));
        }
        else
        {
            std::chrono::steady_clock::time_point const current_time = this->m_context.now();
            this->m_session_store.record_reconnect_cooldown(peer_address, current_time);
            if (hostname_address != peer_address)
                this->m_session_store.record_reconnect_cooldown(hostname_address, current_time);
        }
    }

    void MeshSessionManager::disconnect_peer(core::TransportHandle const websocket_instance)
    {
        if (websocket_instance == core::TransportHandle::INVALID)
            return;

        PeerSession *const session = this->m_session_store.find(websocket_instance);
        if (session != nullptr)
        {
            for (core::TransportHandle const active_child_stream : session->active_stream_handles())
                if ((active_child_stream != core::TransportHandle::INVALID) && (active_child_stream != websocket_instance))
                    this->m_context.reactor().disconnect(active_child_stream);
        }
        this->m_context.reactor().disconnect(websocket_instance);
    }

    void MeshSessionManager::record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const cooldown_time)
    {
        if (!peer_address.empty())
            this->m_session_store.record_reconnect_cooldown(peer_address, cooldown_time);
    }

    void MeshSessionManager::send_handshake(core::TransportHandle const websocket_instance)
    {
        if (websocket_instance != core::TransportHandle::INVALID)
            this->send_handshake_internal(websocket_instance);
    }

    void MeshSessionManager::send_handshake_internal(core::TransportHandle const websocket_instance)
    {
        if (websocket_instance == core::TransportHandle::INVALID)
            return;

        core::TransportHandle session_websocket_instance = core::TransportHandle::INVALID;
        PeerSession *const target_session = this->m_session_store.resolve_session(websocket_instance, session_websocket_instance);
        if (target_session == nullptr)
            return;

        if (target_session->is_handshake_completed() || target_session->has_pending_handshake())
        {
            target_session->request_write();
            return;
        }

        std::shared_ptr<MessageDescriptor> const descriptor = this->m_context.mesh_core().encode_handshake_frame(this->m_context.configuration().listen_port(), this->m_context.now());
        if (descriptor == nullptr)
            return;

        if (target_session->enqueue_chunk(descriptor, false, 0, this->m_context.now()))
        {
            target_session->set_last_handshake_sent_time(this->m_context.now());
            target_session->request_write();
        }
    }

    void MeshSessionManager::service_peer_reconnections(std::chrono::steady_clock::time_point const current_time)
    {
        std::vector<PeerEndpoint> endpoints_to_reconnect;

        for (PeerEndpoint const &peer_endpoint : this->m_context.configuration().known_peers())
        {
            std::string const target_ip_address = this->resolve_peer_target_ip(peer_endpoint);
            std::string const peer_address = format_peer_address(target_ip_address, peer_endpoint.port());
            std::string const hostname_address = format_peer_address(peer_endpoint.hostname(), peer_endpoint.port());
            std::string const canonical_address = peer_endpoint.canonical_address();
            std::string const port_suffix = (":" + std::to_string(peer_endpoint.port()));

            bool is_connected = ((this->m_session_store.find_by_address(peer_address) != nullptr) || (this->m_session_store.find_by_address(hostname_address) != nullptr) || (this->m_session_store.find_by_address(canonical_address) != nullptr));
            if (!is_connected && ((!peer_endpoint.hostname().empty() && is_loopback_address(peer_endpoint.hostname())) || (!target_ip_address.empty() && is_loopback_address(target_ip_address))))
                is_connected = has_matching_loopback_session(this->m_session_store, port_suffix);

            if (!is_connected)
            {
                bool const cooldown_active = (this->m_session_store.is_reconnect_cooldown_active(peer_address, current_time, RECONNECT_COOLDOWN_DURATION) || this->m_session_store.is_reconnect_cooldown_active(hostname_address, current_time, RECONNECT_COOLDOWN_DURATION) || this->m_session_store.is_reconnect_cooldown_active(canonical_address, current_time, RECONNECT_COOLDOWN_DURATION));
                if (!cooldown_active)
                    endpoints_to_reconnect.push_back(peer_endpoint);
            }
        }

        for (PeerEndpoint const &peer_endpoint : endpoints_to_reconnect)
            this->connect_to_peer(peer_endpoint);
    }

    void MeshSessionManager::service_handshake_retransmissions(std::chrono::steady_clock::time_point const current_time)
    {
        for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
        {
            if ((peer_session != nullptr) && !peer_session->is_handshake_completed() && peer_session->is_outbound())
            {
                if ((current_time - peer_session->last_handshake_sent_time()) >= MINIMUM_HANDSHAKE_RETRANSMIT_INTERVAL)
                    this->send_handshake_internal(peer_session->transport_handle());
            }
        }
    }

    PeerSession *MeshSessionManager::ensure_inbound_session(core::TransportHandle const session_websocket_instance)
    {
        if (session_websocket_instance == core::TransportHandle::INVALID)
            return nullptr;

        PeerSession *const existing_session = this->m_session_store.find(session_websocket_instance);
        if (existing_session != nullptr)
            return existing_session;

        std::string peer_address_string = this->m_context.reactor().peer_address_string(session_websocket_instance);
        if (peer_address_string.rfind("::ffff:", 0) == 0)
            peer_address_string = peer_address_string.substr(IPV4_MAPPED_IPV6_PREFIX_LENGTH);

        std::unique_ptr<PeerSession> new_session = std::make_unique<PeerSession>(session_websocket_instance, peer_address_string, false, this->m_context.configuration().maximum_pending_packets_per_peer(), this->m_context.configuration().unknown_peer_limit(), this->m_context.configuration().reliable_stream_pool_size());
        new_session->set_drop_observer(this->m_drop_observer);
        return this->m_session_store.insert(session_websocket_instance, std::move(new_session));
    }

    bool MeshSessionManager::handle_handshake(core::TransportHandle const websocket_instance, core::TransportHandle const stream_websocket_instance, PeerSession *const session, core::DecodedHandshakeFrame const &handshake_frame)
    {
        if (websocket_instance == core::TransportHandle::INVALID)
            return false;

        if ((session != nullptr) && session->is_handshake_completed())
            return true;

        NodeIdentifier const source_identifier = handshake_frame.source_identifier;
        if (core::is_node_identifier_empty(source_identifier) || (source_identifier == this->m_context.node_identifier_bytes()))
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        std::string ip_address_string = this->m_context.reactor().peer_address_string(websocket_instance);
        if (ip_address_string.rfind("::ffff:", 0) == 0)
            ip_address_string = ip_address_string.substr(IPV4_MAPPED_IPV6_PREFIX_LENGTH);

        uint16_t const remote_listen_port = ((handshake_frame.has_listen_port && (handshake_frame.listen_port > 0U) && (handshake_frame.listen_port <= 65535U)) ? static_cast<uint16_t>(handshake_frame.listen_port) : 0U);
        PeerEndpoint const *const matched_known_peer = find_matching_known_peer(this->m_context.configuration().known_peers(), ip_address_string, remote_listen_port);

        PeerSession *const pre_check_session = ((session != nullptr) ? session : this->m_session_store.find(websocket_instance));
        bool const is_inbound_session = ((pre_check_session == nullptr) || !pre_check_session->is_outbound());
        if (is_inbound_session && (matched_known_peer == nullptr) && !this->m_context.configuration().allow_unknown_peers())
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        core::TransportHandle destroy_target_websocket_instance = core::TransportHandle::INVALID;
        std::vector<core::TransportHandle> destroy_target_child_streams;
        bool abort_incoming_handshake = false;

        core::TransportHandle duplicate_websocket_instance = core::TransportHandle::INVALID;
        for (std::unique_ptr<PeerSession> const &peer_session : this->m_session_store.sessions())
        {
            if ((peer_session == nullptr) || (peer_session->transport_handle() == websocket_instance))
                continue;

            if (peer_session->remote_identifier() == source_identifier)
            {
                duplicate_websocket_instance = peer_session->transport_handle();
                break;
            }

            if (handshake_frame.has_listen_port && (handshake_frame.listen_port > 0U) && (handshake_frame.listen_port <= 65535U))
            {
                uint16_t const incoming_listen_port = static_cast<uint16_t>(handshake_frame.listen_port);
                std::string const port_suffix = (":" + std::to_string(incoming_listen_port));
                std::string const &existing_address = peer_session->peer_address();
                if ((existing_address.size() >= port_suffix.size()) && (existing_address.compare((existing_address.size() - port_suffix.size()), port_suffix.size(), port_suffix) == 0))
                {
                    std::string const host_part = existing_address.substr(0, (existing_address.size() - port_suffix.size()));
                    bool matches_host = ((!host_part.empty() && (host_part == ip_address_string)) || (!host_part.empty() && !ip_address_string.empty() && is_loopback_address(host_part) && is_loopback_address(ip_address_string)));
                    if (!matches_host && !peer_session->is_handshake_completed() && peer_session->is_outbound() && is_unspecified_ip_address(ip_address_string) && !host_part.empty() && is_loopback_address(host_part))
                        matches_host = true;
                    if (!matches_host)
                    {
                        for (PeerEndpoint const &configured_peer : this->m_context.configuration().known_peers())
                        {
                            if ((configured_peer.port() == incoming_listen_port) && ((configured_peer.hostname() == host_part) || (!configured_peer.resolved_ip_address().empty() && (configured_peer.resolved_ip_address() == host_part)) || (configured_peer.canonical_address() == existing_address)))
                            {
                                if ((!configured_peer.resolved_ip_address().empty() && (configured_peer.resolved_ip_address() == ip_address_string)) || (!configured_peer.hostname().empty() && (configured_peer.hostname() == ip_address_string)) || (!configured_peer.hostname().empty() && !ip_address_string.empty() && is_loopback_address(configured_peer.hostname()) && is_loopback_address(ip_address_string)))
                                {
                                    matches_host = true;
                                    break;
                                }
                            }
                        }
                    }

                    if (matches_host)
                    {
                        duplicate_websocket_instance = peer_session->transport_handle();
                        break;
                    }
                }
            }
        }

        if (duplicate_websocket_instance != core::TransportHandle::INVALID)
        {
            PeerSession *const current_session = this->m_session_store.find(websocket_instance);
            PeerSession *const duplicate_session = this->m_session_store.find(duplicate_websocket_instance);
            if (duplicate_session != nullptr)
            {
                bool const current_is_outbound = ((current_session != nullptr) && current_session->is_outbound());
                bool const duplicate_is_outbound = duplicate_session->is_outbound();

                if (current_is_outbound == duplicate_is_outbound)
                {
                    if ((current_session != nullptr) && current_session->peer_address().empty() && !duplicate_session->peer_address().empty())
                        current_session->set_peer_address(duplicate_session->peer_address());
                    destroy_target_websocket_instance = duplicate_websocket_instance;
                    destroy_target_child_streams = duplicate_session->active_stream_handles();
                    abort_incoming_handshake = false;
                }
                else
                {
                    std::string configured_peer_address;
                    if (current_is_outbound && (current_session != nullptr))
                        configured_peer_address = current_session->peer_address();
                    else if (duplicate_is_outbound)
                        configured_peer_address = duplicate_session->peer_address();

                    bool const keep_outbound = (this->m_context.node_identifier_bytes() > source_identifier);
                    bool const current_wins = (current_is_outbound == keep_outbound);

                    if (!current_wins)
                    {
                        if (!configured_peer_address.empty() && !duplicate_is_outbound)
                            duplicate_session->set_peer_address(configured_peer_address);
                        destroy_target_websocket_instance = websocket_instance;
                        if (stream_websocket_instance != core::TransportHandle::INVALID)
                            destroy_target_child_streams.push_back(stream_websocket_instance);
                        if (current_session != nullptr)
                        {
                            for (core::TransportHandle const child_stream : current_session->active_stream_handles())
                                if (std::find(destroy_target_child_streams.begin(), destroy_target_child_streams.end(), child_stream) == destroy_target_child_streams.end())
                                    destroy_target_child_streams.push_back(child_stream);
                        }
                        abort_incoming_handshake = true;
                    }
                    else
                    {
                        if (!configured_peer_address.empty() && !current_is_outbound && (current_session != nullptr))
                            current_session->set_peer_address(configured_peer_address);
                        destroy_target_websocket_instance = duplicate_websocket_instance;
                        destroy_target_child_streams = duplicate_session->active_stream_handles();
                    }
                }
            }
        }

        if (destroy_target_websocket_instance != core::TransportHandle::INVALID)
        {
            this->disconnect_and_destroy_streams(destroy_target_websocket_instance, destroy_target_child_streams);
            if (abort_incoming_handshake)
                return false;
        }

        PeerSession *session_target = this->m_session_store.find(websocket_instance);
        if (session_target == nullptr)
        {
            std::unique_ptr<PeerSession> new_session = std::make_unique<PeerSession>(websocket_instance, ip_address_string, false, this->m_context.configuration().maximum_pending_packets_per_peer(), this->m_context.configuration().unknown_peer_limit(), this->m_context.configuration().reliable_stream_pool_size());
            new_session->set_drop_observer(this->m_drop_observer);
            session_target = this->m_session_store.insert(websocket_instance, std::move(new_session));
            this->send_handshake_internal(websocket_instance);
        }
        else if (!session_target->is_outbound() && !session_target->is_handshake_completed())
        {
            this->send_handshake_internal(websocket_instance);
        }

        if (session_target == nullptr)
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        session_target->set_remote_identifier(source_identifier);

        if (remote_listen_port > 0U)
        {
            std::string const remote_endpoint_address = format_peer_address(ip_address_string, remote_listen_port);

            if (!session_target->is_outbound())
                session_target->set_peer_address(remote_endpoint_address);
        }

        if (matched_known_peer != nullptr)
        {
            session_target->set_limit(matched_known_peer->limit());
            std::string const configured_hostname_address = format_peer_address(matched_known_peer->hostname(), remote_listen_port);
            this->m_session_store.clear_reconnect_cooldown(configured_hostname_address);
            if (!matched_known_peer->resolved_ip_address().empty())
            {
                std::string const configured_ip_endpoint = format_peer_address(matched_known_peer->resolved_ip_address(), remote_listen_port);
                this->m_session_store.clear_reconnect_cooldown(configured_ip_endpoint);
            }
            this->m_session_store.clear_reconnect_cooldown(matched_known_peer->canonical_address());
        }
        else if (!session_target->is_outbound())
        {
            session_target->set_limit(this->m_context.configuration().unknown_peer_limit());
        }

        this->m_session_store.clear_reconnect_cooldown(session_target->peer_address());
        bool const local_shared_memory_available = (this->m_context.configuration().prefer_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && this->m_context.shared_memory_manager()->is_valid() && (this->m_context.shared_memory_signal_channel() != nullptr) && this->m_context.shared_memory_signal_channel()->is_valid());
        if (local_shared_memory_available && this->m_context.shared_memory_signal_channel()->probe_peer_available(source_identifier))
            session_target->set_is_local_shared_memory(true);

        session_target->set_handshake_completed(true);

        if (this->m_context.reactor().is_active_handle(websocket_instance))
            this->m_context.reactor().clear_timeout(websocket_instance);

        this->synchronize_active_sequences(session_target, source_identifier);

        if (!session_target->empty())
            session_target->request_write();

        return true;
    }

    void MeshSessionManager::synchronize_active_sequences(PeerSession *const session, NodeIdentifier const &source_identifier)
    {
        if (session == nullptr)
            return;

        static constexpr std::chrono::seconds MAXIMUM_REPLAY_AGE(30);
        std::chrono::steady_clock::time_point const current_time = this->m_context.now();
        std::vector<ActiveSequenceEntry> const active_entries = this->m_active_sequences.snapshot();

        for (ActiveSequenceEntry const &entry : active_entries)
        {
            if (entry.sequence_number == 0)
                continue;

            NodeIdentifier const &origin_identifier = (!core::is_node_identifier_empty(entry.source_identifier) ? entry.source_identifier : this->m_context.node_identifier_bytes());
            if ((origin_identifier == source_identifier) || session->is_sequence_dropped(origin_identifier, entry.sequence_number))
                continue;

            if ((entry.reliability_mode != ReliabilityMode::RELIABLE) || ((current_time - entry.creation_time) > MAXIMUM_REPLAY_AGE))
                continue;

            if (!MeshRouter::is_subject_allowed_for_peer(*session, entry.subject, true))
                continue;

            if (session->is_local_shared_memory() && entry.has_shared_memory_payload)
            {
                SharedMemoryManager *const shared_memory_manager = this->m_context.shared_memory_manager();
                NodeIdentifier const &target_peer_identifier = (!core::is_node_identifier_empty(session->remote_identifier()) ? session->remote_identifier() : source_identifier);
                if ((shared_memory_manager == nullptr) || core::is_node_identifier_empty(target_peer_identifier) || !shared_memory_manager->add_peer_lease(origin_identifier, entry.sequence_number, target_peer_identifier))
                    continue;

                SharedMemorySignalPacket const packet = SharedMemorySignalChannel::make_notification_packet(this->m_context.node_identifier_bytes(), origin_identifier, entry.sequence_number, entry.shared_memory_offset, static_cast<uint64_t>(entry.payload_length), entry.subject, entry.reliability_mode, static_cast<uint64_t>(entry.origin_timestamp_milliseconds));
                (void)this->m_transmitter.send_shared_memory_signal_to_peer(session, target_peer_identifier, packet);
                continue;
            }

            if (entry.chunks.empty() || !this->m_active_sequences.is_complete(entry.sequence_number))
                continue;

            std::size_t const effective_maximum = MeshRouter::effective_peer_queue_limit(*session, this->m_context.configuration());
            if (session->pending_count() >= effective_maximum)
                break;

            if (entry.chunks.size() > (effective_maximum - session->pending_count()))
            {
                session->record_dropped_sequence(origin_identifier, entry.sequence_number);
                continue;
            }

            (void)session->enqueue_sequence_atomic(entry.chunks, false, 0, current_time);
        }
    }

    void MeshSessionManager::disconnect_and_destroy_streams(core::TransportHandle const primary_websocket_instance, core::TransportHandle const secondary_websocket_instance)
    {
        std::vector<core::TransportHandle> secondary_instances;
        if (secondary_websocket_instance != core::TransportHandle::INVALID)
            secondary_instances.push_back(secondary_websocket_instance);
        this->disconnect_and_destroy_streams(primary_websocket_instance, secondary_instances);
    }

    void MeshSessionManager::disconnect_and_destroy_streams(core::TransportHandle const primary_websocket_instance, std::vector<core::TransportHandle> const &secondary_websocket_instances)
    {
        if (primary_websocket_instance != core::TransportHandle::INVALID)
            this->m_context.reactor().disconnect(primary_websocket_instance);

        for (core::TransportHandle const secondary_websocket_instance : secondary_websocket_instances)
        {
            if ((secondary_websocket_instance != core::TransportHandle::INVALID) && (secondary_websocket_instance != primary_websocket_instance))
            {
                this->m_context.reactor().disconnect(secondary_websocket_instance);
                this->m_connection_host.on_transport_connection_closed(secondary_websocket_instance);
            }
        }

        if (primary_websocket_instance != core::TransportHandle::INVALID)
            this->m_connection_host.on_transport_connection_closed(primary_websocket_instance);
    }

    PeerTable &MeshSessionManager::session_store() noexcept
    {
        return this->m_session_store;
    }

    PeerTable const &MeshSessionManager::session_store() const noexcept
    {
        return this->m_session_store;
    }
} // namespace sss::communication
