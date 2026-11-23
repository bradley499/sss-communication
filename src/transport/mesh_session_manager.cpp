#include "transport/mesh_session_manager.hpp"

#include "utility/network_address_resolver.hpp"
#include "utility/node_identifier_utility.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include "communication.pb.h"

#include <libwebsockets.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <utility>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Buffer capacity in bytes for formatted peer IPv4 or IPv6 address strings.
         */
        constexpr std::size_t PEER_STRING_BUFFER_SIZE = 128;

        /**
         * @brief Zero-copy leading pre-padding bytes required by libwebsockets ahead of payload data.
         */
        constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = LWS_PRE;

        /**
         * @brief Character length of the "::ffff:" IPv4-mapped IPv6 address prefix.
         */
        constexpr std::size_t IPV4_MAPPED_IPV6_PREFIX_LENGTH = 7;

        /**
         * @brief Check whether an address represents a loopback or local binding address.
         * @param address Hostname, IP string, or bracketed IPv6 string.
         * @returns True if address represents loopback or local binding.
         */
        bool is_loopback_address(std::string_view const address) noexcept
        {
            if (address.empty() || (address == "127.0.0.1") || (address == "localhost") || (address == "::1") || (address == "[::1]") || (address == "0.0.0.0") || (address == "::") || (address == "[::]"))
                return true;

            if ((address.size() >= 2) && (address.front() == '[') && (address.back() == ']'))
            {
                std::string_view const unbracketed = address.substr(1, (address.size() - 2));
                return ((unbracketed == "::1") || (unbracketed == "::"));
            }

            return false;
        }

        /**
         * @brief Format host address and port number into standard RFC 3986 notation.
         * @param host Hostname or IP address.
         * @param port Port number.
         * @returns Formatted address string with brackets for IPv6 if necessary.
         */
        std::string format_peer_address(std::string const &host, uint16_t const port)
        {
            if ((host.find(':') != std::string::npos) && ((host.front() != '[') || (host.back() != ']')))
                return ("[" + host + "]:" + std::to_string(port));
            return (host + ":" + std::to_string(port));
        }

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
         * @brief Check whether any active session matches the target port on a loopback interface.
         * @param session_store Session store to inspect.
         * @param port_suffix Port string formatted with leading colon.
         * @returns True if a matching loopback peer session exists.
         */
        bool has_matching_loopback_session(PeerSessionStore const &session_store, std::string const &port_suffix) noexcept
        {
            for (auto const &[connection_instance, session] : session_store.sessions())
                if (session && matches_loopback_endpoint(session->peer_address(), "127.0.0.1", "127.0.0.1", port_suffix))
                    return true;
            return false;
        }
    } // namespace

    MeshSessionManager::MeshSessionManager(SharedTransportContext &context, NetworkReactor &reactor, std::shared_ptr<MessageDescriptorPool> descriptor_pool)
        : m_context(context),
          m_reactor(reactor),
          m_descriptor_pool(std::move(descriptor_pool)),
          m_session_store(),
          m_resolved_peer_addresses()
    {
        this->m_session_store.set_parent_session_resolver(
            [this](struct lws *const websocket_instance) -> struct lws *
            {
                return (((websocket_instance != nullptr) && this->m_reactor.is_active_handle(websocket_instance)) ? lws_wt_get_session_wsi(websocket_instance) : nullptr);
            });

        this->m_session_store.set_write_notifier(
            [this](struct lws *const websocket_instance)
            {
                if (websocket_instance != nullptr)
                    this->m_reactor.request_write(websocket_instance);
            });

        this->m_session_store.set_stream_pause_controller(
            [this](struct lws *const websocket_instance, bool const paused)
            {
                if (websocket_instance != nullptr)
                    (paused ? this->m_reactor.pause_stream(websocket_instance) : this->m_reactor.resume_stream(websocket_instance));
            });

        this->m_session_store.set_stream_disconnect_controller(
            [this](struct lws *const websocket_instance)
            {
                if (websocket_instance != nullptr)
                    this->m_reactor.disconnect(websocket_instance);
            });
    }

    void MeshSessionManager::on_connection_established(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());

        PeerSession *existing_session = this->m_session_store.find_locked(websocket_instance);

        if (this->m_reactor.is_active_handle(websocket_instance))
        {
            struct lws *parent_instance = lws_wt_get_session_wsi(websocket_instance);
            if ((parent_instance != nullptr) && (parent_instance != websocket_instance))
                return;
        }

        if (existing_session == nullptr)
        {
            char peer_name[PEER_STRING_BUFFER_SIZE] = {0};
            if (this->m_reactor.is_active_handle(websocket_instance))
                lws_get_peer_simple(websocket_instance, peer_name, sizeof(peer_name));
            std::string peer_address_string = peer_name;
            if (peer_address_string.rfind("::ffff:", 0) == 0)
                peer_address_string = peer_address_string.substr(IPV4_MAPPED_IPV6_PREFIX_LENGTH);
            auto session = std::make_unique<PeerSession>(websocket_instance, peer_address_string, false, this->m_context.configuration().maximum_pending_packets_per_peer(), PeerLimit{}, this->m_context.configuration().reliable_stream_pool_size());
            this->m_session_store.insert_locked(websocket_instance, std::move(session));
        }

        PeerSession *session_target = this->m_session_store.find_locked(websocket_instance);
        if ((session_target != nullptr) && this->m_reactor.is_active_handle(websocket_instance))
            lws_set_timeout(websocket_instance, PENDING_TIMEOUT_USER_OK, static_cast<int>(this->m_context.configuration().handshake_timeout_seconds()));

        this->send_handshake_locked(websocket_instance);
        this->m_reactor.request_write(websocket_instance);
    }

    void MeshSessionManager::on_connection_destroyed(struct lws *websocket_instance, DisconnectNotification const &disconnect_notification)
    {
        if (websocket_instance == nullptr)
            return;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());

        for (auto const &[session_key, peer_session] : this->m_session_store.sessions())
            if (peer_session)
                peer_session->nullify_stream_references(websocket_instance);

        NodeIdentifier disconnected_peer_identifier{};
        bool session_found = false;

        PeerSession *session = this->m_session_store.find_locked(websocket_instance);
        if (session != nullptr)
        {
            session_found = true;
            for (struct lws *const active_child_stream : session->active_stream_handles())
                if ((active_child_stream != nullptr) && (active_child_stream != websocket_instance))
                    this->m_reactor.disconnect(active_child_stream);
            if (session->is_handshake_completed())
                disconnected_peer_identifier = session->remote_identifier();
            if ((this->m_context.shared_memory_manager() != nullptr) && !is_node_identifier_empty(disconnected_peer_identifier))
                this->m_context.shared_memory_manager()->release_peer_leases(disconnected_peer_identifier);
            this->m_session_store.record_reconnect_cooldown_locked(session->peer_address(), this->m_context.now());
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
                    this->m_session_store.record_reconnect_cooldown_locked(configured_hostname_address, this->m_context.now());
                    this->m_session_store.record_reconnect_cooldown_locked(configured_target_address, this->m_context.now());
                    this->m_session_store.record_reconnect_cooldown_locked(configured_canonical_address, this->m_context.now());
                    break;
                }
            }
            this->m_session_store.erase_locked(websocket_instance);
        }

        if (session_found && disconnect_notification)
            disconnect_notification(websocket_instance, disconnected_peer_identifier);
    }

    std::string MeshSessionManager::resolve_peer_target_ip(PeerEndpoint const &peer_endpoint)
    {
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            auto const iterator = this->m_resolved_peer_addresses.find(peer_endpoint.hostname());
            if (iterator != this->m_resolved_peer_addresses.end())
                return iterator->second;
        }

        if (!peer_endpoint.resolved_ip_address().empty())
            return peer_endpoint.resolved_ip_address();

        try
        {
            std::string const dynamic_resolved_ip_address = utility::resolve_hostname_to_ipv4(peer_endpoint.hostname());
            if (!dynamic_resolved_ip_address.empty())
            {
                std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
                this->m_resolved_peer_addresses[peer_endpoint.hostname()] = dynamic_resolved_ip_address;
                return dynamic_resolved_ip_address;
            }
        }
        catch (std::exception const &)
        {
            // Fall through to lookup map or endpoint default.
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

        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            if ((this->m_session_store.find_by_address_locked(peer_address) != nullptr) || (this->m_session_store.find_by_address_locked(hostname_address) != nullptr) || (this->m_session_store.find_by_address_locked(canonical_address) != nullptr))
                return;

            if ((!host_address.empty() && is_loopback_address(host_address)) || (!peer_endpoint.hostname().empty() && is_loopback_address(peer_endpoint.hostname())))
            {
                if (has_matching_loopback_session(this->m_session_store, port_suffix))
                    return;
            }
        }

        struct lws *websocket_instance = this->m_reactor.connect(host_address, port_number);
        if (websocket_instance != nullptr)
        {
            auto session = std::make_unique<PeerSession>(websocket_instance, peer_address, true, this->m_context.configuration().maximum_pending_packets_per_peer(), peer_endpoint.limit(), this->m_context.configuration().reliable_stream_pool_size());

            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            bool already_connected = ((this->m_session_store.find_by_address_locked(peer_address) != nullptr) || (this->m_session_store.find_by_address_locked(hostname_address) != nullptr) || (this->m_session_store.find_by_address_locked(canonical_address) != nullptr));

            if (!already_connected && ((!host_address.empty() && is_loopback_address(host_address)) || (!peer_endpoint.hostname().empty() && is_loopback_address(peer_endpoint.hostname()))))
                already_connected = has_matching_loopback_session(this->m_session_store, port_suffix);

            if (already_connected)
            {
                this->m_reactor.disconnect(websocket_instance);
                return;
            }

            this->m_session_store.insert_locked(websocket_instance, std::move(session));
        }
        else
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            this->m_session_store.record_reconnect_cooldown_locked(peer_address, this->m_context.now());
            if (hostname_address != peer_address)
                this->m_session_store.record_reconnect_cooldown_locked(hostname_address, this->m_context.now());
        }
    }

    void MeshSessionManager::disconnect_peer(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        PeerSession *session = this->m_session_store.find_locked(websocket_instance);
        if (session != nullptr)
        {
            for (struct lws *const active_child_stream : session->active_stream_handles())
                if ((active_child_stream != nullptr) && (active_child_stream != websocket_instance))
                    this->m_reactor.disconnect(active_child_stream);
        }
        this->m_reactor.disconnect(websocket_instance);
    }

    void MeshSessionManager::record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const cooldown_time)
    {
        if (peer_address.empty())
            return;

        this->m_session_store.record_reconnect_cooldown(peer_address, cooldown_time);
    }

    void MeshSessionManager::send_handshake(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        this->send_handshake_locked(websocket_instance);
    }

    void MeshSessionManager::send_handshake_locked(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        struct lws *session_websocket_instance = nullptr;
        PeerSession *target_session = this->m_session_store.resolve_session_locked(websocket_instance, session_websocket_instance);
        if (target_session == nullptr)
            return;

        if (target_session->is_handshake_completed() || target_session->has_pending_handshake())
        {
            target_session->request_write();
            return;
        }

        proto::MeshFrame frame;
        frame.set_mode(proto::ReliabilityMode::RELIABLE);
        frame.set_source_universally_unique_identifier(this->m_context.node_identifier_bytes().data(), this->m_context.node_identifier_bytes().size());

        auto *handshake = frame.mutable_handshake();
        handshake->set_protocol_version(proto::PROTOCOL_VERSION_1);
        handshake->set_listen_port(this->m_context.configuration().listen_port());
        handshake->set_prefer_shared_memory(this->m_context.configuration().prefer_shared_memory());
        handshake->set_machine_boot_identifier(this->m_context.machine_boot_identifier().data(), this->m_context.machine_boot_identifier().size());

        std::size_t const protobuf_size = frame.ByteSizeLong();
        std::size_t const varint_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
        std::size_t const total_wire_length = (varint_length + protobuf_size);

        SlotDescriptor slot = this->m_context.arena().acquire_slot(total_wire_length + LIBWEBSOCKETS_PRE_PADDING);
        if (!slot.is_valid() || (this->m_descriptor_pool == nullptr))
            return;

        uint8_t *slot_buffer = slot.buffer_pointer();
        uint8_t *wire_destination = (slot_buffer + LIBWEBSOCKETS_PRE_PADDING);
        variable_length_integer_codec::encode_uint32(wire_destination, static_cast<uint32_t>(protobuf_size));

        uint8_t *protobuf_destination = (wire_destination + varint_length);
        frame.SerializeToArray(protobuf_destination, static_cast<int>(protobuf_size));

        auto descriptor = this->m_descriptor_pool->acquire_descriptor(std::move(slot), nullptr, LIBWEBSOCKETS_PRE_PADDING, total_wire_length, varint_length, protobuf_size, 0, 0, 1, ReliabilityMode::RELIABLE, this->m_context.now(), false, "", this->m_context.node_identifier_bytes());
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
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            for (auto const &peer_endpoint : this->m_context.configuration().known_peers())
            {
                std::string const target_ip_address = this->resolve_peer_target_ip(peer_endpoint);
                std::string const peer_address = format_peer_address(target_ip_address, peer_endpoint.port());
                std::string const hostname_address = format_peer_address(peer_endpoint.hostname(), peer_endpoint.port());
                std::string const canonical_address = peer_endpoint.canonical_address();
                std::string const port_suffix = (":" + std::to_string(peer_endpoint.port()));

                bool is_connected = ((this->m_session_store.find_by_address_locked(peer_address) != nullptr) || (this->m_session_store.find_by_address_locked(hostname_address) != nullptr) || (this->m_session_store.find_by_address_locked(canonical_address) != nullptr));

                if (!is_connected && ((!peer_endpoint.hostname().empty() && is_loopback_address(peer_endpoint.hostname())) || (!target_ip_address.empty() && is_loopback_address(target_ip_address))))
                    is_connected = has_matching_loopback_session(this->m_session_store, port_suffix);

                if (!is_connected)
                {
                    bool const cooldown_active = (this->m_session_store.is_reconnect_cooldown_active_locked(peer_address, current_time, std::chrono::milliseconds(3000)) || this->m_session_store.is_reconnect_cooldown_active_locked(hostname_address, current_time, std::chrono::milliseconds(3000)) || this->m_session_store.is_reconnect_cooldown_active_locked(canonical_address, current_time, std::chrono::milliseconds(3000)));

                    if (!cooldown_active)
                        endpoints_to_reconnect.push_back(peer_endpoint);
                }
            }
        }

        for (auto const &peer_endpoint : endpoints_to_reconnect)
            this->connect_to_peer(peer_endpoint);
    }

    void MeshSessionManager::service_handshake_retransmissions(std::chrono::steady_clock::time_point const current_time)
    {
        constexpr std::chrono::milliseconds MINIMUM_RETRANSMISSION_INTERVAL(500);
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        for (auto const &[connection_websocket_instance, peer_session] : this->m_session_store.sessions())
        {
            if (peer_session && !peer_session->is_handshake_completed() && peer_session->is_outbound())
            {
                if ((current_time - peer_session->last_handshake_sent_time()) >= MINIMUM_RETRANSMISSION_INTERVAL)
                    this->send_handshake_locked(connection_websocket_instance);
            }
        }
    }

    void MeshSessionManager::attach_session_drop_callback(PeerSession *session, SequenceDropNotification const &drop_notification)
    {
        if ((session != nullptr) && drop_notification)
            session->set_sequence_drop_callback(drop_notification);
    }

    PeerSessionStore &MeshSessionManager::session_store() noexcept
    {
        return this->m_session_store;
    }

    PeerSessionStore const &MeshSessionManager::session_store() const noexcept
    {
        return this->m_session_store;
    }
} // namespace sss::communication
