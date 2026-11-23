#include "messaging/peer_handshake_coordinator.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <string>
#include <utility>

#include <libwebsockets.h>

#include "memory/shared_memory_manager.hpp"
#include "utility/node_identifier_utility.hpp"

namespace
{
    /**
     * @brief Buffer capacity in bytes for formatted peer IPv4 or IPv6 address strings.
     */
    constexpr std::size_t PEER_STRING_BUFFER_SIZE = 128;

    /**
     * @brief Character length of the "::ffff:" IPv4-mapped IPv6 address prefix.
     */
    constexpr std::size_t IPV4_MAPPED_IPV6_PREFIX_LENGTH = 7;

    /**
     * @brief Maximum permitted wire byte length for a peer handshake frame.
     */
    constexpr std::size_t MAXIMUM_HANDSHAKE_BYTES = 1024;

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
} // namespace

namespace sss::communication
{
    PeerHandshakeCoordinator::PeerHandshakeCoordinator(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, CentralRegistry &central_registry, HandshakeCallback send_handshake_callback, ConnectionDestroyCallback connection_destroy_callback, DropCallbackAttachment attach_drop_callback, SubjectLookupCallback lookup_subject_callback)
        : m_context(context),
          m_reactor(reactor),
          m_session_store(session_store),
          m_central_registry(central_registry),
          m_send_handshake_callback(std::move(send_handshake_callback)),
          m_connection_destroy_callback(std::move(connection_destroy_callback)),
          m_attach_drop_callback(std::move(attach_drop_callback)),
          m_lookup_subject_callback(std::move(lookup_subject_callback))
    {
    }

    bool PeerHandshakeCoordinator::handle_handshake(struct lws *websocket_instance, struct lws *stream_websocket_instance, PeerSession *session, NodeIdentifier const &source_identifier, proto::MeshFrame const &mesh_frame, std::size_t const wire_bytes_length)
    {
        if (websocket_instance == nullptr)
            return false;

        if ((session != nullptr) && session->is_handshake_completed())
            return true;

        if ((wire_bytes_length > MAXIMUM_HANDSHAKE_BYTES) || is_node_identifier_empty(source_identifier) || (source_identifier == this->m_context.node_identifier_bytes()))
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        if (!mesh_frame.has_handshake() || (mesh_frame.handshake().protocol_version() != proto::PROTOCOL_VERSION_1))
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        char peer_ip_address_buffer[PEER_STRING_BUFFER_SIZE] = {0};
        if (this->m_reactor.is_active_handle(websocket_instance))
            lws_get_peer_simple(websocket_instance, peer_ip_address_buffer, sizeof(peer_ip_address_buffer));
        std::string ip_address_string = peer_ip_address_buffer;
        if (ip_address_string.rfind("::ffff:", 0) == 0)
            ip_address_string = ip_address_string.substr(IPV4_MAPPED_IPV6_PREFIX_LENGTH);

        // Check for duplicate connection or handshake collision
        struct lws *destroy_target_websocket_instance = nullptr;
        std::vector<struct lws *> destroy_target_child_streams;
        bool abort_incoming_handshake = false;
        {
            std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
            struct lws *duplicate_websocket_instance = nullptr;
            for (auto const &[existing_websocket_instance, existing_session] : this->m_session_store.sessions())
            {
                if ((existing_websocket_instance != websocket_instance) && existing_session)
                {
                    if (existing_session->remote_identifier() == source_identifier)
                    {
                        duplicate_websocket_instance = existing_websocket_instance;
                        break;
                    }
                    if (mesh_frame.has_handshake() && mesh_frame.handshake().has_listen_port() && (mesh_frame.handshake().listen_port() > 0) && (mesh_frame.handshake().listen_port() <= 65535))
                    {
                        uint16_t const incoming_listen_port = static_cast<uint16_t>(mesh_frame.handshake().listen_port());
                        std::string const port_suffix = (":" + std::to_string(incoming_listen_port));
                        std::string const &existing_address = existing_session->peer_address();
                        if ((existing_address.size() >= port_suffix.size()) && (existing_address.compare((existing_address.size() - port_suffix.size()), port_suffix.size(), port_suffix) == 0))
                        {
                            std::string const host_part = existing_address.substr(0, (existing_address.size() - port_suffix.size()));
                            bool matches_host = ((!host_part.empty() && (host_part == ip_address_string)) || (!host_part.empty() && !ip_address_string.empty() && is_loopback_address(host_part) && is_loopback_address(ip_address_string)));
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
                                duplicate_websocket_instance = existing_websocket_instance;
                                break;
                            }
                        }
                    }
                }
            }

            if (duplicate_websocket_instance != nullptr)
            {
                PeerSession *const current_session = this->m_session_store.find_locked(websocket_instance);
                PeerSession *const duplicate_session = this->m_session_store.find_locked(duplicate_websocket_instance);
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
                        // Simultaneous connection collision: keep the outbound socket owned by the lexically larger UUID and close the mirror handle.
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
                            if (stream_websocket_instance != nullptr)
                                destroy_target_child_streams.push_back(stream_websocket_instance);
                            if (current_session != nullptr)
                            {
                                for (struct lws *const child_stream : current_session->active_stream_handles())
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
        }

        if (destroy_target_websocket_instance != nullptr)
        {
            this->disconnect_and_destroy_streams(destroy_target_websocket_instance, destroy_target_child_streams);
            if (abort_incoming_handshake)
                return false;
        }

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());

        PeerSession *session_target = this->m_session_store.find_locked(websocket_instance);
        if (session_target == nullptr)
        {
            auto new_session = std::make_unique<PeerSession>(websocket_instance, ip_address_string, false, this->m_context.configuration().maximum_pending_packets_per_peer(), PeerLimit{}, this->m_context.configuration().reliable_stream_pool_size());
            if (this->m_attach_drop_callback)
                this->m_attach_drop_callback(new_session.get());
            session_target = this->m_session_store.insert_locked(websocket_instance, std::move(new_session));
            if (this->m_send_handshake_callback)
                this->m_send_handshake_callback(websocket_instance);
        }
        else if (!session_target->is_outbound() && !session_target->is_handshake_completed())
        {
            if (this->m_send_handshake_callback)
                this->m_send_handshake_callback(websocket_instance);
        }

        if (session_target == nullptr)
        {
            this->disconnect_and_destroy_streams(websocket_instance, stream_websocket_instance);
            return false;
        }

        session_target->set_remote_identifier(source_identifier);

        if (mesh_frame.has_handshake() && mesh_frame.handshake().has_listen_port() && (mesh_frame.handshake().listen_port() > 0) && (mesh_frame.handshake().listen_port() <= 65535))
        {
            uint16_t const remote_listen_port = static_cast<uint16_t>(mesh_frame.handshake().listen_port());
            std::string const remote_endpoint_address = format_peer_address(ip_address_string, remote_listen_port);

            if (!session_target->is_outbound())
                session_target->set_peer_address(remote_endpoint_address);

            for (PeerEndpoint const &configured_peer : this->m_context.configuration().known_peers())
            {
                if (configured_peer.port() == remote_listen_port)
                {
                    std::string const &configured_ip_address = configured_peer.resolved_ip_address();
                    std::string const &configured_hostname = configured_peer.hostname();

                    bool const matches = ((!configured_ip_address.empty() && (configured_ip_address == ip_address_string)) || (!configured_hostname.empty() && (configured_hostname == ip_address_string)) || (!ip_address_string.empty() && (configured_peer.canonical_address() == remote_endpoint_address)) || (!ip_address_string.empty() && ((!configured_ip_address.empty() && is_loopback_address(configured_ip_address)) || (!configured_hostname.empty() && is_loopback_address(configured_hostname))) && is_loopback_address(ip_address_string)));

                    if (matches)
                    {
                        session_target->set_limit(configured_peer.limit());
                        std::string const configured_hostname_address = format_peer_address(configured_peer.hostname(), remote_listen_port);
                        this->m_session_store.clear_reconnect_cooldown_locked(configured_hostname_address);
                        if (!configured_peer.resolved_ip_address().empty())
                        {
                            std::string const configured_ip_endpoint = format_peer_address(configured_peer.resolved_ip_address(), remote_listen_port);
                            this->m_session_store.clear_reconnect_cooldown_locked(configured_ip_endpoint);
                        }
                        this->m_session_store.clear_reconnect_cooldown_locked(configured_peer.canonical_address());
                        break;
                    }
                }
            }
        }

        // Enable zero-copy shared memory transport only when both nodes opt in and report the same Linux kernel boot_id.
        this->m_session_store.clear_reconnect_cooldown_locked(session_target->peer_address());
        bool const local_shared_memory_available = (this->m_context.configuration().prefer_shared_memory() && (this->m_context.shared_memory_manager() != nullptr) && this->m_context.shared_memory_manager()->is_valid() && !is_node_identifier_empty(this->m_context.machine_boot_identifier()));
        if (local_shared_memory_available && mesh_frame.handshake().has_prefer_shared_memory() && mesh_frame.handshake().prefer_shared_memory() && mesh_frame.handshake().has_machine_boot_identifier())
        {
            std::string const &peer_boot_identifier = mesh_frame.handshake().machine_boot_identifier();
            if ((peer_boot_identifier.size() == this->m_context.machine_boot_identifier().size()) && (std::memcmp(peer_boot_identifier.data(), this->m_context.machine_boot_identifier().data(), this->m_context.machine_boot_identifier().size()) == 0))
                session_target->set_is_local_shared_memory(true);
        }

        session_target->set_handshake_completed(true);

        if (this->m_reactor.is_active_handle(websocket_instance))
            lws_set_timeout(websocket_instance, NO_PENDING_TIMEOUT, 0);

        this->synchronize_active_sequences(session_target, source_identifier);

        if (!session_target->empty())
            session_target->request_write();

        return true;
    }

    void PeerHandshakeCoordinator::synchronize_active_sequences(PeerSession *session, NodeIdentifier const &source_identifier)
    {
        if ((session == nullptr) || is_node_identifier_empty(source_identifier))
            return;

        auto const current_time = this->m_context.now();
        constexpr std::chrono::milliseconds MAXIMUM_REPLAY_AGE(5000);

        // Replay recent complete reliable sequences to a newly connected peer while skipping its own, dropped, expired, or filtered sequences.
        for (uint64_t const active_sequence : this->m_central_registry.active_sequence_numbers())
        {
            if (this->m_central_registry.is_full_message(active_sequence))
            {
                auto const sequence_chunks = this->m_central_registry.get_sequence_chunks(active_sequence);
                if (sequence_chunks.empty())
                    continue;

                auto const &first_chunk = sequence_chunks.front();
                if (first_chunk->source_node_identifier() == source_identifier)
                    continue;

                if (session->is_sequence_dropped(first_chunk->source_node_identifier(), active_sequence))
                    continue;

                if (first_chunk->reliability_mode() != ReliabilityMode::RELIABLE)
                    continue;

                if ((current_time - first_chunk->creation_time()) > MAXIMUM_REPLAY_AGE)
                    continue;

                std::string message_subject = first_chunk->subject();
                if (message_subject.empty() && this->m_lookup_subject_callback)
                {
                    auto const optional_subject = this->m_lookup_subject_callback(active_sequence);
                    if (optional_subject.has_value())
                        message_subject = optional_subject.value();
                }

                if (!message_subject.empty())
                {
                    if (!session->limit().outgoing.is_allowed(message_subject))
                        continue;
                }
                else if (session->limit().outgoing.has_restrictions())
                {
                    continue;
                }

                std::size_t effective_chunks_count = 0;
                for (auto const &chunk_descriptor : sequence_chunks)
                {
                    if ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY) && (!session->is_local_shared_memory() || (this->m_context.shared_memory_manager() == nullptr)))
                        continue;
                    if ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::REMOTE_ONLY) && session->is_local_shared_memory())
                        continue;
                    ++effective_chunks_count;
                }

                if (effective_chunks_count == 0)
                    continue;

                std::size_t const session_capacity = session->maximum_pending_frames();
                uint32_t const configured_maximum = this->m_context.configuration().maximum_pending_packets_per_peer();
                std::size_t const effective_maximum = ((session_capacity < static_cast<std::size_t>(configured_maximum)) ? session_capacity : static_cast<std::size_t>(configured_maximum));

                if (session->pending_count() >= effective_maximum)
                    break;

                if (effective_chunks_count > (effective_maximum - session->pending_count()))
                {
                    session->record_dropped_sequence(first_chunk->source_node_identifier(), active_sequence);
                    continue;
                }

                // Register shared memory peer leases before enqueueing so any lease or enqueue failure rolls back cleanly without orphan leases.
                bool can_enqueue_sequence = true;
                std::vector<std::pair<NodeIdentifier, uint64_t>> added_leases;
                if (session->is_local_shared_memory())
                {
                    for (auto const &chunk_descriptor : sequence_chunks)
                    {
                        bool const is_shared_memory_descriptor = ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY) || ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::ALL) && (sequence_chunks.size() == 1) && (this->m_context.shared_memory_manager() != nullptr) && this->m_context.shared_memory_manager()->has_active_lease(chunk_descriptor->source_node_identifier(), active_sequence)));
                        if (is_shared_memory_descriptor)
                        {
                            NodeIdentifier const &target_peer_identifier = (!is_node_identifier_empty(session->remote_identifier()) ? session->remote_identifier() : source_identifier);
                            if ((this->m_context.shared_memory_manager() == nullptr) || !this->m_context.shared_memory_manager()->add_peer_lease(chunk_descriptor->source_node_identifier(), active_sequence, target_peer_identifier))
                            {
                                can_enqueue_sequence = false;
                                break;
                            }
                            added_leases.emplace_back(chunk_descriptor->source_node_identifier(), active_sequence);
                        }
                    }
                }
                if (!can_enqueue_sequence)
                {
                    if (this->m_context.shared_memory_manager() != nullptr)
                    {
                        NodeIdentifier const &target_peer_identifier = (!is_node_identifier_empty(session->remote_identifier()) ? session->remote_identifier() : source_identifier);
                        for (auto const &lease_pair : added_leases)
                            this->m_context.shared_memory_manager()->acknowledge_payload(lease_pair.first, lease_pair.second, target_peer_identifier);
                    }
                    continue;
                }

                bool all_chunks_enqueued = true;
                for (auto const &chunk_descriptor : sequence_chunks)
                {
                    if ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY) && !session->is_local_shared_memory())
                        continue;
                    if ((chunk_descriptor->target_filter() == MessageDescriptor::TargetFilter::REMOTE_ONLY) && session->is_local_shared_memory())
                        continue;
                    bool const enqueued = session->enqueue_chunk(chunk_descriptor, false, 0, current_time);
                    if (!enqueued)
                    {
                        all_chunks_enqueued = false;
                        if (session->is_local_shared_memory() && !added_leases.empty())
                        {
                            if (this->m_context.shared_memory_manager() != nullptr)
                            {
                                NodeIdentifier const &target_peer_identifier = (!is_node_identifier_empty(session->remote_identifier()) ? session->remote_identifier() : source_identifier);
                                for (auto const &lease_pair : added_leases)
                                    this->m_context.shared_memory_manager()->acknowledge_payload(lease_pair.first, lease_pair.second, target_peer_identifier);
                            }
                        }
                        break;
                    }
                }
                if (!all_chunks_enqueued)
                {
                    while (session->pop_chunk_for_sequence(active_sequence, first_chunk->source_node_identifier()) != nullptr)
                    {
                    }
                    session->record_dropped_sequence(first_chunk->source_node_identifier(), active_sequence);
                }
            }
        }
    }

    void PeerHandshakeCoordinator::disconnect_and_destroy_streams(struct lws *primary_websocket_instance, struct lws *secondary_websocket_instance)
    {
        std::vector<struct lws *> secondary_instances;
        if (secondary_websocket_instance != nullptr)
            secondary_instances.push_back(secondary_websocket_instance);
        this->disconnect_and_destroy_streams(primary_websocket_instance, secondary_instances);
    }

    void PeerHandshakeCoordinator::disconnect_and_destroy_streams(struct lws *primary_websocket_instance, std::vector<struct lws *> const &secondary_websocket_instances)
    {
        if (primary_websocket_instance != nullptr)
            this->m_reactor.disconnect(primary_websocket_instance);
        for (struct lws *const secondary_websocket_instance : secondary_websocket_instances)
        {
            if ((secondary_websocket_instance != nullptr) && (secondary_websocket_instance != primary_websocket_instance))
            {
                this->m_reactor.disconnect(secondary_websocket_instance);
                if (this->m_connection_destroy_callback)
                    this->m_connection_destroy_callback(secondary_websocket_instance);
            }
        }
        if ((primary_websocket_instance != nullptr) && this->m_connection_destroy_callback)
            this->m_connection_destroy_callback(primary_websocket_instance);
    }
} // namespace sss::communication
