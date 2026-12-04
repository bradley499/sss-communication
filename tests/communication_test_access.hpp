#pragma once

#include "core/mesh_core_test_access.hpp"
#include "runtime/communication_manager.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace sss::communication
{
    /**
     * @brief RAII guard owning a temporary raw core buffer lease for testing arena pressure scenarios.
     */
    class ScopedTestBufferLease
    {
    public:
        /**
         * @brief Construct an empty released lease guard.
         */
        ScopedTestBufferLease() noexcept = default;

        /**
         * @brief Construct a lease guard bound to NativeMeshCore.
         * @param mesh_core Owning synchronized mesh core pointer.
         * @param buffer_lease Leased buffer returned by MeshCore::acquire_buffer.
         */
        explicit ScopedTestBufferLease(NativeMeshCore *const mesh_core, core::LeasedBuffer &&buffer_lease) noexcept
            : m_mesh_core(mesh_core),
              m_lease(std::move(buffer_lease))
        {
        }

        /**
         * @brief Move constructor transferring lease ownership.
         * @param other Source guard to move from.
         */
        ScopedTestBufferLease(ScopedTestBufferLease &&other) noexcept
            : m_mesh_core(other.m_mesh_core),
              m_lease(std::move(other.m_lease))
        {
            other.m_mesh_core = nullptr;
            other.m_lease.data = nullptr;
            other.m_lease.capacity = 0U;
            other.m_lease.token = core::INVALID_BUFFER_TOKEN;
        }

        /**
         * @brief Move assignment transferring lease ownership.
         * @param other Source guard to move from.
         * @returns Reference to this guard.
         */
        ScopedTestBufferLease &operator=(ScopedTestBufferLease &&other) noexcept
        {
            if (this != &other)
            {
                this->reset();
                this->m_mesh_core = other.m_mesh_core;
                this->m_lease = std::move(other.m_lease);
                other.m_mesh_core = nullptr;
                other.m_lease.data = nullptr;
                other.m_lease.capacity = 0U;
                other.m_lease.token = core::INVALID_BUFFER_TOKEN;
            }
            return *this;
        }

        ScopedTestBufferLease(ScopedTestBufferLease const &) = delete;
        ScopedTestBufferLease &operator=(ScopedTestBufferLease const &) = delete;

        /**
         * @brief Release any held lease back to NativeMeshCore.
         */
        ~ScopedTestBufferLease()
        {
            this->reset();
        }

        /**
         * @brief Check whether this guard holds a valid leased buffer.
         * @returns True if holding an active lease.
         */
        [[nodiscard]] bool is_valid() const noexcept
        {
            return (this->m_lease.data != nullptr);
        }

        /**
         * @brief Get mutable pointer to leased buffer bytes.
         * @returns Buffer pointer, or nullptr if invalid.
         */
        [[nodiscard]] uint8_t *data() const noexcept
        {
            return this->m_lease.data;
        }

        /**
         * @brief Release held core buffer lease immediately.
         */
        void reset() noexcept
        {
            if ((this->m_mesh_core != nullptr) && (this->m_lease.token != core::INVALID_BUFFER_TOKEN))
                (void)this->m_mesh_core->core().release_buffer(this->m_lease.token);
            this->m_lease = core::LeasedBuffer{};
            this->m_mesh_core = nullptr;
        }

    private:
        /**
         * @brief Non-owning pointer to owning NativeMeshCore.
         */
        NativeMeshCore *m_mesh_core{nullptr};

        /**
         * @brief Owned core lease handle and storage pin.
         */
        core::LeasedBuffer m_lease{};
    };

    /**
     * @brief Test harness providing structured internal access to CommunicationManager and MeshEngine state.
     */
    class CommunicationTestAccess
    {
    public:
        /**
         * @brief Register a mock peer session into the session store with drop observer attached.
         * @param manager Target CommunicationManager instance.
         * @param websocket_instance Transport handle key.
         * @param address Peer address string.
         * @param is_outbound Outbound connection flag.
         * @param limit Directional subject limits.
         * @param handshake_completed Initial handshake state.
         * @param maximum_pending_packets Optional queue limit override (0 uses configuration).
         * @returns Raw pointer to inserted PeerSession.
         */
        static PeerSession *register_mock_peer(CommunicationManager &manager, core::TransportHandle const websocket_instance, std::string const &address, bool const is_outbound, PeerLimit const &limit = PeerLimit{}, bool const handshake_completed = true, std::size_t const maximum_pending_packets = 0)
        {
            std::size_t const effective_capacity = ((maximum_pending_packets > 0) ? maximum_pending_packets : manager.m_configuration.maximum_pending_packets_per_peer());
            std::unique_ptr<PeerSession> session = std::make_unique<PeerSession>(websocket_instance, address, is_outbound, effective_capacity, limit, manager.m_configuration.reliable_stream_pool_size());
            session->set_handshake_completed(handshake_completed);
            session->set_drop_observer(&manager.m_mesh_engine);
            return manager.m_mesh_engine.session_store().insert(websocket_instance, std::move(session));
        }

        /**
         * @brief Inject one chunk directly into NativeMeshCore reassembly and wrap any completed message.
         * @param mesh_core Synchronized mesh core adapter reference.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical sequence counter.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total expected chunk count.
         * @param payload_data Pointer to chunk payload bytes.
         * @param payload_size Byte length of chunk payload bytes.
         * @param subject Optional Chunk zero subject string view.
         * @param reliability_mode Reliability mode.
         * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
         * @param stream_handle Associated stream handle.
         * @param[out] accepted True if chunk passed validation and entered reassembly.
         * @param current_time Monotonic clock timestamp.
         * @param can_accept_completed True if reliable completion may assemble immediately.
         * @returns Optional wrapped public Message on sequence completion, or std::nullopt.
         */
        [[nodiscard]] static std::optional<Message> process_chunk_direct(NativeMeshCore &mesh_core, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, uint8_t const *payload_data, std::size_t const payload_size, std::optional<std::string_view> const subject, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, core::TransportHandle const stream_handle, bool &accepted, std::chrono::steady_clock::time_point const current_time, bool const can_accept_completed = true)
        {
            std::string assembled_subject;
            std::optional<core::AssembledMessageBuffer> leased_message = core::MeshCoreTestAccess::process_chunk_direct(mesh_core.core(), source_identifier, sequence_number, chunk_index, total_chunks, payload_data, payload_size, subject, reliability_mode, timestamp_milliseconds, stream_handle, accepted, current_time, assembled_subject, can_accept_completed);
            if (!leased_message.has_value())
                return std::nullopt;

            return mesh_core.wrap_assembled_message(std::move(leased_message.value()), std::string_view(assembled_subject));
        }

        /**
         * @brief Inject a test chunk directly into ingress processing and boundary staging queues.
         * @param manager Target CommunicationManager instance.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Logical sequence counter.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total chunk count in message.
         * @param payload Chunk payload bytes.
         * @param subject Optional topic subject string.
         * @param reliability_mode Delivery reliability mode.
         * @param stream_websocket_instance Stream handle override.
         * @returns True if chunk was accepted cleanly.
         */
        static bool inject_test_chunk(CommunicationManager &manager, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, std::vector<uint8_t> const &payload, std::optional<std::string> const &subject = std::nullopt, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE, core::TransportHandle const stream_websocket_instance = core::TransportHandle::INVALID)
        {
            if (manager.m_is_poll_active.load(std::memory_order_acquire) && !manager.is_poll_leader_thread() && (chunk_index == 0U) && (total_chunks == 1U))
            {
                std::shared_ptr<uint8_t const[]> payload_storage = nullptr;
                if (!payload.empty())
                {
                    std::shared_ptr<uint8_t[]> buffer(new uint8_t[payload.size()]);
                    std::memcpy(buffer.get(), payload.data(), payload.size());
                    payload_storage = std::move(buffer);
                }
                int64_t const timestamp_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(manager.now().time_since_epoch()).count();
                Message staged_message{subject.value_or(std::string{}), source_identifier, timestamp_milliseconds, std::move(payload_storage), payload.size()};
                {
                    std::lock_guard<std::mutex> boundary_lock(manager.m_boundary_mutex);
                    if (manager.m_staged_message.has_value())
                    {
                        manager.m_backpressure_inbound_queue.push_back(std::move(staged_message));
                    }
                    else
                    {
                        manager.m_staged_message = std::move(staged_message);
                        manager.m_staged_during_current_poll.store(true, std::memory_order_release);
                    }
                }
                manager.m_reactor.request_poll();
                return true;
            }

            if (manager.m_mesh_core.core().is_sequence_dropped(source_identifier, sequence_number))
                return false;

            core::MeshCoreTestAccess::ArenaStatistics const statistics = core::MeshCoreTestAccess::arena_statistics(manager.m_mesh_core.core());
            if ((reliability_mode == ReliabilityMode::UNRELIABLE) && (statistics.available_slots == 0U) && (statistics.current_heap_overflow_bytes >= statistics.maximum_heap_overflow_bytes))
            {
                manager.m_mesh_core.core().record_dropped_sequence(source_identifier, sequence_number);
                return false;
            }

            if (manager.m_configuration.enable_ingress_saturation_drop() && (statistics.saturation_ratio >= manager.m_configuration.ingress_saturation_drop_threshold()))
            {
                if ((chunk_index > 0U) && !core::MeshCoreTestAccess::has_active_reassembly_context(manager.m_mesh_core.core(), source_identifier, sequence_number))
                    return false;
            }

            bool accepted = false;
            std::chrono::steady_clock::time_point const current_time = manager.now();
            std::optional<std::string_view> const subject_view = (subject.has_value() ? std::optional<std::string_view>(subject.value()) : std::nullopt);
            std::optional<Message> reassembly_result = CommunicationTestAccess::process_chunk_direct(manager.m_mesh_core, source_identifier, sequence_number, chunk_index, total_chunks, payload.data(), payload.size(), subject_view, reliability_mode, std::chrono::duration_cast<std::chrono::milliseconds>(current_time.time_since_epoch()).count(), stream_websocket_instance, accepted, current_time);

            if (!accepted)
            {
                if (reliability_mode == ReliabilityMode::UNRELIABLE)
                    manager.m_mesh_core.core().record_dropped_sequence(source_identifier, sequence_number);
                return false;
            }

            if (reassembly_result.has_value())
            {
                bool need_pause = false;
                {
                    std::lock_guard<std::mutex> boundary_lock(manager.m_boundary_mutex);
                    if (manager.m_staged_message.has_value())
                    {
                        need_pause = (stream_websocket_instance != core::TransportHandle::INVALID);
                        manager.m_backpressure_inbound_queue.push_back(std::move(reassembly_result.value()));
                    }
                    else
                    {
                        manager.m_staged_message = std::move(reassembly_result.value());
                        manager.m_staged_during_current_poll.store(true, std::memory_order_release);
                    }
                }
                if (need_pause)
                    manager.m_reactor.pause_stream(stream_websocket_instance);
            }

            return true;
        }

        /**
         * @brief Override next broadcast sequence counter on MeshRouter.
         * @param manager Target CommunicationManager instance.
         * @param sequence_number Sequence value to store.
         */
        static void set_next_sequence_number(CommunicationManager &manager, uint64_t const sequence_number) noexcept
        {
            manager.m_mesh_engine.router().m_next_sequence_number.store(sequence_number, std::memory_order_relaxed);
        }

        /**
         * @brief Advance simulated monotonic clock offset for timeout tests.
         * @param manager Target CommunicationManager instance.
         * @param duration Offset increment in milliseconds.
         */
        static void advance_simulated_clock(CommunicationManager &manager, std::chrono::milliseconds const duration) noexcept
        {
            manager.m_simulated_clock_offset_milliseconds.fetch_add(duration.count(), std::memory_order_relaxed);
        }

        /**
         * @brief Register active sequence chunks into MeshRouter's replay cache.
         * @param manager Target CommunicationManager instance.
         * @param sequence_number Sequence identifier.
         * @param chunks Vector of chunk descriptors belonging to sequence_number.
         */
        static void register_active_sequence(CommunicationManager &manager, uint64_t const sequence_number, std::vector<std::shared_ptr<MessageDescriptor>> const &chunks)
        {
            manager.m_mesh_engine.active_sequences().register_sequence(sequence_number, chunks);
        }

        /**
         * @brief Check whether a sequence in ActiveSequenceStore has all expected chunks.
         * @param manager Target CommunicationManager instance.
         * @param sequence_number Sequence identifier.
         * @returns True if complete.
         */
        [[nodiscard]] static bool is_active_sequence_complete(CommunicationManager const &manager, uint64_t const sequence_number)
        {
            return manager.m_mesh_engine.active_sequences().is_complete(sequence_number);
        }

        /**
         * @brief Clear all cached active replay sequences in ActiveSequenceStore.
         * @param manager Target CommunicationManager instance.
         */
        static void clear_active_sequences(CommunicationManager &manager) noexcept
        {
            manager.m_mesh_engine.active_sequences().clear();
        }

        /**
         * @brief Pause an ingress stream handle on NetworkReactor.
         * @param manager Target CommunicationManager instance.
         * @param stream_websocket_instance Stream handle to pause.
         */
        static void add_stream_arena_paused(CommunicationManager &manager, core::TransportHandle const stream_websocket_instance) noexcept
        {
            manager.m_reactor.pause_stream(stream_websocket_instance);
        }

        /**
         * @brief Query whether a stream handle is currently paused on NetworkReactor.
         * @param manager Target CommunicationManager instance.
         * @param stream_websocket_instance Stream handle to query.
         * @returns True if paused.
         */
        [[nodiscard]] static bool is_stream_arena_paused(CommunicationManager const &manager, core::TransportHandle const stream_websocket_instance) noexcept
        {
            return manager.m_reactor.is_stream_paused(stream_websocket_instance);
        }

        /**
         * @brief Add a pending reliable relay with deferred shared memory write for testing.
         * @param manager Target CommunicationManager instance.
         * @param sequence_number Sequence number to assign.
         * @param payload Payload byte vector.
         * @param target_peer_identifier Target local shared memory peer identifier.
         * @param source_websocket_instance Ingress source handle.
         * @param needs_shared_memory_write Deferred SHM write flag.
         */
        static void add_test_pending_reliable_relay_deferred_shared_memory(CommunicationManager &manager, uint64_t const sequence_number, std::vector<uint8_t> const &payload, NodeIdentifier const &target_peer_identifier, core::TransportHandle const source_websocket_instance = core::TransportHandle::INVALID, bool const needs_shared_memory_write = true)
        {
            MeshPendingReliableRelay relay;
            relay.source_websocket_instance = source_websocket_instance;
            relay.sequence_number = sequence_number;
            relay.source_identifier = manager.m_mesh_core.local_node_identifier();
            relay.subject = "test/deferred_shared_memory";
            relay.creation_time = manager.now();
            relay.needs_shared_memory_write = needs_shared_memory_write;
            relay.deferred_shared_memory_target_peers.push_back(target_peer_identifier);
            relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(payload);
            manager.m_mesh_engine.router().pending_reliable_relays().push_back(std::move(relay));
        }

        /**
         * @brief Lookup originating node identifier for a pending reliable relay by sequence number.
         * @param manager Target CommunicationManager instance.
         * @param sequence_number Sequence number to find.
         * @returns Optional source NodeIdentifier.
         */
        [[nodiscard]] static std::optional<NodeIdentifier> lookup_pending_reliable_relay_source_identifier(CommunicationManager const &manager, uint64_t const sequence_number) noexcept
        {
            for (MeshPendingReliableRelay const &pending_relay : manager.m_mesh_engine.router().pending_reliable_relays())
                if (pending_relay.sequence_number == sequence_number)
                    return pending_relay.source_identifier;
            return std::nullopt;
        }

        /**
         * @brief Query strict pending sequence count in NativeMeshCore.
         * @param manager Target CommunicationManager instance.
         * @returns Strict pending sequence count.
         */
        [[nodiscard]] static std::size_t strict_pending_sequences_count(CommunicationManager const &manager) noexcept
        {
            return core::MeshCoreTestAccess::strict_pending_sequence_count(manager.m_mesh_core.core());
        }

        /**
         * @brief Query connected handshake-completed peer count on a CommunicationManager.
         * @param manager Target CommunicationManager instance.
         * @returns Connected peer session count.
         */
        [[nodiscard]] static std::size_t connected_peers_count(CommunicationManager const &manager) noexcept
        {
            return manager.connected_peers_count();
        }

        /**
         * @brief Query cumulative shared memory messages received on a CommunicationManager.
         * @param manager Target CommunicationManager instance.
         * @returns Total shared memory messages received.
         */
        [[nodiscard]] static uint64_t total_shared_memory_messages_received(CommunicationManager const &manager) noexcept
        {
            return manager.total_shared_memory_messages_received();
        }

        /**
         * @brief Query private arena utilization statistics for a CommunicationManager.
         * @param manager Target CommunicationManager instance.
         * @returns ArenaStatistics snapshot.
         */
        [[nodiscard]] static core::MeshCoreTestAccess::ArenaStatistics arena_statistics(CommunicationManager const &manager) noexcept
        {
            return core::MeshCoreTestAccess::arena_statistics(manager.m_mesh_core.core());
        }

        /**
         * @brief Query private arena utilization statistics for a NativeMeshCore adapter.
         * @param mesh_core Target NativeMeshCore instance.
         * @returns ArenaStatistics snapshot.
         */
        [[nodiscard]] static core::MeshCoreTestAccess::ArenaStatistics arena_statistics(NativeMeshCore const &mesh_core) noexcept
        {
            return core::MeshCoreTestAccess::arena_statistics(mesh_core.core());
        }

        /**
         * @brief Query available pooled MessageDescriptor count on NativeMeshCore.
         * @param mesh_core Target NativeMeshCore instance.
         * @returns Available pooled descriptor count.
         */
        [[nodiscard]] static std::size_t available_descriptors_count(NativeMeshCore const &mesh_core) noexcept
        {
            return mesh_core.available_descriptors_count();
        }

        /**
         * @brief Query total preallocated MessageDescriptor pool capacity on NativeMeshCore.
         * @param mesh_core Target NativeMeshCore instance.
         * @returns Configured descriptor pool capacity.
         */
        [[nodiscard]] static std::size_t descriptor_pool_capacity(NativeMeshCore const &mesh_core) noexcept
        {
            return mesh_core.descriptor_pool_capacity();
        }

        /**
         * @brief Access mutable NativeMeshCore.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to NativeMeshCore.
         */
        [[nodiscard]] static NativeMeshCore &mesh_core(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_core;
        }

        /**
         * @brief Access constant NativeMeshCore.
         * @param manager Target CommunicationManager instance.
         * @returns Const reference to NativeMeshCore.
         */
        [[nodiscard]] static NativeMeshCore const &mesh_core(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_core;
        }

        /**
         * @brief Acquire a scoped raw wire lease from NativeMeshCore for arena pressure tests.
         * @param manager Target CommunicationManager instance.
         * @param required_bytes Requested byte size.
         * @returns ScopedTestBufferLease guard.
         */
        [[nodiscard]] static ScopedTestBufferLease acquire_test_buffer_lease(CommunicationManager &manager, std::size_t const required_bytes = 0U)
        {
            return ScopedTestBufferLease(&manager.m_mesh_core, manager.m_mesh_core.core().acquire_buffer(required_bytes));
        }

        /**
         * @brief Access SharedMemoryManager pointer.
         * @param manager Target CommunicationManager instance.
         * @returns Pointer to SharedMemoryManager, or nullptr.
         */
        [[nodiscard]] static SharedMemoryManager *shared_memory_manager(CommunicationManager const &manager) noexcept
        {
            return manager.m_shared_memory_manager.get();
        }

        /**
         * @brief Access SharedMemorySignalChannel pointer.
         * @param manager Target CommunicationManager instance.
         * @returns Pointer to SharedMemorySignalChannel, or nullptr.
         */
        [[nodiscard]] static SharedMemorySignalChannel *shared_memory_signal_channel(CommunicationManager const &manager) noexcept
        {
            return manager.m_shared_memory_signal_channel.get();
        }

        /**
         * @brief Access Configuration instance.
         * @param manager Target CommunicationManager instance.
         * @returns Const reference to Configuration.
         */
        [[nodiscard]] static Configuration const &configuration(CommunicationManager const &manager) noexcept
        {
            return manager.m_configuration;
        }

        /**
         * @brief Access TransportLayerSecurityCertificate on reactor.
         * @param manager Target CommunicationManager instance.
         * @returns Mutable reference to TransportLayerSecurityCertificate.
         */
        [[nodiscard]] static TransportLayerSecurityCertificate &tls_credentials(CommunicationManager &manager) noexcept
        {
            return manager.m_reactor.tls_credentials();
        }

        /**
         * @brief Access mutable NetworkReactor.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to NetworkReactor.
         */
        [[nodiscard]] static NetworkReactor &network_reactor(CommunicationManager &manager) noexcept
        {
            return manager.m_reactor;
        }

        /**
         * @brief Access constant NetworkReactor.
         * @param manager Target CommunicationManager instance.
         * @returns Const reference to NetworkReactor.
         */
        [[nodiscard]] static NetworkReactor const &network_reactor(CommunicationManager const &manager) noexcept
        {
            return manager.m_reactor;
        }

        /**
         * @brief Access mutable MeshEngine.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to MeshEngine.
         */
        [[nodiscard]] static MeshEngine &mesh_engine(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine;
        }

        /**
         * @brief Access constant MeshEngine.
         * @param manager Target CommunicationManager instance.
         * @returns Const reference to MeshEngine.
         */
        [[nodiscard]] static MeshEngine const &mesh_engine(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine;
        }

        /**
         * @brief Access mutable MeshRouter.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to MeshRouter.
         */
        [[nodiscard]] static MeshRouter &mesh_router(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.router();
        }

        /**
         * @brief Access constant MeshRouter.
         * @param manager Target CommunicationManager instance.
         * @returns Const reference to MeshRouter.
         */
        [[nodiscard]] static MeshRouter const &mesh_router(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.router();
        }

        /**
         * @brief Access mutable ActiveSequenceStore.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to ActiveSequenceStore.
         */
        [[nodiscard]] static ActiveSequenceStore &active_sequences(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.active_sequences();
        }

        /**
         * @brief Access mutable PeerTransmitter.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to PeerTransmitter.
         */
        [[nodiscard]] static PeerTransmitter &peer_transmitter(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.transmitter();
        }

        /**
         * @brief Access mutable MeshSessionManager.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to MeshSessionManager.
         */
        [[nodiscard]] static MeshSessionManager &peer_session_manager(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.session_manager();
        }

        /**
         * @brief Access read-only list of active PeerSession pointers.
         * @param manager Target CommunicationManager instance.
         * @returns Const reference to session vector.
         */
        [[nodiscard]] static std::vector<std::unique_ptr<PeerSession>> const &peer_sessions(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.session_store().sessions();
        }

        /**
         * @brief Override local 16-byte node identifier bytes on NativeMeshCore.
         * @param manager Target CommunicationManager instance.
         * @param identifier New binary node identifier.
         */
        static void set_node_identifier_bytes(CommunicationManager &manager, NodeIdentifier const &identifier) noexcept
        {
            manager.m_mesh_core.set_local_node_identifier(identifier);
        }

        /**
         * @brief Return current steady clock timestamp including simulated test offset.
         * @param manager Target CommunicationManager instance.
         * @returns Current monotonic timestamp.
         */
        [[nodiscard]] static std::chrono::steady_clock::time_point now(CommunicationManager const &manager) noexcept
        {
            return manager.now();
        }

        /**
         * @brief Access mutable ScheduledEventManager.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to ScheduledEventManager.
         */
        [[nodiscard]] static utility::ScheduledEventManager &scheduled_event_manager(CommunicationManager &manager) noexcept
        {
            return manager.m_scheduled_event_manager;
        }

        /**
         * @brief Access mutable TransportServices bundle.
         * @param manager Target CommunicationManager instance.
         * @returns Reference to TransportServices.
         */
        [[nodiscard]] static TransportServices &transport_context(CommunicationManager &manager) noexcept
        {
            return manager.m_transport_context;
        }

        /**
         * @brief Count pending reliable relays inside MeshRouter.
         * @param manager Target CommunicationManager instance.
         * @returns Pending reliable relay count.
         */
        [[nodiscard]] static std::size_t pending_reliable_relays_count(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.router().pending_reliable_relays().size();
        }

        /**
         * @brief Trigger immediate draining of pending reliable relays inside MeshRouter.
         * @param manager Target CommunicationManager instance.
         */
        static void drain_pending_reliable_relays_now(CommunicationManager &manager) noexcept
        {
            manager.m_mesh_engine.router().drain_pending_reliable_relays();
        }

        /**
         * @brief Simulate transport connection teardown for testing.
         * @param manager Target CommunicationManager instance.
         * @param websocket_instance Transport handle to destroy.
         */
        static void handle_destroy(CommunicationManager &manager, core::TransportHandle const websocket_instance)
        {
            manager.m_mesh_engine.on_connection_destroyed(websocket_instance);
            manager.m_reactor.disconnect(websocket_instance);
        }
    };

    /**
     * @brief Test-only extension subclass of CommunicationManager providing concise member accessors.
     */
    class TestCommunicationManager : public CommunicationManager
    {
    public:
        using CommunicationManager::CommunicationManager;

        [[nodiscard]] NativeMeshCore &mesh_core() noexcept
        {
            return CommunicationTestAccess::mesh_core(*this);
        }

        [[nodiscard]] NativeMeshCore const &mesh_core() const noexcept
        {
            return CommunicationTestAccess::mesh_core(*this);
        }

        [[nodiscard]] SharedMemoryManager *shared_memory_manager() const noexcept
        {
            return CommunicationTestAccess::shared_memory_manager(*this);
        }

        [[nodiscard]] Configuration const &configuration() const noexcept
        {
            return CommunicationTestAccess::configuration(*this);
        }

        [[nodiscard]] NetworkReactor &network_reactor() noexcept
        {
            return CommunicationTestAccess::network_reactor(*this);
        }

        [[nodiscard]] MeshEngine &mesh_engine() noexcept
        {
            return CommunicationTestAccess::mesh_engine(*this);
        }

        [[nodiscard]] MeshRouter &mesh_router() noexcept
        {
            return CommunicationTestAccess::mesh_router(*this);
        }

        [[nodiscard]] ActiveSequenceStore &active_sequences() noexcept
        {
            return CommunicationTestAccess::active_sequences(*this);
        }

        [[nodiscard]] PeerTransmitter &peer_transmitter() noexcept
        {
            return CommunicationTestAccess::peer_transmitter(*this);
        }

        [[nodiscard]] MeshSessionManager &peer_session_manager() noexcept
        {
            return CommunicationTestAccess::peer_session_manager(*this);
        }

        [[nodiscard]] std::vector<std::unique_ptr<PeerSession>> const &peer_sessions() const noexcept
        {
            return CommunicationTestAccess::peer_sessions(*this);
        }

        [[nodiscard]] TransportServices &transport_context() noexcept
        {
            return CommunicationTestAccess::transport_context(*this);
        }

        [[nodiscard]] std::chrono::steady_clock::time_point now() const noexcept
        {
            return CommunicationTestAccess::now(*this);
        }

        [[nodiscard]] utility::ScheduledEventManager &scheduled_event_manager() noexcept
        {
            return CommunicationTestAccess::scheduled_event_manager(*this);
        }

        [[nodiscard]] std::size_t connected_peers_count() const noexcept
        {
            return CommunicationTestAccess::connected_peers_count(*this);
        }

        [[nodiscard]] uint64_t total_shared_memory_messages_received() const noexcept
        {
            return CommunicationTestAccess::total_shared_memory_messages_received(*this);
        }

        void handle_destroy(core::TransportHandle const websocket_instance)
        {
            CommunicationTestAccess::handle_destroy(*this, websocket_instance);
        }
    };
} // namespace sss::communication
