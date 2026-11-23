#pragma once

#include "communication/communication_manager.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Dedicated test harness fixture class providing privileged access to communication subsystem state.
     */
    class CommunicationTestAccess
    {
    public:
        /**
         * @brief Register a mock peer session for testing.
         * @param manager Reference to CommunicationManager instance.
         * @param websocket_instance Mock connection instance pointer.
         * @param address Mock peer address string.
         * @param is_outbound Outbound direction flag.
         * @param limit Directional subject limit configuration.
         * @returns Pointer to created PeerSession.
         */
        static PeerSession *register_mock_peer(CommunicationManager &manager, struct lws *websocket_instance, std::string const &address, bool const is_outbound, PeerLimit const &limit = PeerLimit{}, bool const handshake_completed = true, std::size_t const maximum_pending_packets = 0)
        {
            std::size_t const effective_capacity = ((maximum_pending_packets > 0) ? maximum_pending_packets : manager.m_configuration.maximum_pending_packets_per_peer());
            auto session = std::make_unique<PeerSession>(websocket_instance, address, is_outbound, effective_capacity, limit, manager.m_configuration.reliable_stream_pool_size());
            session->set_handshake_completed(handshake_completed);
            PeerSession *raw_session = manager.m_mesh_engine.session_manager().session_store().insert(websocket_instance, std::move(session));
            manager.m_mesh_engine.attach_session_drop_callback(raw_session);
            return raw_session;
        }

        /**
         * @brief Inject a frame chunk directly into ingress processing for unit testing.
         * @param manager Reference to CommunicationManager instance.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Message sequence counter.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total chunks count in message.
         * @param payload Chunk payload byte vector.
         * @param subject Optional subject string for chunk zero.
         * @param reliability_mode Reliability transport mode.
         * @param stream_websocket_instance Stream instance pointer.
         * @returns True if chunk was accepted, false otherwise.
         */
        static bool inject_test_chunk(CommunicationManager &manager, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, std::vector<uint8_t> const &payload, std::optional<std::string> const &subject = std::nullopt, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE, struct lws *stream_websocket_instance = nullptr)
        {
            if (manager.m_mesh_engine.inbound_pipeline().drop_sequence_cache().contains(source_identifier, sequence_number))
                return false;

            if ((reliability_mode == ReliabilityMode::UNRELIABLE) && (manager.m_arena.available_slots() == 0) && (manager.m_arena.current_heap_overflow_bytes() >= manager.m_arena.maximum_heap_overflow_bytes()))
            {
                manager.m_mesh_engine.inbound_pipeline().drop_sequence_cache().insert(source_identifier, sequence_number);
                return false;
            }

            if (manager.m_configuration.enable_ingress_saturation_drop() && (manager.m_arena.saturation_ratio() >= manager.m_configuration.ingress_saturation_drop_threshold()))
            {
                if ((chunk_index > 0) && !manager.m_mesh_engine.inbound_pipeline().reassembly_manager().has_context(source_identifier, sequence_number))
                    return false;
            }

            bool accepted = false;
            auto const current_time = manager.now();
            auto reassembly_result = manager.m_mesh_engine.inbound_pipeline().reassembly_manager().process_chunk(source_identifier, sequence_number, chunk_index, total_chunks, payload.data(), payload.size(), subject, reliability_mode, std::chrono::duration_cast<std::chrono::milliseconds>(current_time.time_since_epoch()).count(), stream_websocket_instance, accepted, current_time);

            if (!accepted)
            {
                if (reliability_mode == ReliabilityMode::UNRELIABLE)
                    manager.m_mesh_engine.inbound_pipeline().drop_sequence_cache().insert(source_identifier, sequence_number);
                return false;
            }

            if (reassembly_result.has_value())
            {
                bool need_pause = false;
                {
                    std::lock_guard<std::mutex> staging_lock(manager.m_staging_mutex);
                    if (manager.m_staged_message.has_value())
                    {
                        need_pause = (stream_websocket_instance != nullptr);
                        manager.m_backpressure_inbound_queue.push_back(std::move(reassembly_result.value()));
                    }
                    else
                    {
                        manager.m_staged_message = std::move(reassembly_result.value());
                        manager.m_staged_during_current_poll = true;
                    }
                }
                if (need_pause)
                    manager.m_reactor.pause_stream(stream_websocket_instance);
            }

            return true;
        }

        /**
         * @brief Set next sequence number for testing extreme sequence varints.
         * @param manager Reference to CommunicationManager instance.
         * @param sequence_number Sequence number to set.
         */
        static void set_next_sequence_number(CommunicationManager &manager, uint64_t const sequence_number) noexcept
        {
            manager.m_mesh_engine.m_outbound_pipeline.m_next_sequence_number.store(sequence_number, std::memory_order_relaxed);
        }

        /**
         * @brief Advance simulated monotonic clock for timeout testing.
         * @param manager Reference to CommunicationManager instance.
         * @param duration Milliseconds duration to advance.
         */
        static void advance_simulated_clock(CommunicationManager &manager, std::chrono::milliseconds const duration) noexcept
        {
            manager.m_simulated_clock_offset_milliseconds.fetch_add(duration.count(), std::memory_order_relaxed);
        }

        /**
         * @brief Enqueue a message descriptor directly to outbound queue for testing.
         * @param manager Reference to CommunicationManager instance.
         * @param chunk Shared pointer to message descriptor.
         * @returns True if enqueued, false if saturated.
         */
        static bool push_outbound_chunk_for_testing(CommunicationManager &manager, std::shared_ptr<MessageDescriptor> const &chunk) noexcept
        {
            return manager.m_mesh_engine.m_outbound_pipeline.m_outbound_queue.push(chunk);
        }

        /**
         * @brief Add a stream instance to the arena paused streams list for testing.
         * @param manager Reference to CommunicationManager instance.
         * @param stream_websocket_instance Stream instance to pause.
         */
        static void add_stream_arena_paused(CommunicationManager &manager, struct lws *stream_websocket_instance) noexcept
        {
            manager.m_reactor.pause_stream(stream_websocket_instance);
        }

        /**
         * @brief Check whether a stream instance is currently registered in the arena paused streams list.
         * @param manager Reference to CommunicationManager instance.
         * @param stream_websocket_instance Stream instance to query.
         * @returns True if paused, false otherwise.
         */
        [[nodiscard]] static bool is_stream_arena_paused(CommunicationManager const &manager, struct lws *stream_websocket_instance) noexcept
        {
            return manager.m_reactor.is_stream_paused(stream_websocket_instance);
        }

        /**
         * @brief Add a pending reliable relay with deferred shared memory write for testing.
         * @param manager Reference to CommunicationManager instance.
         * @param sequence_number Sequence number to assign.
         * @param payload Payload data byte vector.
         * @param target_peer_identifier Target local shared memory peer identifier.
         * @param source_websocket_instance Ingress source WebSocket instance pointer.
         * @param needs_shared_memory_write Flag indicating if shared memory write is required.
         */
        static void add_test_pending_reliable_relay_deferred_shared_memory(CommunicationManager &manager, uint64_t const sequence_number, std::vector<uint8_t> const &payload, NodeIdentifier const &target_peer_identifier, struct lws *source_websocket_instance = nullptr, bool const needs_shared_memory_write = true)
        {
            std::lock_guard<std::recursive_mutex> session_lock(manager.m_mesh_engine.m_session_manager.session_store().mutex());
            MeshPendingReliableRelay relay;
            relay.source_websocket_instance = source_websocket_instance;
            relay.sequence_number = sequence_number;
            relay.source_identifier = manager.m_node_identifier_bytes;
            relay.subject = "test/deferred_shared_memory";
            relay.creation_time = manager.now();
            relay.needs_shared_memory_write = needs_shared_memory_write;
            relay.deferred_shared_memory_target_peers.push_back(target_peer_identifier);
            relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(payload);
            manager.m_mesh_engine.m_outbound_pipeline.m_relay_router.pending_reliable_relays().push_back(std::move(relay));
        }

        /**
         * @brief Lookup source identifier for a pending reliable relay by sequence number.
         * @param manager Reference to CommunicationManager instance.
         * @param sequence_number Sequence number to query.
         * @returns Optional containing node identifier.
         */
        [[nodiscard]] static std::optional<NodeIdentifier> lookup_pending_reliable_relay_source_identifier(CommunicationManager const &manager, uint64_t const sequence_number) noexcept
        {
            std::lock_guard<std::recursive_mutex> session_lock(manager.m_mesh_engine.m_session_manager.session_store().mutex());
            for (auto const &pending_relay : manager.m_mesh_engine.m_outbound_pipeline.m_relay_router.pending_reliable_relays())
                if (pending_relay.sequence_number == sequence_number)
                    return pending_relay.source_identifier;
            return std::nullopt;
        }

        /**
         * @brief Count of sequences in strict pending buffer.
         * @param manager Reference to CommunicationManager instance.
         * @returns Number of sequences tracked.
         */
        [[nodiscard]] static std::size_t strict_pending_sequences_count(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.inbound_pipeline().reassembly_manager().strict_pending_sequence_count();
        }

        /**
         * @brief Access the drop sequence cache table.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to SequenceCacheTable.
         */
        [[nodiscard]] static SequenceCacheTable &drop_table(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.inbound_pipeline().drop_sequence_cache();
        }

        /**
         * @brief Access the deduplication sequence cache table.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to SequenceCacheTable.
         */
        [[nodiscard]] static SequenceCacheTable &deduplication_cache(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.inbound_pipeline().deduplication_sequence_cache();
        }

        /**
         * @brief Access the reassembly manager.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to ReassemblyManager.
         */
        [[nodiscard]] static ReassemblyManager &reassembly_manager(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.inbound_pipeline().reassembly_manager();
        }

        /**
         * @brief Access the stream frame decoder.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to StreamFrameDecoder.
         */
        [[nodiscard]] static StreamFrameDecoder &stream_frame_decoder(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.inbound_pipeline().stream_frame_decoder();
        }

        /**
         * @brief Access the shared memory manager pointer.
         * @param manager Const reference to CommunicationManager instance.
         * @returns Pointer to SharedMemoryManager.
         */
        [[nodiscard]] static SharedMemoryManager *shared_memory_manager(CommunicationManager const &manager) noexcept
        {
            return manager.m_shared_memory_manager.get();
        }

        /**
         * @brief Access the configuration instance.
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to Configuration.
         */
        [[nodiscard]] static Configuration const &configuration(CommunicationManager const &manager) noexcept
        {
            return manager.m_configuration;
        }

        /**
         * @brief Access the TLS credentials instance.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to TransportLayerSecurityCertificate.
         */
        [[nodiscard]] static TransportLayerSecurityCertificate &tls_credentials(CommunicationManager &manager) noexcept
        {
            return manager.m_reactor.tls_credentials();
        }

        /**
         * @brief Access the network reactor instance.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to NetworkReactor.
         */
        [[nodiscard]] static NetworkReactor &network_reactor(CommunicationManager &manager) noexcept
        {
            return manager.m_reactor;
        }

        /**
         * @brief Access the network reactor instance (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to NetworkReactor.
         */
        [[nodiscard]] static NetworkReactor const &network_reactor(CommunicationManager const &manager) noexcept
        {
            return manager.m_reactor;
        }

        /**
         * @brief Access the mesh engine instance.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to MeshEngine.
         */
        [[nodiscard]] static MeshEngine &mesh_engine(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine;
        }

        /**
         * @brief Access the mesh engine instance (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to MeshEngine.
         */
        [[nodiscard]] static MeshEngine const &mesh_engine(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine;
        }

        /**
         * @brief Access the network reactor instance via websocket alias.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to NetworkReactor.
         */
        [[nodiscard]] static NetworkReactor &websocket_reactor(CommunicationManager &manager) noexcept
        {
            return manager.m_reactor;
        }

        /**
         * @brief Access the network reactor instance via websocket alias (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to NetworkReactor.
         */
        [[nodiscard]] static NetworkReactor const &websocket_reactor(CommunicationManager const &manager) noexcept
        {
            return manager.m_reactor;
        }

        /**
         * @brief Access the memory arena instance.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to MemoryArena.
         */
        [[nodiscard]] static MemoryArena &arena(CommunicationManager &manager) noexcept
        {
            return manager.m_arena;
        }

        /**
         * @brief Access the central registry instance.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to CentralRegistry.
         */
        [[nodiscard]] static CentralRegistry &central_registry(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.m_outbound_pipeline.central_registry();
        }

        /**
         * @brief Access the active peer sessions map.
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to peer sessions map.
         */
        [[nodiscard]] static std::unordered_map<struct lws *, std::unique_ptr<PeerSession>> const &peer_sessions(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.m_session_manager.session_store().sessions();
        }

        /**
         * @brief Set the local binary node identifier bytes.
         * @param manager Reference to CommunicationManager instance.
         * @param identifier Binary node identifier array.
         */
        static void set_node_identifier_bytes(CommunicationManager &manager, NodeIdentifier const &identifier) noexcept
        {
            manager.m_node_identifier_bytes = identifier;
        }

        /**
         * @brief Get the current monotonic timestamp including simulated clock offset.
         * @param manager Const reference to CommunicationManager instance.
         * @returns Monotonic timestamp.
         */
        [[nodiscard]] static std::chrono::steady_clock::time_point now(CommunicationManager const &manager) noexcept
        {
            return manager.now();
        }

        /**
         * @brief Access the mesh session manager from MeshEngine.
         * @param engine Reference to MeshEngine instance.
         * @returns Reference to MeshSessionManager.
         */
        [[nodiscard]] static MeshSessionManager &session_manager(MeshEngine &engine) noexcept
        {
            return engine.m_session_manager;
        }

        /**
         * @brief Access the inbound message pipeline from MeshEngine.
         * @param engine Reference to MeshEngine instance.
         * @returns Reference to InboundMessagePipeline.
         */
        [[nodiscard]] static InboundMessagePipeline &inbound_pipeline(MeshEngine &engine) noexcept
        {
            return engine.m_inbound_pipeline;
        }

        /**
         * @brief Access the inbound message pipeline from MeshEngine (const overload).
         * @param engine Const reference to MeshEngine instance.
         * @returns Const reference to InboundMessagePipeline.
         */
        [[nodiscard]] static InboundMessagePipeline const &inbound_pipeline(MeshEngine const &engine) noexcept
        {
            return engine.m_inbound_pipeline;
        }

        /**
         * @brief Access the outbound broadcast pipeline from MeshEngine.
         * @param engine Reference to MeshEngine instance.
         * @returns Reference to OutboundBroadcastPipeline.
         */
        [[nodiscard]] static OutboundBroadcastPipeline &outbound_pipeline(MeshEngine &engine) noexcept
        {
            return engine.m_outbound_pipeline;
        }

        /**
         * @brief Access the outbound broadcast pipeline from MeshEngine (const overload).
         * @param engine Const reference to MeshEngine instance.
         * @returns Const reference to OutboundBroadcastPipeline.
         */
        [[nodiscard]] static OutboundBroadcastPipeline const &outbound_pipeline(MeshEngine const &engine) noexcept
        {
            return engine.m_outbound_pipeline;
        }

        /**
         * @brief Access the peer session manager from CommunicationManager.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to MeshSessionManager.
         */
        [[nodiscard]] static MeshSessionManager &peer_session_manager(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.m_session_manager;
        }

        /**
         * @brief Access the peer session manager from CommunicationManager (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to MeshSessionManager.
         */
        [[nodiscard]] static MeshSessionManager const &peer_session_manager(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.m_session_manager;
        }

        /**
         * @brief Access the inbound message pipeline from CommunicationManager.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to InboundMessagePipeline.
         */
        [[nodiscard]] static InboundMessagePipeline &ingress_processor(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.m_inbound_pipeline;
        }

        /**
         * @brief Access the inbound message pipeline from CommunicationManager (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to InboundMessagePipeline.
         */
        [[nodiscard]] static InboundMessagePipeline const &ingress_processor(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.m_inbound_pipeline;
        }

        /**
         * @brief Access the outbound broadcast pipeline from CommunicationManager.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to OutboundBroadcastPipeline.
         */
        [[nodiscard]] static OutboundBroadcastPipeline &outbound_pipeline(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.m_outbound_pipeline;
        }

        /**
         * @brief Access the outbound broadcast pipeline from CommunicationManager (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to OutboundBroadcastPipeline.
         */
        [[nodiscard]] static OutboundBroadcastPipeline const &outbound_pipeline(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.m_outbound_pipeline;
        }

        /**
         * @brief Access the scheduled event manager from CommunicationManager.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to ScheduledEventManager.
         */
        [[nodiscard]] static utility::ScheduledEventManager &scheduled_event_manager(CommunicationManager &manager) noexcept
        {
            return manager.m_scheduled_event_manager;
        }

        /**
         * @brief Access the scheduled event manager from CommunicationManager (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to ScheduledEventManager.
         */
        [[nodiscard]] static utility::ScheduledEventManager const &scheduled_event_manager(CommunicationManager const &manager) noexcept
        {
            return manager.m_scheduled_event_manager;
        }

        /**
         * @brief Access the shared transport context from CommunicationManager.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to SharedTransportContext.
         */
        [[nodiscard]] static SharedTransportContext &transport_context(CommunicationManager &manager) noexcept
        {
            return manager.m_transport_context;
        }

        /**
         * @brief Access the shared transport context from CommunicationManager (const overload).
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to SharedTransportContext.
         */
        [[nodiscard]] static SharedTransportContext const &transport_context(CommunicationManager const &manager) noexcept
        {
            return manager.m_transport_context;
        }

        /**
         * @brief Access the recursive session mutex from CommunicationManager.
         * @param manager Const reference to CommunicationManager instance.
         * @returns Reference to recursive mutex.
         */
        [[nodiscard]] static std::recursive_mutex &session_mutex(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.m_session_manager.session_store().mutex();
        }

        /**
         * @brief Access the outbound lock-free queue from CommunicationManager.
         * @param manager Reference to CommunicationManager instance.
         * @returns Reference to outbound queue.
         */
        [[nodiscard]] static MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue(CommunicationManager &manager) noexcept
        {
            return manager.m_mesh_engine.m_outbound_pipeline.m_outbound_queue;
        }

        /**
         * @brief Access the message descriptor pool from CommunicationManager.
         * @param manager Const reference to CommunicationManager instance.
         * @returns Const reference to shared pointer holding MessageDescriptorPool.
         */
        [[nodiscard]] static std::shared_ptr<MessageDescriptorPool> const &descriptor_pool(CommunicationManager const &manager) noexcept
        {
            return manager.m_mesh_engine.m_outbound_pipeline.m_descriptor_pool;
        }

        /**
         * @brief Count pending reliable relays in the relay router.
         * @param manager Const reference to CommunicationManager instance.
         * @returns Number of pending reliable relays.
         */
        [[nodiscard]] static std::size_t pending_reliable_relays_count(CommunicationManager const &manager) noexcept
        {
            std::lock_guard<std::recursive_mutex> session_lock(manager.m_mesh_engine.m_session_manager.session_store().mutex());
            return manager.m_mesh_engine.m_outbound_pipeline.m_relay_router.pending_reliable_relays().size();
        }

        /**
         * @brief Trigger immediate draining of pending reliable relays.
         * @param manager Reference to CommunicationManager instance.
         */
        static void drain_pending_reliable_relays_now(CommunicationManager &manager) noexcept
        {
            manager.m_mesh_engine.outbound_pipeline().drain_pending_reliable_relays();
        }

        /**
         * @brief Lookup the subject string for a tracked outbound sequence number.
         * @param manager Const reference to CommunicationManager instance.
         * @param sequence_number Sequence number to query.
         * @returns Optional containing subject string if found.
         */
        [[nodiscard]] static std::optional<std::string> lookup_sequence_subject(CommunicationManager const &manager, uint64_t const sequence_number) noexcept
        {
            return manager.m_mesh_engine.outbound_pipeline().lookup_sequence_subject(sequence_number);
        }

        /**
         * @brief Simulate connection or stream destruction for testing.
         * @param manager Reference to CommunicationManager instance.
         * @param websocket_instance Destroyed instance pointer.
         */
        static void handle_destroy(CommunicationManager &manager, struct lws *websocket_instance)
        {
            manager.m_mesh_engine.on_connection_destroyed(websocket_instance);
            manager.m_reactor.disconnect(websocket_instance);
        }
    };

    /**
     * @brief Test-only extension subclass of CommunicationManager providing test fixture methods.
     */
    class TestCommunicationManager : public CommunicationManager
    {
    public:
        using CommunicationManager::CommunicationManager;

        /**
         * @brief Access the memory arena instance.
         * @returns Reference to MemoryArena.
         */
        [[nodiscard]] MemoryArena &arena() noexcept
        {
            return CommunicationTestAccess::arena(*this);
        }

        /**
         * @brief Access the central registry instance.
         * @returns Reference to CentralRegistry.
         */
        [[nodiscard]] CentralRegistry &central_registry() noexcept
        {
            return CommunicationTestAccess::central_registry(*this);
        }

        /**
         * @brief Access the active peer sessions map.
         * @returns Const reference to peer sessions map.
         */
        [[nodiscard]] std::unordered_map<struct lws *, std::unique_ptr<PeerSession>> const &peer_sessions() const noexcept
        {
            return CommunicationTestAccess::peer_sessions(*this);
        }

        /**
         * @brief Set the local binary node identifier bytes.
         * @param identifier Binary node identifier array.
         */
        void set_node_identifier_bytes(NodeIdentifier const &identifier) noexcept
        {
            CommunicationTestAccess::set_node_identifier_bytes(*this, identifier);
        }

        /**
         * @brief Get the current monotonic timestamp including simulated clock offset.
         * @returns Monotonic timestamp.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point now() const noexcept
        {
            return CommunicationTestAccess::now(*this);
        }

        /**
         * @brief Register a mock peer session for testing.
         * @param websocket_instance Mock connection instance pointer.
         * @param address Mock peer address string.
         * @param is_outbound Outbound direction flag.
         * @param limit Directional subject limit configuration.
         * @returns Pointer to created PeerSession.
         */
        PeerSession *register_mock_peer(struct lws *websocket_instance, std::string const &address, bool const is_outbound, PeerLimit const &limit = PeerLimit{})
        {
            return CommunicationTestAccess::register_mock_peer(*this, websocket_instance, address, is_outbound, limit);
        }

        /**
         * @brief Inject a frame chunk directly into ingress processing for unit testing.
         * @param source_identifier Originating node identifier.
         * @param sequence_number Message sequence counter.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total chunks count in message.
         * @param payload Chunk payload byte vector.
         * @param subject Optional subject string for chunk zero.
         * @param reliability_mode Reliability transport mode.
         * @param stream_websocket_instance Stream instance pointer.
         * @returns True if chunk was accepted, false otherwise.
         */
        bool inject_test_chunk(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, std::vector<uint8_t> const &payload, std::optional<std::string> const &subject = std::nullopt, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE, struct lws *stream_websocket_instance = nullptr)
        {
            return CommunicationTestAccess::inject_test_chunk(*this, source_identifier, sequence_number, chunk_index, total_chunks, payload, subject, reliability_mode, stream_websocket_instance);
        }

        /**
         * @brief Advance simulated monotonic clock for timeout testing.
         * @param duration Milliseconds duration to advance.
         */
        void advance_simulated_clock(std::chrono::milliseconds const duration) noexcept
        {
            CommunicationTestAccess::advance_simulated_clock(*this, duration);
        }

        /**
         * @brief Set next sequence number for testing extreme sequence varints.
         * @param sequence_number Sequence number to set.
         */
        void set_next_sequence_number(uint64_t const sequence_number) noexcept
        {
            CommunicationTestAccess::set_next_sequence_number(*this, sequence_number);
        }

        /**
         * @brief Enqueue a message descriptor directly to outbound queue for testing.
         * @param chunk Shared pointer to message descriptor.
         * @returns True if enqueued, false if saturated.
         */
        bool push_outbound_chunk_for_testing(std::shared_ptr<MessageDescriptor> const &chunk) noexcept
        {
            return CommunicationTestAccess::push_outbound_chunk_for_testing(*this, chunk);
        }

        /**
         * @brief Check whether a stream instance is currently registered in the arena paused streams list.
         * @param stream_websocket_instance Stream instance to query.
         * @returns True if paused, false otherwise.
         */
        [[nodiscard]] bool is_stream_arena_paused(struct lws *stream_websocket_instance) const noexcept
        {
            return CommunicationTestAccess::is_stream_arena_paused(*this, stream_websocket_instance);
        }

        /**
         * @brief Add a stream instance to the arena paused streams list for testing.
         * @param stream_websocket_instance Stream instance to pause.
         */
        void add_stream_arena_paused(struct lws *stream_websocket_instance) noexcept
        {
            CommunicationTestAccess::add_stream_arena_paused(*this, stream_websocket_instance);
        }

        /**
         * @brief Add a pending reliable relay with deferred shared memory write for testing.
         * @param sequence_number Sequence number to assign.
         * @param payload Payload data byte vector.
         * @param target_peer_identifier Target local shared memory peer identifier.
         * @param source_websocket_instance Ingress source WebSocket instance pointer.
         * @param needs_shared_memory_write Flag indicating if shared memory write is required.
         */
        void add_test_pending_reliable_relay_deferred_shared_memory(uint64_t const sequence_number, std::vector<uint8_t> const &payload, NodeIdentifier const &target_peer_identifier, struct lws *source_websocket_instance = nullptr, bool const needs_shared_memory_write = true)
        {
            CommunicationTestAccess::add_test_pending_reliable_relay_deferred_shared_memory(*this, sequence_number, payload, target_peer_identifier, source_websocket_instance, needs_shared_memory_write);
        }

        /**
         * @brief Lookup source identifier for a pending reliable relay by sequence number.
         * @param sequence_number Sequence number to query.
         * @returns Optional containing node identifier.
         */
        [[nodiscard]] std::optional<NodeIdentifier> lookup_pending_reliable_relay_source_identifier(uint64_t const sequence_number) const noexcept
        {
            return CommunicationTestAccess::lookup_pending_reliable_relay_source_identifier(*this, sequence_number);
        }

        /**
         * @brief Count of sequences in strict pending buffer.
         * @returns Number of sequences tracked.
         */
        [[nodiscard]] std::size_t strict_pending_sequences_count() const noexcept
        {
            return CommunicationTestAccess::strict_pending_sequences_count(*this);
        }

        /**
         * @brief Access the drop sequence cache table.
         * @returns Reference to SequenceCacheTable.
         */
        [[nodiscard]] SequenceCacheTable &drop_table() noexcept
        {
            return CommunicationTestAccess::drop_table(*this);
        }

        /**
         * @brief Access the deduplication sequence cache table.
         * @returns Reference to SequenceCacheTable.
         */
        [[nodiscard]] SequenceCacheTable &deduplication_cache() noexcept
        {
            return CommunicationTestAccess::deduplication_cache(*this);
        }

        /**
         * @brief Access the reassembly manager.
         * @returns Reference to ReassemblyManager.
         */
        [[nodiscard]] ReassemblyManager &reassembly_manager() noexcept
        {
            return CommunicationTestAccess::reassembly_manager(*this);
        }

        /**
         * @brief Access the stream frame decoder.
         * @returns Reference to StreamFrameDecoder.
         */
        [[nodiscard]] StreamFrameDecoder &stream_frame_decoder() noexcept
        {
            return CommunicationTestAccess::stream_frame_decoder(*this);
        }

        /**
         * @brief Send an acknowledgment frame to a peer session.
         * @param websocket_instance Target connection instance pointer.
         * @param sequence_number Sequence number to acknowledge.
         * @param origin_identifier Originating node identifier.
         */
        void send_acknowledgment(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier = NodeIdentifier{})
        {
            this->mesh_engine().outbound_pipeline().relay_router().send_acknowledgment(websocket_instance, sequence_number, origin_identifier);
        }

        /**
         * @brief Handle peer writable readiness callback.
         * @param websocket_instance Connection instance pointer.
         */
        void handle_writable(struct lws *websocket_instance)
        {
            this->mesh_engine().on_peer_writable(websocket_instance);
        }

        /**
         * @brief Process raw incoming wire payload bytes.
         * @param websocket_instance Connection instance pointer.
         * @param inbound_data Pointer to raw incoming bytes.
         * @param payload_length Length of incoming payload in bytes.
         */
        void handle_incoming_payload(struct lws *websocket_instance, uint8_t const *inbound_data, std::size_t const payload_length)
        {
            this->mesh_engine().inbound_pipeline().ingress_dispatcher().handle_incoming_payload(websocket_instance, inbound_data, payload_length);
        }

        /**
         * @brief Process a decoded incoming protobuf frame.
         * @param websocket_instance Session connection instance pointer.
         * @param session Pointer to PeerSession.
         * @param frame_data Pointer to decoded protobuf payload bytes.
         * @param frame_length Length of protobuf payload in bytes.
         * @param raw_wire_data Pointer to full wire frame including varint prefix.
         * @param raw_wire_length Length of full wire frame in bytes.
         * @param bytes_consumed Number of bytes consumed by varint prefix.
         * @param stream_websocket_instance Dedicated child stream instance pointer.
         * @returns True if frame processed without fatal violation, false otherwise.
         */
        bool process_incoming_frame(struct lws *websocket_instance, PeerSession *session, uint8_t const *frame_data, std::size_t const frame_length, uint8_t const *raw_wire_data, std::size_t const raw_wire_length, std::size_t const bytes_consumed, struct lws *stream_websocket_instance = nullptr)
        {
            return this->mesh_engine().inbound_pipeline().ingress_dispatcher().process_incoming_frame(websocket_instance, session, frame_data, frame_length, raw_wire_data, raw_wire_length, bytes_consumed, stream_websocket_instance);
        }

        /**
         * @brief Disconnect a peer session and purge associated state.
         * @param websocket_instance Connection instance pointer.
         */
        void disconnect_peer(struct lws *websocket_instance)
        {
            this->mesh_engine().disconnect_peer(websocket_instance);
        }

        /**
         * @brief Send a handshake frame to a peer session.
         * @param websocket_instance Connection instance pointer.
         */
        void send_handshake(struct lws *websocket_instance)
        {
            this->mesh_engine().session_manager().send_handshake(websocket_instance);
        }

        /**
         * @brief Check whether strict passing filtering is active for a subject.
         * @param subject Subject string to evaluate.
         * @returns True if strict passing is active, false otherwise.
         */
        [[nodiscard]] bool is_strict_passing_active(std::string const &subject = {}) const noexcept
        {
            return this->mesh_engine().inbound_pipeline().ingress_dispatcher().is_strict_passing_active(subject);
        }

        /**
         * @brief Access the shared memory manager pointer.
         * @returns Pointer to SharedMemoryManager.
         */
        [[nodiscard]] SharedMemoryManager *shared_memory_manager() const noexcept
        {
            return CommunicationTestAccess::shared_memory_manager(*this);
        }

        /**
         * @brief Access the configuration instance.
         * @returns Const reference to Configuration.
         */
        [[nodiscard]] Configuration const &configuration() const noexcept
        {
            return CommunicationTestAccess::configuration(*this);
        }

        /**
         * @brief Access the TLS credentials instance.
         * @returns Reference to TransportLayerSecurityCertificate.
         */
        [[nodiscard]] TransportLayerSecurityCertificate &tls_credentials() noexcept
        {
            return CommunicationTestAccess::tls_credentials(*this);
        }

        /**
         * @brief Access the network reactor instance.
         * @returns Reference to NetworkReactor.
         */
        [[nodiscard]] NetworkReactor &network_reactor() noexcept
        {
            return CommunicationTestAccess::network_reactor(*this);
        }

        /**
         * @brief Access the network reactor instance (const overload).
         * @returns Const reference to NetworkReactor.
         */
        [[nodiscard]] NetworkReactor const &network_reactor() const noexcept
        {
            return CommunicationTestAccess::network_reactor(*this);
        }

        /**
         * @brief Access the mesh engine instance.
         * @returns Reference to MeshEngine.
         */
        [[nodiscard]] MeshEngine &mesh_engine() noexcept
        {
            return CommunicationTestAccess::mesh_engine(*this);
        }

        /**
         * @brief Access the mesh engine instance (const overload).
         * @returns Const reference to MeshEngine.
         */
        [[nodiscard]] MeshEngine const &mesh_engine() const noexcept
        {
            return CommunicationTestAccess::mesh_engine(*this);
        }

        /**
         * @brief Access the peer session manager.
         * @returns Reference to MeshSessionManager.
         */
        [[nodiscard]] MeshSessionManager &peer_session_manager() noexcept
        {
            return CommunicationTestAccess::peer_session_manager(*this);
        }

        /**
         * @brief Access the peer session manager (const overload).
         * @returns Const reference to MeshSessionManager.
         */
        [[nodiscard]] MeshSessionManager const &peer_session_manager() const noexcept
        {
            return CommunicationTestAccess::peer_session_manager(*this);
        }

        /**
         * @brief Access the network reactor instance via websocket alias.
         * @returns Reference to NetworkReactor.
         */
        [[nodiscard]] NetworkReactor &websocket_reactor() noexcept
        {
            return CommunicationTestAccess::websocket_reactor(*this);
        }

        /**
         * @brief Access the network reactor instance via websocket alias (const overload).
         * @returns Const reference to NetworkReactor.
         */
        [[nodiscard]] NetworkReactor const &websocket_reactor() const noexcept
        {
            return CommunicationTestAccess::websocket_reactor(*this);
        }

        /**
         * @brief Access the inbound message pipeline.
         * @returns Reference to InboundMessagePipeline.
         */
        [[nodiscard]] InboundMessagePipeline &ingress_processor() noexcept
        {
            return CommunicationTestAccess::ingress_processor(*this);
        }

        /**
         * @brief Access the inbound message pipeline (const overload).
         * @returns Const reference to InboundMessagePipeline.
         */
        [[nodiscard]] InboundMessagePipeline const &ingress_processor() const noexcept
        {
            return CommunicationTestAccess::ingress_processor(*this);
        }

        /**
         * @brief Access the outbound broadcast pipeline.
         * @returns Reference to OutboundBroadcastPipeline.
         */
        [[nodiscard]] OutboundBroadcastPipeline &outbound_pipeline() noexcept
        {
            return CommunicationTestAccess::outbound_pipeline(*this);
        }

        /**
         * @brief Access the outbound broadcast pipeline (const overload).
         * @returns Const reference to OutboundBroadcastPipeline.
         */
        [[nodiscard]] OutboundBroadcastPipeline const &outbound_pipeline() const noexcept
        {
            return CommunicationTestAccess::outbound_pipeline(*this);
        }

        /**
         * @brief Access the scheduled event manager.
         * @returns Reference to ScheduledEventManager.
         */
        [[nodiscard]] utility::ScheduledEventManager &scheduled_event_manager() noexcept
        {
            return CommunicationTestAccess::scheduled_event_manager(*this);
        }

        /**
         * @brief Access the scheduled event manager (const overload).
         * @returns Const reference to ScheduledEventManager.
         */
        [[nodiscard]] utility::ScheduledEventManager const &scheduled_event_manager() const noexcept
        {
            return CommunicationTestAccess::scheduled_event_manager(*this);
        }

        /**
         * @brief Access the shared transport context.
         * @returns Reference to SharedTransportContext.
         */
        [[nodiscard]] SharedTransportContext &transport_context() noexcept
        {
            return CommunicationTestAccess::transport_context(*this);
        }

        /**
         * @brief Access the shared transport context (const overload).
         * @returns Const reference to SharedTransportContext.
         */
        [[nodiscard]] SharedTransportContext const &transport_context() const noexcept
        {
            return CommunicationTestAccess::transport_context(*this);
        }

        /**
         * @brief Access the recursive session mutex.
         * @returns Reference to recursive mutex.
         */
        [[nodiscard]] std::recursive_mutex &session_mutex() const noexcept
        {
            return CommunicationTestAccess::session_mutex(*this);
        }

        /**
         * @brief Access the outbound lock-free queue.
         * @returns Reference to outbound queue.
         */
        [[nodiscard]] MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue() noexcept
        {
            return CommunicationTestAccess::outbound_queue(*this);
        }

        /**
         * @brief Access the message descriptor pool.
         * @returns Const reference to shared pointer holding MessageDescriptorPool.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptorPool> const &descriptor_pool() const noexcept
        {
            return CommunicationTestAccess::descriptor_pool(*this);
        }

        /**
         * @brief Count pending reliable relays in the relay router.
         * @returns Number of pending reliable relays.
         */
        [[nodiscard]] std::size_t pending_reliable_relays_count() const noexcept
        {
            return CommunicationTestAccess::pending_reliable_relays_count(*this);
        }

        /**
         * @brief Trigger immediate draining of pending reliable relays.
         */
        void drain_pending_reliable_relays_now() noexcept
        {
            CommunicationTestAccess::drain_pending_reliable_relays_now(*this);
        }

        /**
         * @brief Lookup the subject string for a tracked outbound sequence number.
         * @param sequence_number Sequence number to query.
         * @returns Optional containing subject string if found.
         */
        [[nodiscard]] std::optional<std::string> lookup_sequence_subject(uint64_t const sequence_number) const noexcept
        {
            return CommunicationTestAccess::lookup_sequence_subject(*this, sequence_number);
        }

        /**
         * @brief Simulate connection or stream destruction for testing.
         * @param websocket_instance Destroyed instance pointer.
         */
        void handle_destroy(struct lws *websocket_instance)
        {
            CommunicationTestAccess::handle_destroy(*this, websocket_instance);
        }
    };
} // namespace sss::communication
