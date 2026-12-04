#pragma once

#include <sss/communication/communication.hpp>

#include "common/peer_endpoint.hpp"
#include "context/transport_services.hpp"
#include "core_types.hpp"
#include "mesh/active_sequence_store.hpp"
#include "mesh/inbound_message_receiver.hpp"
#include "mesh/mesh_connection_host.hpp"
#include "mesh/mesh_router.hpp"
#include "mesh/mesh_session_manager.hpp"
#include "mesh/peer_transmitter.hpp"
#include "network/network_event_listener.hpp"
#include "network/peer_sequence_drop_observer.hpp"
#include "network/peer_table.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Unified mesh engine coordinating peer sessions, outbound routing, and ingress reassembly.
     */
    class MeshEngine : public NetworkEventListener, public PeerSequenceDropObserver, public MeshConnectionHost
    {
        friend class CommunicationTestAccess;

    public:
        /**
         * @brief Construct the unified mesh engine.
         * @param context Non-owning runtime service bundle.
         * @param inbound_receiver Observer receiving completed inbound messages.
         */
        explicit MeshEngine(TransportServices &context, InboundMessageReceiver *const inbound_receiver);

        /**
         * @brief Destructor.
         */
        ~MeshEngine() override = default;

        MeshEngine(MeshEngine const &) = delete;
        MeshEngine &operator=(MeshEngine const &) = delete;
        MeshEngine(MeshEngine &&) = delete;
        MeshEngine &operator=(MeshEngine &&) = delete;

        /**
         * @brief Handle transport connection establishment.
         * @param transport_handle Accepted or outbound connection handle.
         */
        void on_connection_established(core::TransportHandle const transport_handle) override;

        /**
         * @brief Handle transport connection teardown and clean up associated session and relays.
         * @param transport_handle Destroyed primary or child stream handle.
         */
        void on_connection_destroyed(core::TransportHandle const transport_handle) override;

        /**
         * @brief Process incoming transport stream bytes through framing, filtering, relaying, and reassembly.
         * @param transport_handle Receiving primary or child stream handle.
         * @param data_buffer Pointer to received byte slice.
         * @param length Number of received bytes.
         */
        void on_wire_data_received(core::TransportHandle const transport_handle, uint8_t const *data_buffer, std::size_t const length) override;

        /**
         * @brief Handle write readiness notification on a peer or child stream handle.
         * @param transport_handle Writable transport handle.
         */
        void on_peer_writable(core::TransportHandle const transport_handle) override;

        /**
         * @brief Broadcast a local payload across permitted connected peers.
         * @param subject Topic subject string.
         * @param payload Pointer to raw payload bytes.
         * @param size Payload byte length.
         * @param mode Requested delivery reliability mode.
         * @returns True if broadcast was accepted and dispatched or queued cleanly.
         */
        bool broadcast(std::string const &subject, uint8_t const *payload, std::size_t const size, ReliabilityMode const mode);

        /**
         * @brief Flush pending shared memory retry signals, acknowledgments, and deferred reliable relays.
         */
        void service_pending_transmissions();

        /**
         * @brief Drain incoming AF_UNIX shared memory notification and acknowledgment datagrams.
         */
        void service_shared_memory_signals();

        /**
         * @brief Drain completed reassemblies from MeshCore and resume paused ingress streams once clear.
         * @param maximum_messages Maximum assemblies to drain in this pass.
         */
        void drain_inbound_messages(std::size_t const maximum_messages = DEFAULT_MAXIMUM_INBOUND_DRAIN);

        /**
         * @brief Re-evaluate flow-controlled paused streams after staging queue capacity frees up.
         */
        void on_inbound_capacity_relaxed();

        /**
         * @brief Evict unreferenced active sequence entries when external payload leases release.
         */
        void reclaim_unreferenced_sequences();

        /**
         * @brief Expire timed-out reassembly contexts and pending reliable relays.
         * @param current_time Reference monotonic timestamp.
         */
        void evict_stale_reassemblies(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Initiate outbound connection to a known peer endpoint.
         * @param peer_endpoint Destination peer endpoint descriptor.
         */
        void connect_to_peer(PeerEndpoint const &peer_endpoint);

        /**
         * @brief Disconnect a peer connection and tear down associated state if immediately inactive.
         * @param websocket_instance Target transport handle.
         */
        void disconnect_peer(core::TransportHandle const websocket_instance);

        /**
         * @brief Process handshake retransmissions and reconnect timers.
         * @param current_timestamp Current monotonic timestamp.
         */
        void service_peer_maintenance(std::chrono::steady_clock::time_point const current_timestamp);

        /**
         * @brief Process a validated incoming shared memory notification packet.
         * @param notification Incoming shared memory notification metadata.
         */
        void handle_shared_memory_notification(SharedMemoryNotification const &notification);

        /**
         * @brief Check whether strict passing filtering is active on connected peer sessions.
         * @param subject Optional topic subject evaluated against non-strict empty checks.
         * @returns True if any connected peer enforces passing restrictions or strict mode.
         */
        [[nodiscard]] bool is_strict_passing_active(std::string const &subject = {}) const noexcept;

        /**
         * @brief Query count of handshake-completed connected peer sessions.
         * @returns Connected peer session count.
         */
        [[nodiscard]] std::size_t connected_peers_count() const noexcept;

        /**
         * @brief Query cumulative count of messages delivered over shared memory IPC.
         * @returns Total shared memory messages received.
         */
        [[nodiscard]] std::size_t total_shared_memory_messages_received() const noexcept;

        /**
         * @brief Access mutable peer session table.
         * @returns Reference to PeerTable.
         */
        [[nodiscard]] PeerTable &session_store() noexcept;

        /**
         * @brief Access constant peer session table.
         * @returns Const reference to PeerTable.
         */
        [[nodiscard]] PeerTable const &session_store() const noexcept;

        /**
         * @brief Access mutable active sequence replay store.
         * @returns Reference to ActiveSequenceStore.
         */
        [[nodiscard]] ActiveSequenceStore &active_sequences() noexcept;

        /**
         * @brief Access constant active sequence replay store.
         * @returns Const reference to ActiveSequenceStore.
         */
        [[nodiscard]] ActiveSequenceStore const &active_sequences() const noexcept;

        /**
         * @brief Access mutable peer wire and shared memory transmitter.
         * @returns Reference to PeerTransmitter.
         */
        [[nodiscard]] PeerTransmitter &transmitter() noexcept;

        /**
         * @brief Access constant peer wire and shared memory transmitter.
         * @returns Const reference to PeerTransmitter.
         */
        [[nodiscard]] PeerTransmitter const &transmitter() const noexcept;

        /**
         * @brief Access mutable unified mesh router.
         * @returns Reference to MeshRouter.
         */
        [[nodiscard]] MeshRouter &router() noexcept;

        /**
         * @brief Access constant unified mesh router.
         * @returns Const reference to MeshRouter.
         */
        [[nodiscard]] MeshRouter const &router() const noexcept;

        /**
         * @brief Access mutable mesh session manager.
         * @returns Reference to MeshSessionManager.
         */
        [[nodiscard]] MeshSessionManager &session_manager() noexcept;

    private:
        /**
         * @brief Default upper bound on completed assemblies drained per pass.
         */
        static constexpr std::size_t DEFAULT_MAXIMUM_INBOUND_DRAIN = 64;

        /**
         * @brief Notify core and router when a peer session drops or evicts a sequence.
         * @param session_handle Transport handle of the dropping session.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Sequence number dropped.
         */
        void on_sequence_dropped(core::TransportHandle const session_handle, NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept override;

        /**
         * @brief Handle teardown triggered by session manager or router write failure.
         * @param transport_handle Disconnected primary or child stream handle.
         */
        void on_transport_connection_closed(core::TransportHandle const transport_handle) override;

        /**
         * @brief Non-owning runtime service bundle.
         */
        TransportServices &m_context;

        /**
         * @brief Non-owning receiver accepting delivered inbound messages and tracking backpressure.
         */
        InboundMessageReceiver *m_inbound_receiver;

        /**
         * @brief Owned registry of active peer sessions and reconnect cooldowns.
         */
        PeerTable m_session_store;

        /**
         * @brief Owned cache of active local reliable sequences for late-joining peer sync.
         */
        ActiveSequenceStore m_active_sequences;

        /**
         * @brief Owned per-peer stream pump, shared memory dispatcher, and ACK retry manager.
         */
        PeerTransmitter m_transmitter;

        /**
         * @brief Owned split-horizon relay router and deferred reliable relay tracker.
         */
        MeshRouter m_router;

        /**
         * @brief Owned peer session handshake, lifecycle, and reconnection coordinator.
         */
        MeshSessionManager m_session_manager;
    };
} // namespace sss::communication
