#pragma once

#include <sss/communication/communication.hpp>

#include "common/shared_memory_signal_packet.hpp"
#include "context/transport_services.hpp"
#include "core_types.hpp"
#include "mesh/mesh_connection_host.hpp"
#include "network/peer_session.hpp"
#include "network/peer_table.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Deferred shared memory release acknowledgment awaiting AF_UNIX signal retry.
     */
    struct MeshPendingAcknowledgment
    {
        /**
         * @brief Transport handle identifying the upstream sender peer, if known.
         */
        core::TransportHandle websocket_instance{core::TransportHandle::INVALID};

        /**
         * @brief Endpoint identifier identifying the upstream peer when handle is absent.
         */
        core::EndpointIdentifier endpoint_identifier{core::EndpointIdentifier::INVALID};

        /**
         * @brief Sequence number being acknowledged.
         */
        uint64_t sequence_number{0};

        /**
         * @brief Originating node binary identifier scoping the lease.
         */
        NodeIdentifier origin_identifier{};

        /**
         * @brief Monotonic timestamp when the acknowledgment was queued.
         */
        std::chrono::steady_clock::time_point timestamp;
    };

    /**
     * @brief Targeted transport handles requiring writable notifications after a transmission pump pass.
     */
    struct PendingWriteTargets
    {
        /**
         * @brief True when the session control channel requires a writable notification.
         */
        bool needs_control_write{false};

        /**
         * @brief Deduplicated open reliable stream handles that still have queued outbound chunks.
         */
        std::vector<core::TransportHandle> reliable_stream_handles{};
    };

    /**
     * @brief Low-level per-peer wire stream pump, shared memory signal dispatcher, and acknowledgment retry manager.
     */
    class PeerTransmitter
    {
    public:
        /**
         * @brief Construct a peer transmitter.
         * @param context Non-owning runtime service bundle.
         * @param session_store Non-owning peer session table.
         * @param connection_host Host notified when transport write errors require socket teardown.
         */
        explicit PeerTransmitter(TransportServices &context, PeerTable &session_store, MeshConnectionHost &connection_host);

        /**
         * @brief Default destructor.
         */
        ~PeerTransmitter() = default;

        PeerTransmitter(PeerTransmitter const &) = delete;
        PeerTransmitter &operator=(PeerTransmitter const &) = delete;
        PeerTransmitter(PeerTransmitter &&) = delete;
        PeerTransmitter &operator=(PeerTransmitter &&) = delete;

        /**
         * @brief Compute the bounded reliable stream write byte length constrained by available transmit credit.
         * @param remaining_bytes Number of unsent bytes remaining in the active wire chunk.
         * @param available_credit Available transmit flow-control credit reported by the transport reactor.
         * @returns Maximum byte count safe to pass to the transport write call without exceeding available_credit, or zero when credit is exhausted.
         */
        [[nodiscard]] static std::size_t calculate_reliable_write_length(std::size_t const remaining_bytes, int const available_credit) noexcept;

        /**
         * @brief Determine the minimal set of transport handles that still have queued outbound work on a session.
         * @param session Peer session whose remaining outbound queue is inspected.
         * @returns Targeted control and reliable stream handles to re-arm without waking idle sibling streams.
         */
        [[nodiscard]] static PendingWriteTargets collect_pending_write_targets(PeerSession const &session);

        /**
         * @brief Pump pending wire frames from one peer session onto its primary and child stream sockets.
         * @param websocket_instance Writable primary or child stream transport handle.
         */
        void pump_peer_transmission(core::TransportHandle const websocket_instance);

        /**
         * @brief Build one stack SharedMemorySignalPacket and dispatch to all targets with lazy WOULD_BLOCK retry or lease acknowledgment.
         * @param origin_identifier Originating node binary identifier.
         * @param sequence_number Sequence number.
         * @param shared_memory_offset Payload byte offset in shared memory arena.
         * @param payload_length Payload byte length.
         * @param subject Topic subject string view.
         * @param reliability_mode Delivery reliability mode.
         * @param timestamp_milliseconds Origin timestamp in milliseconds.
         * @param target_peers Filtered target local shared memory peer identifiers.
         */
        void dispatch_shared_memory_signal(NodeIdentifier const &origin_identifier, uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string_view const subject, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, std::vector<NodeIdentifier> const &target_peers);

        /**
         * @brief Dispatch one shared memory signal packet to target_peer_identifier with lazy WOULD_BLOCK buffering or lease acknowledgment on failure.
         * @param target_session Optional resolved peer session for fallback queuing and downgrade tracking.
         * @param target_peer_identifier Destination remote node binary identifier.
         * @param packet Pre-built signal datagram to transmit.
         * @returns True if sent immediately or queued on target_session for retry, false if dropped and acknowledged.
         */
        bool send_shared_memory_signal_to_peer(PeerSession *const target_session, NodeIdentifier const &target_peer_identifier, SharedMemorySignalPacket const &packet);

        /**
         * @brief Flush any buffered shared memory retry datagrams queued on connected sessions.
         */
        void service_shared_memory_signals();

        /**
         * @brief Send a shared memory release acknowledgment or defer on WOULD_BLOCK / channel unavailability.
         * @param websocket_instance Target peer transport handle.
         * @param sequence_number Sequence number to acknowledge.
         * @param origin_identifier Originating node binary identifier.
         */
        void send_acknowledgment(core::TransportHandle const websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier);

        /**
         * @brief Retry deferred shared memory acknowledgments awaiting delivery.
         */
        void retry_pending_acknowledgments();

        /**
         * @brief Remove all pending acknowledgment entries targeting a disconnected peer handle or node identifier.
         * @param websocket_instance Disconnected primary or stream handle.
         * @param active_stream_handles Child stream handles owned by the disconnected peer.
         * @param disconnected_identifier Disconnected remote node identifier.
         */
        void purge_peer_acknowledgments(core::TransportHandle const websocket_instance, std::vector<core::TransportHandle> const &active_stream_handles, NodeIdentifier const &disconnected_identifier);

        /**
         * @brief Access mutable list of pending shared memory acknowledgments.
         * @returns Mutable reference to pending acknowledgments vector.
         */
        [[nodiscard]] std::vector<MeshPendingAcknowledgment> &pending_acknowledgments() noexcept;

        /**
         * @brief Access read-only list of pending shared memory acknowledgments.
         * @returns Const reference to pending acknowledgments vector.
         */
        [[nodiscard]] std::vector<MeshPendingAcknowledgment> const &pending_acknowledgments() const noexcept;

    private:
        /**
         * @brief Queue a deferred acknowledgment entry without creating duplicates.
         * @param websocket_instance Target peer handle (or INVALID when matching by endpoint).
         * @param endpoint_identifier Target endpoint identifier.
         * @param sequence_number Sequence number to acknowledge.
         * @param origin_identifier Originating binary node identifier.
         * @param timestamp Current monotonic timestamp.
         */
        void record_pending_acknowledgment(core::TransportHandle const websocket_instance, core::EndpointIdentifier const endpoint_identifier, uint64_t const sequence_number, NodeIdentifier const &origin_identifier, std::chrono::steady_clock::time_point const timestamp);

        /**
         * @brief Non-owning runtime service bundle.
         */
        TransportServices &m_context;

        /**
         * @brief Non-owning peer session table.
         */
        PeerTable &m_session_store;

        /**
         * @brief Host notified when unrecoverable transport write errors close a socket.
         */
        MeshConnectionHost &m_connection_host;

        /**
         * @brief Deferred shared memory acknowledgments awaiting signal channel retry.
         */
        std::vector<MeshPendingAcknowledgment> m_pending_acknowledgments;
    };
} // namespace sss::communication
