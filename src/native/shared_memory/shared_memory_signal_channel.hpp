#pragma once

#include <sss/communication/communication.hpp>

#include "common/shared_memory_signal_packet.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>

namespace sss::communication
{
    /**
     * @brief Local Linux abstract AF_UNIX datagram channel for zero-protobuf shared memory signaling.
     */
    class SharedMemorySignalChannel
    {
    public:
        /**
         * @brief Default maximum number of incoming signal packets drained per invocation.
         */
        static constexpr std::size_t DEFAULT_MAXIMUM_DRAIN_PACKETS = 256U;

        /**
         * @brief Construct and bind a non-blocking abstract AF_UNIX SOCK_DGRAM signaling channel.
         * @param local_node_identifier Permanent 16-byte binary identifier of the local node.
         * @param machine_boot_identifier Local host 16-byte Linux kernel boot identifier.
         */
        explicit SharedMemorySignalChannel(NodeIdentifier const &local_node_identifier, NodeIdentifier const &machine_boot_identifier);

        /**
         * @brief Close the bound local signaling socket if open.
         */
        ~SharedMemorySignalChannel();

        SharedMemorySignalChannel(SharedMemorySignalChannel const &) = delete;
        SharedMemorySignalChannel &operator=(SharedMemorySignalChannel const &) = delete;
        SharedMemorySignalChannel(SharedMemorySignalChannel &&) = delete;
        SharedMemorySignalChannel &operator=(SharedMemorySignalChannel &&) = delete;

        /**
         * @brief Check whether the signaling channel socket is valid and bound.
         * @returns True if the socket file descriptor is open and ready, false otherwise.
         */
        [[nodiscard]] bool is_valid() const noexcept;

        /**
         * @brief Retrieve the underlying non-blocking socket file descriptor for poll registration.
         * @returns Bound socket file descriptor, or negative one when invalid.
         */
        [[nodiscard]] int file_descriptor() const noexcept;

        /**
         * @brief Probe whether a peer node holds an active signaling socket under the same local boot identifier.
         * @param peer_identifier Remote peer binary node identifier.
         * @returns True if a local same-boot signaling socket exists for peer_identifier, false otherwise.
         */
        [[nodiscard]] bool probe_peer_available(NodeIdentifier const &peer_identifier) const noexcept;

        /**
         * @brief Send a non-blocking shared memory notification datagram to a local peer.
         * @param target_peer_identifier Destination local peer binary node identifier.
         * @param notification Shared memory notification payload metadata to transmit.
         * @returns Transmission outcome indicating success, transient backpressure, or peer unavailability.
         */
        [[nodiscard]] SharedMemorySignalSendResult send_notification(NodeIdentifier const &target_peer_identifier, SharedMemoryNotification const &notification) const noexcept;

        /**
         * @brief Send a non-blocking shared memory lease acknowledgment datagram to a local peer.
         * @param target_peer_identifier Destination local peer binary node identifier.
         * @param origin_identifier Original message publisher binary node identifier.
         * @param sequence_number Sequence number of the acknowledged shared memory message.
         * @returns Transmission outcome indicating success, transient backpressure, or peer unavailability.
         */
        [[nodiscard]] SharedMemorySignalSendResult send_acknowledgment(NodeIdentifier const &target_peer_identifier, NodeIdentifier const &origin_identifier, uint64_t const sequence_number) const noexcept;

        /**
         * @brief Build a validated stack-allocated shared memory notification datagram packet without heap allocation.
         * @param local_node_identifier Local sender node identifier.
         * @param origin_node_identifier Original publisher node identifier (defaults to local if empty).
         * @param sequence_number Non-zero sequence number assigned to the message.
         * @param shared_memory_offset Payload byte offset inside the shared memory arena.
         * @param shared_memory_length Payload byte length inside the shared memory arena.
         * @param subject Subject string view (truncated at MAXIMUM_SUBJECT_LENGTH if needed).
         * @param reliability_mode Delivery reliability classification.
         * @param timestamp_milliseconds Origin timestamp in milliseconds.
         * @returns Zero-allocation trivially copyable notification packet ready for send_packet().
         */
        [[nodiscard]] static SharedMemorySignalPacket make_notification_packet(NodeIdentifier const &local_node_identifier, NodeIdentifier const &origin_node_identifier, uint64_t const sequence_number, uint64_t const shared_memory_offset, uint64_t const shared_memory_length, std::string_view const subject, ReliabilityMode const reliability_mode, uint64_t const timestamp_milliseconds) noexcept;

        /**
         * @brief Send a populated fixed-layout packet to the abstract socket address of target_peer_identifier.
         * @param target_peer_identifier Destination peer binary node identifier.
         * @param packet Populated signal packet to transmit.
         * @returns Transmission outcome status code.
         */
        [[nodiscard]] SharedMemorySignalSendResult send_packet(NodeIdentifier const &target_peer_identifier, SharedMemorySignalPacket const &packet) const noexcept;

        /**
         * @brief Drain validated incoming shared memory notification and acknowledgment datagrams.
         * @param on_notification Callback invoked for each validated notification packet.
         * @param on_acknowledgment Callback invoked for each validated acknowledgment packet.
         * @param maximum_packets Maximum number of datagrams to read during this drain pass.
         * @returns Count of valid signal packets dispatched during this pass.
         */
        std::size_t drain_incoming(std::function<void(SharedMemoryNotification const &)> const &on_notification, std::function<void(SharedMemoryAcknowledgment const &)> const &on_acknowledgment, std::size_t const maximum_packets = DEFAULT_MAXIMUM_DRAIN_PACKETS) noexcept;

    private:
        /**
         * @brief Local node binary identifier stamped on outgoing signal packets.
         */
        NodeIdentifier m_local_node_identifier;

        /**
         * @brief Local host machine boot identifier scoping abstract socket names to this host boot.
         */
        NodeIdentifier m_machine_boot_identifier;

        /**
         * @brief Non-blocking AF_UNIX SOCK_DGRAM socket file descriptor, or negative one if closed.
         */
        int m_socket_file_descriptor;
    };
} // namespace sss::communication
