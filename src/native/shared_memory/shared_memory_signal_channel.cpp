#include "shared_memory/shared_memory_signal_channel.hpp"

#include "core_types.hpp"

#include <cerrno>
#include <cstring>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Requested kernel send and receive buffer capacity in bytes for burst datagram signaling (2 MiB).
         */
        constexpr int SOCKET_BUFFER_CAPACITY_BYTES = (2 * 1024 * 1024);

        /**
         * @brief Hexadecimal digit lookup table used to format abstract socket addresses without allocations.
         */
        constexpr char HEXADECIMAL_DIGITS[] = "0123456789abcdef";

        /**
         * @brief Number of hex characters formatted per byte.
         */
        constexpr std::size_t HEXADECIMAL_CHARACTERS_PER_BYTE = 2U;

        /**
         * @brief Number of hex characters representing one 16-byte node or boot identifier.
         */
        constexpr std::size_t IDENTIFIER_HEX_LENGTH = (NODE_IDENTIFIER_BYTE_LENGTH * HEXADECIMAL_CHARACTERS_PER_BYTE);

        /**
         * @brief Prefix string placed after the leading NUL byte in Linux abstract UNIX socket addresses.
         */
        constexpr char ABSTRACT_SOCKET_PREFIX[] = "sss_shm_";

        /**
         * @brief Byte length of the abstract socket prefix without trailing null terminator.
         */
        constexpr std::size_t ABSTRACT_SOCKET_PREFIX_LENGTH = (sizeof(ABSTRACT_SOCKET_PREFIX) - 1U);

        /**
         * @brief Exact sockaddr length for an initialized Linux abstract UNIX domain address.
         * @param machine_boot_identifier Host machine boot identifier.
         * @param node_identifier Peer or local binary node identifier.
         * @param[out] socket_address Output UNIX socket address structure.
         * @returns Valid socklen_t passed to bind, connect, or sendto.
         */
        [[nodiscard]] socklen_t build_abstract_socket_address(NodeIdentifier const &machine_boot_identifier, NodeIdentifier const &node_identifier, struct sockaddr_un &socket_address) noexcept
        {
            std::memset(&socket_address, 0, sizeof(socket_address));
            socket_address.sun_family = AF_UNIX;

            std::size_t write_cursor = 0U;
            socket_address.sun_path[write_cursor] = '\0';
            ++write_cursor;

            std::memcpy((socket_address.sun_path + write_cursor), ABSTRACT_SOCKET_PREFIX, ABSTRACT_SOCKET_PREFIX_LENGTH);
            write_cursor += ABSTRACT_SOCKET_PREFIX_LENGTH;

            for (uint8_t const byte_value : machine_boot_identifier)
            {
                socket_address.sun_path[write_cursor] = HEXADECIMAL_DIGITS[((byte_value >> 4U) & 0x0FU)];
                socket_address.sun_path[(write_cursor + 1U)] = HEXADECIMAL_DIGITS[(byte_value & 0x0FU)];
                write_cursor += HEXADECIMAL_CHARACTERS_PER_BYTE;
            }

            socket_address.sun_path[write_cursor] = '_';
            ++write_cursor;

            for (uint8_t const byte_value : node_identifier)
            {
                socket_address.sun_path[write_cursor] = HEXADECIMAL_DIGITS[((byte_value >> 4U) & 0x0FU)];
                socket_address.sun_path[(write_cursor + 1U)] = HEXADECIMAL_DIGITS[(byte_value & 0x0FU)];
                write_cursor += HEXADECIMAL_CHARACTERS_PER_BYTE;
            }

            static_assert(((1U + ABSTRACT_SOCKET_PREFIX_LENGTH + IDENTIFIER_HEX_LENGTH + 1U + IDENTIFIER_HEX_LENGTH) < sizeof(socket_address.sun_path)), "Abstract socket name exceeds sun_path capacity.");
            return static_cast<socklen_t>((offsetof(struct sockaddr_un, sun_path) + write_cursor));
        }

        /**
         * @brief Check whether a datagram ancillary control chain includes valid same-user kernel credentials.
         * @param message_header Received message header whose control buffer holds kernel ancillary messages.
         * @param expected_user_identifier Expected local effective UID.
         * @returns True if SCM_CREDENTIALS is present with matching effective UID, false otherwise.
         */
        [[nodiscard]] bool has_matching_kernel_credentials(struct msghdr const &message_header, uid_t const expected_user_identifier) noexcept
        {
            if ((message_header.msg_flags & MSG_TRUNC) != 0)
                return false;

            for (struct cmsghdr const *control_header = CMSG_FIRSTHDR(&message_header); control_header != nullptr; control_header = CMSG_NXTHDR(const_cast<struct msghdr *>(&message_header), const_cast<struct cmsghdr *>(control_header)))
            {
                if ((control_header->cmsg_level == SOL_SOCKET) && (control_header->cmsg_type == SCM_CREDENTIALS) && (control_header->cmsg_len >= CMSG_LEN(sizeof(struct ucred))))
                {
                    struct ucred peer_credentials{};
                    std::memcpy(&peer_credentials, CMSG_DATA(control_header), sizeof(peer_credentials));
                    return (peer_credentials.uid == expected_user_identifier);
                }
            }

            return false;
        }
    } // namespace

    SharedMemorySignalChannel::SharedMemorySignalChannel(NodeIdentifier const &local_node_identifier, NodeIdentifier const &machine_boot_identifier)
        : m_local_node_identifier(local_node_identifier),
          m_machine_boot_identifier(machine_boot_identifier),
          m_socket_file_descriptor(-1)
    {
        if (core::is_node_identifier_empty(local_node_identifier) || core::is_node_identifier_empty(machine_boot_identifier))
            return;

        int const created_file_descriptor = socket(AF_UNIX, (SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC), 0);
        if (created_file_descriptor < 0)
            return;

        int const pass_credentials = 1;
        if (setsockopt(created_file_descriptor, SOL_SOCKET, SO_PASSCRED, &pass_credentials, sizeof(pass_credentials)) != 0)
        {
            close(created_file_descriptor);
            return;
        }

        (void)setsockopt(created_file_descriptor, SOL_SOCKET, SO_RCVBUF, &SOCKET_BUFFER_CAPACITY_BYTES, sizeof(SOCKET_BUFFER_CAPACITY_BYTES));
        (void)setsockopt(created_file_descriptor, SOL_SOCKET, SO_SNDBUF, &SOCKET_BUFFER_CAPACITY_BYTES, sizeof(SOCKET_BUFFER_CAPACITY_BYTES));

        struct sockaddr_un local_address{};
        socklen_t const address_length = build_abstract_socket_address(this->m_machine_boot_identifier, this->m_local_node_identifier, local_address);
        if (bind(created_file_descriptor, reinterpret_cast<struct sockaddr const *>(&local_address), address_length) != 0)
        {
            close(created_file_descriptor);
            return;
        }

        this->m_socket_file_descriptor = created_file_descriptor;
    }

    SharedMemorySignalChannel::~SharedMemorySignalChannel()
    {
        if (this->m_socket_file_descriptor >= 0)
        {
            close(this->m_socket_file_descriptor);
            this->m_socket_file_descriptor = -1;
        }
    }

    bool SharedMemorySignalChannel::is_valid() const noexcept
    {
        return (this->m_socket_file_descriptor >= 0);
    }

    int SharedMemorySignalChannel::file_descriptor() const noexcept
    {
        return this->m_socket_file_descriptor;
    }

    bool SharedMemorySignalChannel::probe_peer_available(NodeIdentifier const &peer_identifier) const noexcept
    {
        if (!this->is_valid() || core::is_node_identifier_empty(peer_identifier))
            return false;

        int const probe_file_descriptor = socket(AF_UNIX, (SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC), 0);
        if (probe_file_descriptor < 0)
            return false;

        struct sockaddr_un peer_address{};
        socklen_t const address_length = build_abstract_socket_address(this->m_machine_boot_identifier, peer_identifier, peer_address);
        int const connect_result = connect(probe_file_descriptor, reinterpret_cast<struct sockaddr const *>(&peer_address), address_length);
        close(probe_file_descriptor);
        return (connect_result == 0);
    }

    SharedMemorySignalSendResult SharedMemorySignalChannel::send_packet(NodeIdentifier const &target_peer_identifier, SharedMemorySignalPacket const &packet) const noexcept
    {
        if (!this->is_valid() || core::is_node_identifier_empty(target_peer_identifier))
            return SharedMemorySignalSendResult::INVALID_ARGUMENT;

        struct sockaddr_un peer_address{};
        socklen_t const address_length = build_abstract_socket_address(this->m_machine_boot_identifier, target_peer_identifier, peer_address);

        ssize_t const bytes_sent = sendto(this->m_socket_file_descriptor, &packet, sizeof(packet), (MSG_DONTWAIT | MSG_NOSIGNAL), reinterpret_cast<struct sockaddr const *>(&peer_address), address_length);
        if (bytes_sent == static_cast<ssize_t>(sizeof(packet)))
            return SharedMemorySignalSendResult::SENT;

        int const error_number = errno;
        if ((error_number == EAGAIN) || (error_number == EWOULDBLOCK) || (error_number == ENOBUFS))
            return SharedMemorySignalSendResult::WOULD_BLOCK;

        if ((error_number == ECONNREFUSED) || (error_number == ENOENT) || (error_number == EPIPE))
            return SharedMemorySignalSendResult::PEER_UNAVAILABLE;

        return SharedMemorySignalSendResult::INVALID_ARGUMENT;
    }

    SharedMemorySignalPacket SharedMemorySignalChannel::make_notification_packet(NodeIdentifier const &local_node_identifier, NodeIdentifier const &origin_node_identifier, uint64_t const sequence_number, uint64_t const shared_memory_offset, uint64_t const shared_memory_length, std::string_view const subject, ReliabilityMode const reliability_mode, uint64_t const timestamp_milliseconds) noexcept
    {
        SharedMemorySignalPacket packet{};
        packet.magic = SharedMemorySignalPacket::MAGIC_SIGNATURE;
        packet.kind = static_cast<uint8_t>(SharedMemorySignalKind::NOTIFICATION);
        packet.reliability_mode = ((reliability_mode == ReliabilityMode::RELIABLE) ? 0U : 1U);
        std::size_t const clamped_subject_length = ((subject.size() <= MAXIMUM_SUBJECT_LENGTH) ? subject.size() : MAXIMUM_SUBJECT_LENGTH);
        packet.subject_length = static_cast<uint16_t>(clamped_subject_length);
        packet.sender_node_identifier = local_node_identifier;
        packet.origin_node_identifier = (!core::is_node_identifier_empty(origin_node_identifier) ? origin_node_identifier : local_node_identifier);
        packet.sequence_number = sequence_number;
        packet.shared_memory_offset = shared_memory_offset;
        packet.shared_memory_length = shared_memory_length;
        packet.timestamp_milliseconds = timestamp_milliseconds;
        if (clamped_subject_length > 0)
            std::memcpy(packet.subject_bytes.data(), subject.data(), clamped_subject_length);

        return packet;
    }

    SharedMemorySignalSendResult SharedMemorySignalChannel::send_notification(NodeIdentifier const &target_peer_identifier, SharedMemoryNotification const &notification) const noexcept
    {
        if ((notification.sequence_number == 0ULL) || (notification.subject.size() > MAXIMUM_SUBJECT_LENGTH))
            return SharedMemorySignalSendResult::INVALID_ARGUMENT;

        SharedMemorySignalPacket const packet = SharedMemorySignalChannel::make_notification_packet(this->m_local_node_identifier, notification.source_identifier, notification.sequence_number, notification.shared_memory_offset, notification.shared_memory_length, notification.subject, notification.reliability_mode, notification.timestamp_milliseconds);
        return this->send_packet(target_peer_identifier, packet);
    }

    SharedMemorySignalSendResult SharedMemorySignalChannel::send_acknowledgment(NodeIdentifier const &target_peer_identifier, NodeIdentifier const &origin_identifier, uint64_t const sequence_number) const noexcept
    {
        if (sequence_number == 0ULL)
            return SharedMemorySignalSendResult::INVALID_ARGUMENT;

        SharedMemorySignalPacket packet{};
        packet.magic = SharedMemorySignalPacket::MAGIC_SIGNATURE;
        packet.kind = static_cast<uint8_t>(SharedMemorySignalKind::ACKNOWLEDGMENT);
        packet.reliability_mode = 0U;
        packet.subject_length = 0U;
        packet.sender_node_identifier = this->m_local_node_identifier;
        packet.origin_node_identifier = origin_identifier;
        packet.sequence_number = sequence_number;

        return this->send_packet(target_peer_identifier, packet);
    }

    std::size_t SharedMemorySignalChannel::drain_incoming(std::function<void(SharedMemoryNotification const &)> const &on_notification, std::function<void(SharedMemoryAcknowledgment const &)> const &on_acknowledgment, std::size_t const maximum_packets) noexcept
    {
        if (!this->is_valid() || (maximum_packets == 0U))
            return 0U;

        uid_t const expected_user_identifier = geteuid();
        std::size_t dispatched_count = 0U;

        for (std::size_t iteration_index = 0U; iteration_index < maximum_packets; ++iteration_index)
        {
            SharedMemorySignalPacket packet{};
            struct iovec payload_vector{};
            payload_vector.iov_base = &packet;
            payload_vector.iov_len = sizeof(packet);

            alignas(struct cmsghdr) char control_buffer[CMSG_SPACE(sizeof(struct ucred))]{};
            struct msghdr message_header{};
            message_header.msg_iov = &payload_vector;
            message_header.msg_iovlen = 1U;
            message_header.msg_control = control_buffer;
            message_header.msg_controllen = sizeof(control_buffer);

            ssize_t const bytes_received = recvmsg(this->m_socket_file_descriptor, &message_header, MSG_DONTWAIT);
            if (bytes_received < 0)
            {
                if (errno == EINTR)
                    continue;
                break;
            }

            if (bytes_received != static_cast<ssize_t>(sizeof(packet)))
                continue;

            if (!has_matching_kernel_credentials(message_header, expected_user_identifier))
                continue;

            if ((packet.magic != SharedMemorySignalPacket::MAGIC_SIGNATURE) || (packet.sequence_number == 0ULL) || core::is_node_identifier_empty(packet.sender_node_identifier) || (packet.subject_length > MAXIMUM_SUBJECT_LENGTH))
                continue;

            if (packet.kind == static_cast<uint8_t>(SharedMemorySignalKind::NOTIFICATION))
            {
                if (packet.subject_length == 0U)
                    continue;

                if (on_notification)
                {
                    SharedMemoryNotification notification;
                    notification.sender_node_identifier = packet.sender_node_identifier;
                    notification.source_identifier = (!core::is_node_identifier_empty(packet.origin_node_identifier) ? packet.origin_node_identifier : packet.sender_node_identifier);
                    notification.reliability_mode = ((packet.reliability_mode == 0U) ? ReliabilityMode::RELIABLE : ReliabilityMode::UNRELIABLE);
                    notification.sequence_number = packet.sequence_number;
                    notification.shared_memory_offset = packet.shared_memory_offset;
                    notification.shared_memory_length = packet.shared_memory_length;
                    notification.timestamp_milliseconds = packet.timestamp_milliseconds;
                    notification.subject.assign(packet.subject_bytes.data(), packet.subject_length);
                    on_notification(notification);
                    ++dispatched_count;
                }
            }
            else if (packet.kind == static_cast<uint8_t>(SharedMemorySignalKind::ACKNOWLEDGMENT))
            {
                if (on_acknowledgment)
                {
                    SharedMemoryAcknowledgment acknowledgment;
                    acknowledgment.sender_node_identifier = packet.sender_node_identifier;
                    acknowledgment.origin_identifier = (!core::is_node_identifier_empty(packet.origin_node_identifier) ? packet.origin_node_identifier : packet.sender_node_identifier);
                    acknowledgment.sequence_number = packet.sequence_number;
                    on_acknowledgment(acknowledgment);
                    ++dispatched_count;
                }
            }
        }

        return dispatched_count;
    }
} // namespace sss::communication
