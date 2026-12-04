#pragma once

#include <sss/communication/communication.hpp>

#include <array>
#include <cstdint>
#include <string>
#include <type_traits>

namespace sss::communication
{
    /**
     * @brief Identifies the message kind carried by a local shared memory control datagram.
     */
    enum class SharedMemorySignalKind : uint8_t
    {
        /**
         * @brief Notification announcing a newly written shared memory ring payload.
         */
        NOTIFICATION = 1U,

        /**
         * @brief Acknowledgment permitting the publisher to release its shared memory lease.
         */
        ACKNOWLEDGMENT = 2U
    };

    /**
     * @brief Reports the outcome of sending a local shared memory control datagram.
     */
    enum class SharedMemorySignalSendResult : uint8_t
    {
        /**
         * @brief Datagram was accepted by the local UNIX socket without blocking.
         */
        SENT = 0U,

        /**
         * @brief Local UNIX socket send buffer is temporarily full and should retry later.
         */
        WOULD_BLOCK = 1U,

        /**
         * @brief Target peer socket is unreachable or disconnected on this host.
         */
        PEER_UNAVAILABLE = 2U,

        /**
         * @brief Caller provided invalid arguments or an uninitialized channel.
         */
        INVALID_ARGUMENT = 3U
    };

    /**
     * @brief Decoded shared memory notification metadata received over the local signaling channel.
     */
    struct SharedMemoryNotification
    {
        /**
         * @brief Binary node identifier of the immediate local peer that wrote the shared memory block.
         */
        NodeIdentifier sender_node_identifier{};

        /**
         * @brief Originating publisher binary node identifier for lease and routing correlation.
         */
        NodeIdentifier source_identifier{};

        /**
         * @brief Delivery reliability mode associated with the logical message.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Logical sequence number assigned to the shared memory payload.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Byte offset within the local sender shared memory ring buffer.
         */
        uint64_t shared_memory_offset{0ULL};

        /**
         * @brief Payload byte length written inside the shared memory ring block.
         */
        uint64_t shared_memory_length{0ULL};

        /**
         * @brief Origin message creation timestamp in milliseconds since Unix epoch.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief Topic subject string associated with the shared memory message.
         */
        std::string subject{};
    };

    /**
     * @brief Decoded shared memory lease acknowledgment received over the local signaling channel.
     */
    struct SharedMemoryAcknowledgment
    {
        /**
         * @brief Binary node identifier of the local peer that finished reading the payload.
         */
        NodeIdentifier sender_node_identifier{};

        /**
         * @brief Originating publisher binary node identifier owning the lease.
         */
        NodeIdentifier origin_identifier{};

        /**
         * @brief Logical sequence number whose lease can now be released.
         */
        uint64_t sequence_number{0ULL};
    };

    /**
     * @brief Fixed-layout datagram payload exchanged over abstract AF_UNIX SOCK_DGRAM sockets.
     */
    struct SharedMemorySignalPacket
    {
        /**
         * @brief Magic signature identifying valid local shared memory signaling datagrams ("SSM2").
         */
        static constexpr uint32_t MAGIC_SIGNATURE = 0x53534D32U;

        /**
         * @brief Packet magic signature expected to equal MAGIC_SIGNATURE.
         */
        uint32_t magic{MAGIC_SIGNATURE};

        /**
         * @brief Wire SharedMemorySignalKind discriminator byte.
         */
        uint8_t kind{0U};

        /**
         * @brief Wire ReliabilityMode discriminator byte (0 for RELIABLE, 1 for UNRELIABLE).
         */
        uint8_t reliability_mode{0U};

        /**
         * @brief Byte length of the valid prefix inside subject_bytes.
         */
        uint16_t subject_length{0U};

        /**
         * @brief Binary node identifier of the immediate local sender peer.
         */
        NodeIdentifier sender_node_identifier{};

        /**
         * @brief Binary node identifier of the original message publisher node.
         */
        NodeIdentifier origin_node_identifier{};

        /**
         * @brief Logical sequence number of the shared memory notification or acknowledgment.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Byte offset within the shared memory ring for NOTIFICATION packets.
         */
        uint64_t shared_memory_offset{0ULL};

        /**
         * @brief Byte length of payload data in shared memory for NOTIFICATION packets.
         */
        uint64_t shared_memory_length{0ULL};

        /**
         * @brief Creation timestamp in milliseconds since Unix epoch for NOTIFICATION packets.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief Inline fixed-capacity storage holding the message subject characters.
         */
        std::array<char, MAXIMUM_SUBJECT_LENGTH> subject_bytes{};
    };

    static_assert(std::is_trivially_copyable<SharedMemorySignalPacket>::value, "SharedMemorySignalPacket must remain trivially copyable for raw socket transmission.");
} // namespace sss::communication
