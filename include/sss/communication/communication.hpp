#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sss::communication
{
    /**
     * @brief The transmission reliability modes for mesh frames.
     */
    enum class ReliabilityMode
    {
        /**
         * @brief Reliable stream delivery with retransmissions and acknowledgments.
         */
        RELIABLE = 0,

        /**
         * @brief Unreliable datagram delivery without retransmissions or acknowledgments.
         */
        UNRELIABLE = 1
    };

    /**
     * @brief Maximum permitted byte length of a topic subject.
     *
     * Bounded by the target datagram maximum transmission unit (1200 bytes) minus
     * base wire framing overhead (64 bytes), allowing a subject to occupy the entire Chunk 0.
     */
    constexpr std::size_t MAXIMUM_SUBJECT_LENGTH = 1136;

    /**
     * @brief Size in bytes of a standard binary node identifier.
     */
    constexpr std::size_t NODE_IDENTIFIER_BYTE_LENGTH = 16;

    /**
     * @brief Raw binary unique node identifier.
     */
    using NodeIdentifier = std::array<uint8_t, NODE_IDENTIFIER_BYTE_LENGTH>;

    /**
     * @brief Size in bytes of a SHA-256 certificate digest.
     */
    constexpr std::size_t CERTIFICATE_HASH_BYTE_LENGTH = 32;

    /**
     * @brief Raw SHA-256 fingerprint of a DER-encoded X.509 certificate leaf.
     */
    using CertificateHash = std::array<uint8_t, CERTIFICATE_HASH_BYTE_LENGTH>;

    /**
     * @brief Snapshot of the currently active TLS certificate SHA-256 fingerprint and trust mode.
     */
    struct CertificateHashSnapshot
    {
        /**
         * @brief True when ephemeral self-signed credentials are active, false for CA-signed credentials.
         */
        bool self_signed{false};

        /**
         * @brief Active SHA-256 leaf certificate fingerprint currently loaded into SSL_CTX, or std::nullopt when absent.
         */
        std::optional<CertificateHash> hash{std::nullopt};
    };

    /**
     * @brief A message delivered across the mesh network.
     */
    struct Message
    {
        /**
         * @brief The topic subject of the message.
         */
        std::string subject{};

        /**
         * @brief The unique raw binary identifier of the source node.
         */
        NodeIdentifier source_node_identifier{};

        /**
         * @brief The creation timestamp in milliseconds.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief The zero-copy reference counted payload storage buffer.
         */
        std::shared_ptr<uint8_t const[]> payload{nullptr};

        /**
         * @brief The total size of the message payload in bytes.
         */
        std::size_t payload_size{0};

        /**
         * @brief Default constructor initializing an empty message.
         */
        Message() = default;

        /**
         * @brief Construct a message with fixed array node identifier.
         * @param subject_text Topic subject string.
         * @param source_identifier Binary source node identifier.
         * @param timestamp_milliseconds Timestamp in milliseconds.
         * @param payload_buffer Shared pointer to payload storage buffer.
         * @param size Payload size in bytes.
         */
        Message(std::string subject_text, NodeIdentifier const &source_identifier, int64_t timestamp_milliseconds, std::shared_ptr<uint8_t const[]> payload_buffer, std::size_t size)
            : subject(std::move(subject_text)),
              source_node_identifier(source_identifier),
              timestamp_milliseconds(timestamp_milliseconds),
              payload(std::move(payload_buffer)),
              payload_size(size)
        {
        }

        /**
         * @brief Access the payload as a string view without copying.
         * @return A string view referencing the payload bytes.
         */
        [[nodiscard]] inline std::string_view text() const noexcept
        {
            if ((this->payload == nullptr) || (this->payload_size == 0))
                return {};
            return {reinterpret_cast<char const *>(this->payload.get()), this->payload_size};
        }

        /**
         * @brief Access the raw binary payload pointer without copying.
         * @return A pointer to the raw payload bytes.
         */
        [[nodiscard]] inline uint8_t const *data() const noexcept
        {
            return this->payload.get();
        }
    };

    class CommunicationManager;

    /**
     * @brief The communication engine for peer-to-peer mesh networking.
     */
    class Communication
    {
    public:
        /**
         * @brief Construct a communication engine instance with a configuration file.
         * @param configuration_file_path The filesystem path to the configuration YAML file.
         */
        explicit Communication(std::filesystem::path const &configuration_file_path);

        /**
         * @brief Destroy the communication engine instance and release resources.
         */
        ~Communication();

        /**
         * @brief Deleted copy constructor.
         */
        Communication(Communication const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        Communication &operator=(Communication const &) = delete;

        /**
         * @brief Deleted move constructor.
         */
        Communication(Communication &&) = delete;

        /**
         * @brief Deleted move assignment operator.
         */
        Communication &operator=(Communication &&) = delete;

        /**
         * @brief Broadcast a payload to all connected mesh peers using a string view.
         * @param subject The topic subject of the broadcast.
         * @param payload The string payload view to transmit.
         * @param reliability_mode The delivery reliability mode.
         * @returns True if the message was accepted for broadcast, false otherwise.
         */
        [[nodiscard]] bool broadcast(std::string_view const subject, std::string_view const payload, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE);

        /**
         * @brief Broadcast a payload to all connected mesh peers using a vector of bytes.
         * @param subject The topic subject of the broadcast.
         * @param payload The binary payload vector to transmit.
         * @param reliability_mode The delivery reliability mode.
         * @returns True if the message was accepted for broadcast, false otherwise.
         */
        [[nodiscard]] bool broadcast(std::string_view const subject, std::vector<uint8_t> const &payload, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE);

        /**
         * @brief Broadcast a raw memory buffer to all connected mesh peers.
         * @param subject The topic subject of the broadcast.
         * @param data Pointer to the memory buffer to transmit.
         * @param size Size in bytes of the memory buffer.
         * @param reliability_mode The delivery reliability mode.
         * @returns True if the message was accepted for broadcast, false otherwise.
         */
        [[nodiscard]] bool broadcast(std::string_view const subject, void const *data, std::size_t const size, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE);

        /**
         * @brief Execute a network reactor and communication processing pass.
         * @param timeout_milliseconds The maximum duration to wait for events in milliseconds.
         * @returns True if a complete message was staged for extraction, false otherwise.
         */
        bool process(uint32_t const timeout_milliseconds = 0);

        /**
         * @brief Execute a network reactor and communication processing pass using a standard chrono duration.
         * @tparam Representation Arithmetic representation type of the duration.
         * @tparam Period Ratio period type of the duration.
         * @param timeout The maximum duration to wait for events. Non-positive values poll without blocking, positive sub-millisecond values round up to 1 millisecond, and large values clamp to the maximum uint32_t millisecond count.
         * @returns True if a complete message was staged for extraction, false otherwise.
         */
        template <typename Representation, typename Period>
        bool process(std::chrono::duration<Representation, Period> const timeout)
        {
            double const milliseconds_value = std::chrono::duration_cast<std::chrono::duration<double, std::milli>>(timeout).count();
            if (!(milliseconds_value > 0.0)) // Also guards against NaN
                return this->process(static_cast<uint32_t>(0U));

            double const maximum_timeout_milliseconds = static_cast<double>(std::numeric_limits<uint32_t>::max());
            if (milliseconds_value >= maximum_timeout_milliseconds)
                return this->process(std::numeric_limits<uint32_t>::max());

            std::chrono::milliseconds const rounded_milliseconds = std::chrono::ceil<std::chrono::milliseconds>(timeout);
            return this->process(static_cast<uint32_t>(rounded_milliseconds.count()));
        }

        /**
         * @brief Extract the currently staged inbound message if available.
         * @returns An optional containing the message if staged, or empty optional.
         */
        [[nodiscard]] std::optional<Message> pop_message();

        /**
         * @brief Get the unique binary node identifier assigned to this communication node.
         * @returns Binary node identifier array.
         */
        [[nodiscard]] NodeIdentifier node_identifier() const noexcept;

        /**
         * @brief Get a thread-safe snapshot of the currently loaded TLS certificate SHA-256 fingerprint and trust mode.
         * @returns Snapshot containing self-signed status and active SHA-256 certificate fingerprint.
         */
        [[nodiscard]] CertificateHashSnapshot certificate_hash() const;

        /**
         * @brief Serialize the currently loaded TLS certificate SHA-256 fingerprint and trust mode as a JSON object string.
         * @returns JSON string formatted as {"self_signed":true|false,"hash":"<base64>"|null}.
         */
        [[nodiscard]] std::string certificate_hash_json() const;

    private:
        /**
         * @brief Pointer to the internal communication manager engine instance.
         */
        std::unique_ptr<CommunicationManager> m_manager;
    };
} // namespace sss::communication
