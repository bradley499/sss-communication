#pragma once

#include "common/peer_endpoint.hpp"
#include "common/peer_limit.hpp"
#include "common/subject_filter.hpp"

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include <yaml-cpp/yaml.h>

namespace sss::communication
{

    /**
     * @brief Configuration container for the communication engine.
     */
    class Configuration
    {
    private:
        /**
         * @brief The network port number for incoming connections.
         */
        uint16_t m_listen_port;

        /**
         * @brief The list of initial peer network endpoints.
         */
        std::vector<PeerEndpoint> m_known_peers;

        /**
         * @brief Whether incoming peers not listed in known_peers are permitted to connect.
         */
        bool m_allow_unknown_peers;

        /**
         * @brief Default directional subject limits applied to accepted unknown peers.
         */
        PeerLimit m_unknown_peer_limit;

        /**
         * @brief The static memory arena capacity in bytes.
         */
        uint64_t m_arena_size_bytes;

        /**
         * @brief The fixed memory buffer block size in bytes.
         */
        uint32_t m_buffer_size_bytes;

        /**
         * @brief The maximum allowable heap fallback memory in bytes.
         */
        uint64_t m_maximum_heap_overflow_bytes;

        /**
         * @brief The maximum allowable logical message payload size in bytes.
         */
        uint64_t m_maximum_message_size_bytes;

        /**
         * @brief The maximum capacity of the outbound ring buffer queue.
         */
        uint32_t m_maximum_outbound_queue_depth;

        /**
         * @brief The maximum allowed orphaned packets per peer.
         */
        uint32_t m_maximum_orphaned_packets_per_peer;

        /**
         * @brief The maximum number of pending outbound packets per peer.
         */
        uint32_t m_maximum_pending_packets_per_peer;

        /**
         * @brief The maximum allowed queue depth for inbound messages under backpressure.
         */
        uint32_t m_maximum_inbound_backpressure_queue_size;

        /**
         * @brief The timeout in milliseconds for unreliable message reassembly.
         */
        uint32_t m_unreliable_reassembly_timeout_milliseconds;

        /**
         * @brief The timeout in milliseconds for reliable message reassembly.
         */
        uint32_t m_reliable_reassembly_timeout_milliseconds;

        /**
         * @brief The timeout in milliseconds before an unreliable message becomes stagnant.
         */
        uint32_t m_unreliable_stagnation_timeout_milliseconds;

        /**
         * @brief The timeout in seconds to wait for a peer handshake before connection termination.
         */
        uint32_t m_handshake_timeout_seconds;

        /**
         * @brief Flag to enable dropping stagnant unreliable messages during backpressure.
         */
        bool m_drop_stagnant_unreliable_on_peer_backpressure;

        /**
         * @brief Flag to enable dropping un-associated packets under high memory load.
         */
        bool m_enable_ingress_saturation_drop;

        /**
         * @brief The memory saturation threshold above which un-associated ingress packets are dropped.
         */
        double m_ingress_saturation_drop_threshold;

        /**
         * @brief The memory saturation threshold below which input flow resumes.
         */
        double m_flow_control_resume_threshold;

        /**
         * @brief The capacity of the cache tracking recently dropped messages.
         */
        uint32_t m_dropped_message_cache_size;

        /**
         * @brief Flag to prefer shared memory IPC for local peers.
         */
        bool m_prefer_shared_memory;

        /**
         * @brief Number of inline frame chunk slots preallocated per reassembly context.
         */
        uint32_t m_reassembly_inline_chunk_capacity;

        /**
         * @brief Preallocated capacity of the reassembly context pool.
         */
        uint32_t m_reassembly_context_pool_capacity;

        /**
         * @brief Preallocated capacity of the message descriptor pool.
         */
        uint32_t m_message_descriptor_pool_capacity;

        /**
         * @brief The timeout in milliseconds before an unacknowledged shared memory lease is considered stale.
         */
        uint32_t m_shared_memory_lease_timeout_milliseconds;

        /**
         * @brief Host network address or interface to bind the listening socket.
         */
        std::string m_listen_address;

        /**
         * @brief Maximum number of message sequence entries tracked in the deduplication cache.
         */
        uint32_t m_deduplication_cache_size;

        /**
         * @brief Number of persistent unidirectional reliable streams maintained per connected peer.
         */
        uint32_t m_reliable_stream_pool_size;

        /**
         * @brief Number of preallocated small chunk slots in the reassembly chunk pool.
         */
        uint32_t m_reassembly_small_chunk_slot_count;

        /**
         * @brief Number of preallocated large chunk slots in the reassembly chunk pool.
         */
        uint32_t m_reassembly_large_chunk_slot_count;

        /**
         * @brief Explicit overflow chunk entry capacity preallocated per pooled reassembly context.
         */
        uint32_t m_reassembly_preallocated_chunk_capacity;

        /**
         * @brief Preallocated capacity for active and recycled stream frame decoder buffers.
         */
        uint32_t m_stream_decoder_buffer_capacity;

        /**
         * @brief Optional filesystem path to PEM-encoded TLS leaf or chain certificate.
         */
        std::string m_tls_certificate_path;

        /**
         * @brief Optional filesystem path to PEM-encoded TLS private key.
         */
        std::string m_tls_private_key_path;

        /**
         * @brief Optional TCP listening port for the plain-HTTP certificate hash endpoint (zero disables).
         */
        uint16_t m_certificate_hash_http_port;

        /**
         * @brief Host IPv4 address for the plain-HTTP certificate hash endpoint.
         */
        std::string m_certificate_hash_http_address;

        /**
         * @brief Allowed CORS origin header value emitted by the certificate hash HTTP endpoint.
         */
        std::string m_certificate_hash_http_cors_origin;

        /**
         * @brief Internal constructor for resolved YAML root node.
         * @param node The resolved YAML node.
         * @param is_resolved Tag indicating node resolution has occurred.
         */
        explicit Configuration(YAML::Node const &node, bool is_resolved);

    public:
        /**
         * @brief Construct configuration from a pre-parsed YAML node.
         * @param node The pre-parsed YAML node.
         * @throws std::invalid_argument If the configuration schema or parameter values are invalid.
         */
        explicit Configuration(YAML::Node const &node);

        /**
         * @brief Construct configuration from a YAML file.
         * @param file_path The path to the YAML configuration file.
         * @throws std::runtime_error If the configuration file cannot be found or read.
         * @throws std::invalid_argument If the configuration schema or parameter values are invalid.
         */
        explicit Configuration(std::filesystem::path const &file_path);

        /**
         * @brief Destroy configuration object.
         */
        ~Configuration();

        /**
         * @brief Deleted copy constructor.
         */
        Configuration(Configuration const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        Configuration &operator=(Configuration const &) = delete;

        /**
         * @brief Default move constructor.
         */
        Configuration(Configuration &&) noexcept = default;

        /**
         * @brief Default move assignment operator.
         */
        Configuration &operator=(Configuration &&) noexcept = default;

        /**
         * @brief Get the listen port number.
         * @returns Listen port number.
         */
        [[nodiscard]] uint16_t listen_port() const noexcept;

        /**
         * @brief Get the list of known peers.
         * @returns Vector of known peer network endpoints.
         */
        [[nodiscard]] std::vector<PeerEndpoint> const &known_peers() const noexcept;

        /**
         * @brief Check whether incoming peers not matching known_peers are permitted to connect.
         * @returns True if unknown peers are permitted, false otherwise.
         */
        [[nodiscard]] bool allow_unknown_peers() const noexcept;

        /**
         * @brief Get the directional subject limits applied to accepted unknown peers.
         * @returns Constant reference to unknown peer directional subject limits.
         */
        [[nodiscard]] PeerLimit const &unknown_peer_limit() const noexcept;

        /**
         * @brief Get the memory arena capacity in bytes.
         * @returns Arena capacity in bytes.
         */
        [[nodiscard]] uint64_t arena_size_bytes() const noexcept;

        /**
         * @brief Get the memory buffer block size in bytes.
         * @returns Buffer size in bytes.
         */
        [[nodiscard]] uint32_t buffer_size_bytes() const noexcept;

        /**
         * @brief Get the maximum heap overflow limit in bytes.
         * @returns Maximum heap overflow in bytes.
         */
        [[nodiscard]] uint64_t maximum_heap_overflow_bytes() const noexcept;

        /**
         * @brief Get the maximum logical message size in bytes.
         * @returns Maximum message size in bytes.
         */
        [[nodiscard]] uint64_t maximum_message_size_bytes() const noexcept;

        /**
         * @brief Get the maximum depth of the outbound queue.
         * @returns Outbound queue capacity.
         */
        [[nodiscard]] uint32_t maximum_outbound_queue_depth() const noexcept;

        /**
         * @brief Get the maximum orphaned packets permitted per peer.
         * @returns Maximum orphaned packets count.
         */
        [[nodiscard]] uint32_t maximum_orphaned_packets_per_peer() const noexcept;

        /**
         * @brief Get the maximum pending outbound packets per peer.
         * @returns Maximum pending packets count.
         */
        [[nodiscard]] uint32_t maximum_pending_packets_per_peer() const noexcept;

        /**
         * @brief Get the maximum allowed queue depth for inbound messages under backpressure.
         * @returns Maximum inbound backpressure queue depth.
         */
        [[nodiscard]] uint32_t maximum_inbound_backpressure_queue_size() const noexcept;

        /**
         * @brief Get the reassembly timeout for unreliable messages in milliseconds.
         * @returns Timeout in milliseconds.
         */
        [[nodiscard]] uint32_t unreliable_reassembly_timeout_milliseconds() const noexcept;

        /**
         * @brief Get the reassembly timeout for reliable messages in milliseconds.
         * @returns Timeout in milliseconds.
         */
        [[nodiscard]] uint32_t reliable_reassembly_timeout_milliseconds() const noexcept;

        /**
         * @brief Get the stagnation timeout for unreliable messages in milliseconds.
         * @returns Timeout in milliseconds.
         */
        [[nodiscard]] uint32_t unreliable_stagnation_timeout_milliseconds() const noexcept;

        /**
         * @brief Get the timeout in seconds to wait for a peer handshake before connection termination.
         * @returns Timeout in seconds.
         */
        [[nodiscard]] uint32_t handshake_timeout_seconds() const noexcept;

        /**
         * @brief Get whether stagnant unreliable messages are dropped on backpressure.
         * @returns True if dropping is enabled, false otherwise.
         */
        [[nodiscard]] bool drop_stagnant_unreliable_on_peer_backpressure() const noexcept;

        /**
         * @brief Get whether ingress saturation drop is enabled.
         * @returns True if saturation drop is enabled, false otherwise.
         */
        [[nodiscard]] bool enable_ingress_saturation_drop() const noexcept;

        /**
         * @brief Get the ingress saturation drop threshold.
         * @returns Saturation ratio threshold for dropping ingress.
         */
        [[nodiscard]] double ingress_saturation_drop_threshold() const noexcept;

        /**
         * @brief Get the flow control resume threshold.
         * @returns Saturation ratio threshold.
         */
        [[nodiscard]] double flow_control_resume_threshold() const noexcept;

        /**
         * @brief Get the dropped message cache size.
         * @returns Dropped message cache capacity.
         */
        [[nodiscard]] uint32_t dropped_message_cache_size() const noexcept;

        /**
         * @brief Get whether shared memory IPC is preferred for local peers.
         * @returns True if shared memory is preferred, false otherwise.
         */
        [[nodiscard]] bool prefer_shared_memory() const noexcept;

        /**
         * @brief Get the configured inline frame chunk capacity for reassembly contexts.
         * @returns Inline chunk count threshold.
         */
        [[nodiscard]] uint32_t reassembly_inline_chunk_capacity() const noexcept;

        /**
         * @brief Get the configured capacity for the reassembly context pool.
         * @returns Context pool capacity.
         */
        [[nodiscard]] uint32_t reassembly_context_pool_capacity() const noexcept;

        /**
         * @brief Get the configured capacity for the message descriptor pool.
         * @returns Descriptor pool capacity.
         */
        [[nodiscard]] uint32_t message_descriptor_pool_capacity() const noexcept;

        /**
         * @brief Get the timeout in milliseconds before an unacknowledged shared memory lease is considered stale.
         * @returns Timeout in milliseconds.
         */
        [[nodiscard]] uint32_t shared_memory_lease_timeout_milliseconds() const noexcept;

        /**
         * @brief Get the host network address configured for listening.
         * @returns Reference to the listen address string.
         */
        [[nodiscard]] std::string const &listen_address() const noexcept;

        /**
         * @brief Get the maximum capacity of the message deduplication cache.
         * @returns Deduplication cache size.
         */
        [[nodiscard]] uint32_t deduplication_cache_size() const noexcept;

        /**
         * @brief Get the number of persistent reliable streams maintained per connected peer.
         * @returns Reliable stream pool size.
         */
        [[nodiscard]] uint32_t reliable_stream_pool_size() const noexcept;

        /**
         * @brief Get the configured count of preallocated small chunk pool slots.
         * @returns Small chunk slot count.
         */
        [[nodiscard]] uint32_t reassembly_small_chunk_slot_count() const noexcept;

        /**
         * @brief Get the configured count of preallocated large chunk pool slots.
         * @returns Large chunk slot count.
         */
        [[nodiscard]] uint32_t reassembly_large_chunk_slot_count() const noexcept;

        /**
         * @brief Get the explicit overflow chunk capacity preallocated per pooled reassembly context.
         * @returns Preallocated overflow chunk capacity (zero derives automatically when overflow is disabled).
         */
        [[nodiscard]] uint32_t reassembly_preallocated_chunk_capacity() const noexcept;

        /**
         * @brief Get the preallocated capacity for active and recycled stream frame decoder buffers.
         * @returns Stream decoder buffer slot capacity.
         */
        [[nodiscard]] uint32_t stream_decoder_buffer_capacity() const noexcept;

        /**
         * @brief Get the configured PEM TLS certificate path, or empty for self-signed fallback.
         * @returns Reference to the TLS certificate path string.
         */
        [[nodiscard]] std::string const &tls_certificate_path() const noexcept;

        /**
         * @brief Get the configured PEM TLS private key path, or empty for self-signed fallback.
         * @returns Reference to the TLS private key path string.
         */
        [[nodiscard]] std::string const &tls_private_key_path() const noexcept;

        /**
         * @brief Get the TCP port for the plain-HTTP certificate hash endpoint (zero if disabled).
         * @returns Certificate hash HTTP endpoint TCP port.
         */
        [[nodiscard]] uint16_t certificate_hash_http_port() const noexcept;

        /**
         * @brief Get the IPv4 bind address for the plain-HTTP certificate hash endpoint.
         * @returns Reference to the HTTP endpoint bind address string.
         */
        [[nodiscard]] std::string const &certificate_hash_http_address() const noexcept;

        /**
         * @brief Get the configured CORS origin header value for the plain-HTTP certificate hash endpoint.
         * @returns Reference to the CORS origin string (empty disables CORS headers).
         */
        [[nodiscard]] std::string const &certificate_hash_http_cors_origin() const noexcept;
    };
} // namespace sss::communication
