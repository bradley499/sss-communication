#include "network/network_reactor.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <vector>

#include <libwebsockets.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

namespace
{
    /**
     * @brief Receive buffer size for the libwebsockets WebTransport protocol (256 KB).
     */
    constexpr std::size_t LWS_PROTOCOL_RECEIVE_BUFFER_SIZE = 262144;

    /**
     * @brief Target QUIC transmission window and initial congestion window size (64 MB).
     */
    constexpr uint64_t QUIC_TRANSMISSION_WINDOW_SIZE = (64ULL * 1024 * 1024);

    /**
     * @brief Maximum transmission unit for QUIC frames (65535 bytes).
     */
    constexpr uint32_t QUIC_MAXIMUM_TRANSMISSION_UNIT = 65535;

    /**
     * @brief Maximum post-service writable re-arm passes retained per transport handle to drain queued QUIC frames.
     */
    constexpr std::size_t MAXIMUM_PENDING_FLUSH_PASSES = 4096U;

    /**
     * @brief Estimated QUIC packet payload size in bytes used to bound post-write writable re-arm passes.
     */
    constexpr std::size_t ESTIMATED_QUIC_PACKET_PAYLOAD_BYTES = 1024U;

    /**
     * @brief Congestion control callback executed when a packet is transmitted on a connection.
     * @param network_websocket_instance Connection instance pointer.
     * @param bytes Number of bytes sent over the wire.
     */
    void loopback_on_sent(struct lws *network_websocket_instance, std::size_t const bytes)
    {
        if (lws_cc_ops_newreno.on_sent)
            lws_cc_ops_newreno.on_sent(network_websocket_instance, bytes);
    }

    /**
     * @brief Congestion control callback executed when an acknowledgment is received.
     * @param network_websocket_instance Connection instance pointer.
     * @param bytes_acknowledged Number of acknowledged bytes.
     * @param round_trip_time Measured round-trip time in microseconds.
     */
    void loopback_on_ack(struct lws *network_websocket_instance, std::size_t const bytes_acknowledged, lws_usec_t const round_trip_time)
    {
        if (lws_cc_ops_newreno.on_ack)
            lws_cc_ops_newreno.on_ack(network_websocket_instance, bytes_acknowledged, round_trip_time);
    }

    /**
     * @brief Pacing delay calculation for loopback/mesh transport (returns 0 to eliminate latency bottlenecks).
     * @param network_websocket_instance Connection instance pointer.
     * @param bytes_to_send Number of bytes pending transmission.
     * @returns Pacing delay in microseconds (always 0).
     */
    lws_usec_t loopback_get_pacing_delay(struct lws * /* network_websocket_instance */, std::size_t const /* bytes_to_send */)
    {
        return 0;
    }

    /**
     * @brief QUIC transmit credit calculation callback maintaining minimum window size.
     * @param websocket_instance Connection instance pointer.
     * @param current_window Current transmission credit window.
     * @param consumed_bytes Number of bytes consumed from window.
     * @param time_since_last_update_microseconds Microseconds elapsed since last update.
     * @returns Effective transmit window.
     */
    uint64_t loopback_quic_transmit_credit_callback(struct lws * /* websocket_instance */, uint64_t const current_window, uint64_t const /* consumed_bytes */, uint64_t const /* time_since_last_update_microseconds */)
    {
        return ((current_window < QUIC_TRANSMISSION_WINDOW_SIZE) ? QUIC_TRANSMISSION_WINDOW_SIZE : current_window);
    }

    /**
     * @brief Maximum byte capacity for HTTP response headers and JSON payload serialization.
     */
    constexpr std::size_t HTTP_RESPONSE_BUFFER_CAPACITY = 512U;

    /**
     * @brief Per-connection request/write timeout in seconds for the certificate hash HTTP endpoint.
     */
    constexpr unsigned int CERTIFICATE_HTTP_TIMEOUT_SECONDS = 5U;

    /**
     * @brief Idle header-parsing timeout in seconds for the certificate hash HTTP endpoint.
     */
    constexpr unsigned int CERTIFICATE_HTTP_HEADER_IDLE_TIMEOUT_SECONDS = 3U;

    /**
     * @brief Idle keepalive hangup timeout in seconds for the certificate hash HTTP endpoint.
     */
    constexpr uint16_t CERTIFICATE_HTTP_IDLE_HANGUP_SECONDS = 5U;

    /**
     * @brief Maximum concurrent TCP client connections permitted on the certificate hash HTTP endpoint.
     */
    constexpr std::size_t MAXIMUM_CONCURRENT_CERTIFICATE_HTTP_CONNECTIONS = 16U;

    /**
     * @brief Per-connection session state for the plain-HTTP certificate hash endpoint.
     */
    struct CertificateHttpSession
    {
        /**
         * @brief Pre-formatted JSON response payload bytes.
         */
        char response_body[HTTP_RESPONSE_BUFFER_CAPACITY];

        /**
         * @brief Total length of response_body in bytes.
         */
        std::size_t body_length;

        /**
         * @brief Number of response_body bytes already transmitted.
         */
        std::size_t bytes_written;
    };

    /**
     * @brief Encode binary bytes into standard RFC 4648 Base64 text.
     * @param input_bytes Pointer to raw binary input bytes.
     * @param input_length Number of bytes to encode.
     * @returns Base64-encoded ASCII string.
     */
    [[nodiscard]] std::string encode_base64(uint8_t const *const input_bytes, std::size_t const input_length)
    {
        static char const *const base64_alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        std::string encoded;
        if ((input_bytes == nullptr) || (input_length == 0U))
            return encoded;

        encoded.reserve((((input_length + 2U) / 3U) * 4U));
        for (std::size_t byte_index = 0U; byte_index < input_length; byte_index += 3U)
        {
            uint32_t const octet_zero = static_cast<uint32_t>(input_bytes[byte_index]);
            uint32_t const octet_one = (((byte_index + 1U) < input_length) ? static_cast<uint32_t>(input_bytes[(byte_index + 1U)]) : 0U);
            uint32_t const octet_two = (((byte_index + 2U) < input_length) ? static_cast<uint32_t>(input_bytes[(byte_index + 2U)]) : 0U);
            uint32_t const packed_triple = ((octet_zero << 16U) | (octet_one << 8U) | octet_two);

            encoded.push_back(base64_alphabet[((packed_triple >> 18U) & 0x3FU)]);
            encoded.push_back(base64_alphabet[((packed_triple >> 12U) & 0x3FU)]);
            encoded.push_back((((byte_index + 1U) < input_length) ? base64_alphabet[((packed_triple >> 6U) & 0x3FU)] : '='));
            encoded.push_back((((byte_index + 2U) < input_length) ? base64_alphabet[(packed_triple & 0x3FU)] : '='));
        }
        return encoded;
    }

    /**
     * @brief Add a named HTTP response header using literal header name and string view value.
     * @param websocket_instance Target libwebsockets connection instance.
     * @param header_name Null-terminated HTTP header name ending with ':'.
     * @param header_value Header value text.
     * @param header_cursor Current write cursor pointer updated on success.
     * @param header_end End sentinel pointer of header buffer.
     * @returns True if header was appended successfully.
     */
    [[nodiscard]] bool append_http_header(struct lws *const websocket_instance, char const *const header_name, std::string_view const header_value, unsigned char *&header_cursor, unsigned char *const header_end) noexcept
    {
        int const append_status = lws_add_http_header_by_name(websocket_instance, reinterpret_cast<unsigned char const *>(header_name), reinterpret_cast<unsigned char const *>(header_value.data()), static_cast<int>(header_value.size()), &header_cursor, header_end);
        return (append_status == 0);
    }

    /**
     * @brief Emit a zero-body HTTP status response with optional CORS headers and complete the HTTP transaction.
     * @param websocket_instance Target libwebsockets connection instance.
     * @param status_code HTTP response status code to emit.
     * @param allowed_origin CORS Access-Control-Allow-Origin header value (empty omits CORS headers).
     * @param include_cors_methods True to include Access-Control-Allow-Methods header when CORS is enabled.
     * @returns 0 on success, or -1 if header serialization fails or transaction closes.
     */
    [[nodiscard]] int write_empty_http_status(struct lws *const websocket_instance, unsigned int const status_code, std::string_view const allowed_origin, bool const include_cors_methods) noexcept
    {
        uint8_t header_buffer[(LWS_PRE + HTTP_RESPONSE_BUFFER_CAPACITY)]{};
        unsigned char *header_start = (header_buffer + LWS_PRE);
        unsigned char *header_cursor = header_start;
        unsigned char *const header_end = (header_buffer + sizeof(header_buffer));

        bool headers_ok = (lws_add_http_common_headers(websocket_instance, status_code, nullptr, 0, &header_cursor, header_end) == 0);
        if (!allowed_origin.empty())
        {
            headers_ok = (headers_ok && append_http_header(websocket_instance, "Access-Control-Allow-Origin:", allowed_origin, header_cursor, header_end));
            if (include_cors_methods)
                headers_ok = (headers_ok && append_http_header(websocket_instance, "Access-Control-Allow-Methods:", "GET, OPTIONS", header_cursor, header_end));
            headers_ok = (headers_ok && append_http_header(websocket_instance, "Access-Control-Allow-Private-Network:", "true", header_cursor, header_end));
        }
        headers_ok = (headers_ok && (lws_finalize_write_http_header(websocket_instance, header_start, &header_cursor, header_end) == 0));
        if (!headers_ok)
            return -1;

        return ((lws_http_transaction_completed(websocket_instance) != 0) ? -1 : 0);
    }

    /**
     * @brief Supported libwebsockets sub-protocol list for WebTransport mesh framing and raw local signaling.
     */
    struct lws_protocols const s_network_protocols[] = {{"webtransport", sss::communication::NetworkReactor::lws_callback, 0, LWS_PROTOCOL_RECEIVE_BUFFER_SIZE, 0, nullptr, LWS_PROTOCOL_RECEIVE_BUFFER_SIZE}, {"raw-shm-signal", sss::communication::NetworkReactor::raw_signal_lws_callback, 0, 0, 0, nullptr, 0}, {nullptr, nullptr, 0, 0, 0, nullptr, 0}};

    /**
     * @brief Dedicated libwebsockets HTTP protocol descriptor for the optional certificate hash vhost.
     */
    struct lws_protocols const s_certificate_http_protocols[] = {{"http", sss::communication::NetworkReactor::certificate_http_lws_callback, sizeof(CertificateHttpSession), 0, 0, nullptr, 0}, {nullptr, nullptr, 0, 0, 0, nullptr, 0}};

    /**
     * @brief Backoff delay table in milliseconds for peer keepalive retry.
     */
    static uint32_t const s_retry_backoff_table[] = {1000, 2000, 5000};

    /**
     * @brief Native libwebsockets retry and idle keepalive policy for ping/pong heartbeats.
     */
    static lws_retry_bo_t const s_idle_ping_policy = {s_retry_backoff_table, 3, 3, 5, 15, 20};

    /**
     * @brief Idle hangup policy isolating slow or inactive clients on the certificate hash HTTP vhost.
     */
    static lws_retry_bo_t const s_certificate_http_idle_policy = {nullptr, 0, 0, CERTIFICATE_HTTP_IDLE_HANGUP_SECONDS, CERTIFICATE_HTTP_IDLE_HANGUP_SECONDS, 0};

    /**
     * @brief No-op timer callback used to bound kernel polling wait time in libwebsockets.
     * @param timer_list Pointer to the expired sorted microsecond list timer.
     */
    static void service_timeout_timer_callback(struct lws_sorted_usec_list * /* timer_list */) noexcept
    {
    }
} // namespace

namespace sss::communication
{
    NetworkReactor::NetworkReactor()
        : m_websocket_context(nullptr),
          m_mesh_vhost(nullptr),
          m_certificate_http_vhost(nullptr),
          m_server_ssl_context(nullptr),
          m_tls_credentials(),
          m_event_listener(nullptr),
          m_next_transport_handle(1ULL),
          m_handle_to_lws(),
          m_lws_to_handle(),
          m_flow_control_paused_streams(),
          m_service_timeout_timer{},
          m_raw_descriptor_callbacks(),
          m_certificate_hash_http_cors_origin("*"),
          m_active_certificate_http_connections(),
          m_pending_flush_passes(),
          m_disconnecting_instances()
    {
        lws_set_log_level(0, nullptr);
    }

    NetworkReactor::NetworkReactor(std::filesystem::path const &certificate_path, std::filesystem::path const &private_key_path)
        : m_websocket_context(nullptr),
          m_mesh_vhost(nullptr),
          m_certificate_http_vhost(nullptr),
          m_server_ssl_context(nullptr),
          m_tls_credentials(((!certificate_path.empty() && !private_key_path.empty()) ? TransportLayerSecurityCertificate(certificate_path, private_key_path) : TransportLayerSecurityCertificate())),
          m_event_listener(nullptr),
          m_next_transport_handle(1ULL),
          m_handle_to_lws(),
          m_lws_to_handle(),
          m_flow_control_paused_streams(),
          m_service_timeout_timer{},
          m_raw_descriptor_callbacks(),
          m_certificate_hash_http_cors_origin("*"),
          m_active_certificate_http_connections(),
          m_pending_flush_passes(),
          m_disconnecting_instances()
    {
        lws_set_log_level(0, nullptr);
    }

    NetworkReactor::~NetworkReactor()
    {
        this->destroy();
    }

    void NetworkReactor::set_event_listener(NetworkEventListener *listener) noexcept
    {
        this->m_event_listener = listener;
    }

    core::TransportHandle NetworkReactor::ensure_transport_handle(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return core::TransportHandle::INVALID;

        auto const existing_iterator = this->m_lws_to_handle.find(websocket_instance);
        if (existing_iterator != this->m_lws_to_handle.end())
            return existing_iterator->second;

        core::TransportHandle const allocated_handle = static_cast<core::TransportHandle>(this->m_next_transport_handle++);
        this->m_lws_to_handle.insert_or_assign(websocket_instance, allocated_handle);
        this->m_handle_to_lws.insert_or_assign(allocated_handle, websocket_instance);
        return allocated_handle;
    }

    core::TransportHandle NetworkReactor::lookup_handle(struct lws *websocket_instance) const noexcept
    {
        if (websocket_instance == nullptr)
            return core::TransportHandle::INVALID;

        auto const iterator = this->m_lws_to_handle.find(websocket_instance);
        return ((iterator != this->m_lws_to_handle.end()) ? iterator->second : core::TransportHandle::INVALID);
    }

    struct lws *NetworkReactor::lookup_lws(core::TransportHandle const transport_handle) const noexcept
    {
        if (transport_handle == core::TransportHandle::INVALID)
            return nullptr;

        auto const iterator = this->m_handle_to_lws.find(transport_handle);
        return ((iterator != this->m_handle_to_lws.end()) ? iterator->second : nullptr);
    }

    core::TransportHandle NetworkReactor::release_transport_handle(struct lws *websocket_instance) noexcept
    {
        if (websocket_instance == nullptr)
            return core::TransportHandle::INVALID;

        auto const iterator = this->m_lws_to_handle.find(websocket_instance);
        if (iterator == this->m_lws_to_handle.end())
            return core::TransportHandle::INVALID;

        core::TransportHandle const released_handle = iterator->second;
        this->m_lws_to_handle.erase(iterator);
        this->m_handle_to_lws.erase(released_handle);
        this->m_pending_flush_passes.erase(released_handle);
        this->m_disconnecting_instances.erase(websocket_instance);

        auto paused_iterator = std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), released_handle);
        if (paused_iterator != this->m_flow_control_paused_streams.end())
            this->m_flow_control_paused_streams.erase(paused_iterator);

        return released_handle;
    }

    bool NetworkReactor::is_active_handle(core::TransportHandle const transport_handle) const noexcept
    {
        return (this->lookup_lws(transport_handle) != nullptr);
    }

    void NetworkReactor::initialize(uint16_t const listen_port, std::size_t const buffer_size_bytes, std::string const &listen_address, uint16_t const certificate_hash_http_port, std::string const &certificate_hash_http_address, std::string const &certificate_hash_http_cors_origin)
    {
        if ((certificate_hash_http_cors_origin.find('\r') != std::string::npos) || (certificate_hash_http_cors_origin.find('\n') != std::string::npos))
            throw std::invalid_argument("certificate_hash_http_cors_origin must not contain CR or LF characters");
        this->m_certificate_hash_http_cors_origin = certificate_hash_http_cors_origin;

        struct lws_context_creation_info creation_info;
        std::memset(&creation_info, 0, sizeof(creation_info));

        creation_info.port = CONTEXT_PORT_NO_LISTEN;
        creation_info.protocols = s_network_protocols;
        creation_info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT | LWS_SERVER_OPTION_EXPLICIT_VHOSTS | LWS_SERVER_OPTION_ALLOW_NON_SSL_ON_SSL_PORT | LWS_SERVER_OPTION_ALLOW_LISTEN_SHARE | LWS_SERVER_OPTION_CMDLINE_FORCE_H3 | LWS_SERVER_OPTION_DISABLE_IPV6;
        creation_info.retry_and_idle_policy = &s_idle_ping_policy;
        creation_info.user = this;
        creation_info.quic_initial_cwnd = static_cast<unsigned int>(QUIC_TRANSMISSION_WINDOW_SIZE);
        creation_info.quic_mtu = QUIC_MAXIMUM_TRANSMISSION_UNIT;

        static struct lws_cc_ops const s_loopback_congestion_ops = {lws_cc_ops_newreno.init, loopback_on_sent, loopback_on_ack, lws_cc_ops_newreno.on_loss, lws_cc_ops_newreno.on_discard, lws_cc_ops_newreno.on_persistent_congestion, lws_cc_ops_newreno.can_send, loopback_get_pacing_delay};
        creation_info.quic_cc_ops = &s_loopback_congestion_ops;
        creation_info.quic_tx_credit_cb = loopback_quic_transmit_credit_callback;
        std::size_t const clamped_buffer_size = std::clamp<std::size_t>(buffer_size_bytes, 4096U, static_cast<std::size_t>(std::numeric_limits<unsigned int>::max()));
        creation_info.pt_serv_buf_size = static_cast<unsigned int>(clamped_buffer_size);

        this->m_websocket_context = lws_create_context(&creation_info);
        if (this->m_websocket_context == nullptr)
            throw std::runtime_error("Failed to initialize communication context");

        struct lws_context_creation_info vhost_creation_info;
        std::memset(&vhost_creation_info, 0, sizeof(vhost_creation_info));

        vhost_creation_info.port = CONTEXT_PORT_NO_LISTEN_SERVER;
        vhost_creation_info.vhost_name = "quic-mesh";
        vhost_creation_info.listen_accept_role = "quic";
        vhost_creation_info.listen_accept_protocol = "webtransport";
        vhost_creation_info.protocols = s_network_protocols;
        vhost_creation_info.alpn = "h3,lws-quic";
        vhost_creation_info.user = this;
        vhost_creation_info.retry_and_idle_policy = &s_idle_ping_policy;

        std::string certificate_path_storage;
        std::string private_key_path_storage;
        std::string certificate_pem_storage;
        std::string private_key_pem_storage;
        if (!this->m_tls_credentials.is_self_signed())
        {
            certificate_path_storage = this->m_tls_credentials.certificate_path().string();
            private_key_path_storage = this->m_tls_credentials.private_key_path().string();
            vhost_creation_info.ssl_cert_filepath = certificate_path_storage.c_str();
            vhost_creation_info.ssl_private_key_filepath = private_key_path_storage.c_str();
        }
        else
        {
            certificate_pem_storage = this->m_tls_credentials.certificate_pem();
            private_key_pem_storage = this->m_tls_credentials.private_key_pem();
            if ((certificate_pem_storage.size() > static_cast<std::size_t>(std::numeric_limits<unsigned int>::max())) || (private_key_pem_storage.size() > static_cast<std::size_t>(std::numeric_limits<unsigned int>::max())))
            {
                this->destroy();
                throw std::runtime_error("TLS credentials exceed maximum supported buffer length");
            }

            vhost_creation_info.server_ssl_cert_mem = certificate_pem_storage.data();
            vhost_creation_info.server_ssl_cert_mem_len = static_cast<unsigned int>(certificate_pem_storage.size());
            vhost_creation_info.server_ssl_private_key_mem = private_key_pem_storage.data();
            vhost_creation_info.server_ssl_private_key_mem_len = static_cast<unsigned int>(private_key_pem_storage.size());
        }
        vhost_creation_info.options = creation_info.options;

        struct lws_vhost *mesh_vhost = lws_create_vhost(this->m_websocket_context, &vhost_creation_info);
        if (mesh_vhost == nullptr)
        {
            this->destroy();
            throw std::runtime_error("Failed to create QUIC vhost on port " + std::to_string(listen_port));
        }
        this->m_mesh_vhost = mesh_vhost;

        char const *bind_address = (((listen_address == "0.0.0.0") || listen_address.empty()) ? nullptr : listen_address.c_str());

        struct lws *quic_listener = lws_create_adopt_udp(mesh_vhost, bind_address, static_cast<int>(listen_port), LWS_CAUDP_BIND, "webtransport", nullptr, nullptr, nullptr, nullptr, "quic_listen");
        if (quic_listener != nullptr)
        {
            (void)this->ensure_transport_handle(quic_listener);
        }
        else
        {
            this->destroy();
            throw std::runtime_error("Failed to initialize communication on address " + listen_address + " port " + std::to_string(listen_port));
        }

        if (certificate_hash_http_port != 0U)
        {
            struct lws_context_creation_info http_vhost_info;
            std::memset(&http_vhost_info, 0, sizeof(http_vhost_info));

            http_vhost_info.port = static_cast<int>(certificate_hash_http_port);
            http_vhost_info.iface = (((certificate_hash_http_address == "0.0.0.0") || certificate_hash_http_address.empty()) ? nullptr : certificate_hash_http_address.c_str());
            http_vhost_info.vhost_name = "cert-hash-http";
            http_vhost_info.protocols = s_certificate_http_protocols;
            http_vhost_info.user = this;
            http_vhost_info.timeout_secs = CERTIFICATE_HTTP_TIMEOUT_SECONDS;
            http_vhost_info.timeout_secs_ah_idle = CERTIFICATE_HTTP_HEADER_IDLE_TIMEOUT_SECONDS;
            http_vhost_info.retry_and_idle_policy = &s_certificate_http_idle_policy;
            http_vhost_info.options = (LWS_SERVER_OPTION_ALLOW_LISTEN_SHARE | LWS_SERVER_OPTION_DISABLE_IPV6);

            struct lws_vhost *const certificate_http_vhost = lws_create_vhost(this->m_websocket_context, &http_vhost_info);
            if (certificate_http_vhost == nullptr)
            {
                this->destroy();
                throw std::runtime_error("Failed to initialize certificate hash HTTP endpoint on address " + certificate_hash_http_address + " port " + std::to_string(certificate_hash_http_port));
            }
            this->m_certificate_http_vhost = certificate_http_vhost;
        }
    }

    void NetworkReactor::destroy() noexcept
    {
        if (this->m_websocket_context != nullptr)
        {
            lws_sul_cancel(&this->m_service_timeout_timer);
            struct lws_context *context_to_destroy = this->m_websocket_context;
            this->m_websocket_context = nullptr;
            this->m_mesh_vhost = nullptr;
            this->m_certificate_http_vhost = nullptr;
            lws_context_destroy(context_to_destroy);
        }
        this->m_raw_descriptor_callbacks.clear();
        this->m_active_certificate_http_connections.clear();
        this->m_pending_flush_passes.clear();
        this->m_disconnecting_instances.clear();
        this->m_server_ssl_context = nullptr;
        this->m_flow_control_paused_streams.clear();
        this->m_handle_to_lws.clear();
        this->m_lws_to_handle.clear();
    }

    int NetworkReactor::service(int const timeout_milliseconds)
    {
        if (this->m_websocket_context == nullptr)
            return 0;

        int service_result = 0;
        if (timeout_milliseconds <= 0)
        {
            service_result = lws_service(this->m_websocket_context, -1);
        }
        else
        {
            lws_sul_schedule(this->m_websocket_context, 0, &this->m_service_timeout_timer, service_timeout_timer_callback, (static_cast<lws_usec_t>(timeout_milliseconds) * LWS_US_PER_MS));

            service_result = lws_service(this->m_websocket_context, 0);
            lws_sul_cancel(&this->m_service_timeout_timer);
        }

        // Re-arm writable notifications after lws_service because sibling QUIC child connections can clear shared listener POLLOUT.
        for (auto flush_iterator = this->m_pending_flush_passes.begin(); flush_iterator != this->m_pending_flush_passes.end();)
        {
            struct lws *const websocket_instance = this->lookup_lws(flush_iterator->first);
            if ((websocket_instance == nullptr) || (flush_iterator->second == 0U))
            {
                flush_iterator = this->m_pending_flush_passes.erase(flush_iterator);
                continue;
            }

            lws_callback_on_writable(websocket_instance);
            --flush_iterator->second;
            if (flush_iterator->second == 0U)
                flush_iterator = this->m_pending_flush_passes.erase(flush_iterator);
            else
                ++flush_iterator;
        }

        return service_result;
    }

    core::TransportHandle NetworkReactor::connect(std::string const &host_address, uint16_t const port_number)
    {
        if (this->m_websocket_context == nullptr)
            return core::TransportHandle::INVALID;

        struct lws_client_connect_info connection_info;
        std::memset(&connection_info, 0, sizeof(connection_info));

        connection_info.context = this->m_websocket_context;
        connection_info.port = static_cast<int>(port_number);
        connection_info.address = host_address.c_str();
        connection_info.path = "/";
        connection_info.host = host_address.c_str();
        connection_info.origin = host_address.c_str();
        connection_info.retry_and_idle_policy = &s_idle_ping_policy;
        connection_info.ssl_connection = (LCCSCF_USE_SSL | LCCSCF_ALLOW_SELFSIGNED | LCCSCF_ALLOW_INSECURE | LCCSCF_SKIP_SERVER_CERT_HOSTNAME_CHECK | LCCSCF_ALLOW_REUSE_ADDR);
        connection_info.method = "RAW";
        connection_info.protocol = "webtransport";
        // Use a multi-protocol list so initial role binding does not bind QUIC twice alongside LWS_SERVER_OPTION_CMDLINE_FORCE_H3.
        connection_info.alpn = "h3,lws-quic";
        connection_info.disable_h3_fallback = 1;

        struct lws *websocket_instance = lws_client_connect_via_info(&connection_info);
        return this->ensure_transport_handle(websocket_instance);
    }

    void NetworkReactor::disconnect(core::TransportHandle const transport_handle)
    {
        if ((transport_handle == core::TransportHandle::INVALID) || (this->m_websocket_context == nullptr))
            return;

        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance != nullptr)
        {
            this->m_disconnecting_instances.insert(websocket_instance);
            this->m_pending_flush_passes.erase(transport_handle);
            lws_set_timeout(websocket_instance, PENDING_TIMEOUT_CLOSE_ACK, LWS_TO_KILL_ASYNC);
        }
    }

    void NetworkReactor::request_write(core::TransportHandle const transport_handle) noexcept
    {
        if ((transport_handle == core::TransportHandle::INVALID) || (this->m_websocket_context == nullptr))
            return;

        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance != nullptr)
            lws_callback_on_writable(websocket_instance);
    }

    int NetworkReactor::write_wire_data(core::TransportHandle const transport_handle, uint8_t const *data_buffer, std::size_t const length, bool const is_terminal)
    {
        if ((transport_handle == core::TransportHandle::INVALID) || (data_buffer == nullptr) || (length == 0))
            return -1;

        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance == nullptr)
            return -1;

        int const write_flags = (is_terminal ? LWS_WRITE_HTTP_FINAL : LWS_WRITE_HTTP);
        int const written_bytes = lws_write(websocket_instance, const_cast<unsigned char *>(data_buffer), length, static_cast<enum lws_write_protocol>(write_flags));
        if (written_bytes > 0)
        {
            std::size_t const additional_passes = (((static_cast<std::size_t>(written_bytes) + (ESTIMATED_QUIC_PACKET_PAYLOAD_BYTES - 1U)) / ESTIMATED_QUIC_PACKET_PAYLOAD_BYTES) + 1U);
            auto const existing_iterator = this->m_pending_flush_passes.find(transport_handle);
            std::size_t const current_passes = ((existing_iterator != this->m_pending_flush_passes.end()) ? existing_iterator->second : 0U);
            std::size_t const updated_passes = std::min(MAXIMUM_PENDING_FLUSH_PASSES, (current_passes + additional_passes));
            this->m_pending_flush_passes.insert_or_assign(transport_handle, updated_passes);
        }

        return written_bytes;
    }

    core::TransportHandle NetworkReactor::create_unidirectional_stream(core::TransportHandle const session_handle)
    {
        struct lws *const session_instance = this->lookup_lws(session_handle);
        if (session_instance == nullptr)
            return core::TransportHandle::INVALID;

        struct lws *const stream_instance = lws_wt_create_stream(session_instance, 1);
        return this->ensure_transport_handle(stream_instance);
    }

    core::TransportHandle NetworkReactor::parent_session_handle(core::TransportHandle const stream_handle) const noexcept
    {
        struct lws *const stream_instance = this->lookup_lws(stream_handle);
        if (stream_instance == nullptr)
            return core::TransportHandle::INVALID;

        struct lws *const parent_instance = lws_wt_get_session_wsi(stream_instance);
        return this->lookup_handle(parent_instance);
    }

    int NetworkReactor::stream_tx_credit(core::TransportHandle const transport_handle) const noexcept
    {
        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance == nullptr)
            return -1;

        return lws_wsi_tx_credit(websocket_instance, LWSTXCR_US_TO_PEER, 0);
    }

    std::string NetworkReactor::peer_address_string(core::TransportHandle const transport_handle) const
    {
        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance == nullptr)
            return {};

        char peer_address_buffer[128] = {0};
        lws_get_peer_simple(websocket_instance, peer_address_buffer, sizeof(peer_address_buffer));
        return std::string(peer_address_buffer);
    }

    void NetworkReactor::set_handshake_timeout(core::TransportHandle const transport_handle, int const timeout_seconds) noexcept
    {
        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance != nullptr)
            lws_set_timeout(websocket_instance, PENDING_TIMEOUT_USER_OK, timeout_seconds);
    }

    void NetworkReactor::clear_timeout(core::TransportHandle const transport_handle) noexcept
    {
        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance != nullptr)
            lws_set_timeout(websocket_instance, NO_PENDING_TIMEOUT, 0);
    }

    void NetworkReactor::pause_stream(core::TransportHandle const stream_handle) noexcept
    {
        if (stream_handle == core::TransportHandle::INVALID)
            return;

        struct lws *const stream_instance = this->lookup_lws(stream_handle);
        if ((this->m_websocket_context != nullptr) && (stream_instance != nullptr))
            lws_rx_flow_control(stream_instance, 0);

        if (std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), stream_handle) == this->m_flow_control_paused_streams.end())
            this->m_flow_control_paused_streams.push_back(stream_handle);
    }

    void NetworkReactor::resume_stream(core::TransportHandle const stream_handle) noexcept
    {
        if (stream_handle == core::TransportHandle::INVALID)
            return;

        struct lws *const stream_instance = this->lookup_lws(stream_handle);
        if ((this->m_websocket_context != nullptr) && (stream_instance != nullptr))
            lws_rx_flow_control(stream_instance, 1);

        auto iterator = std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), stream_handle);
        if (iterator != this->m_flow_control_paused_streams.end())
            this->m_flow_control_paused_streams.erase(iterator);
    }

    bool NetworkReactor::is_stream_paused(core::TransportHandle const stream_handle) const noexcept
    {
        return (std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), stream_handle) != this->m_flow_control_paused_streams.end());
    }

    std::vector<core::TransportHandle> NetworkReactor::paused_streams() const noexcept
    {
        return this->m_flow_control_paused_streams;
    }

    bool NetworkReactor::rotate_tls_certificate_if_needed(std::chrono::steady_clock::time_point const current_time)
    {
        if (this->m_tls_credentials.needs_rotation(current_time))
            this->rotate_tls_certificate(current_time);

        if (!this->m_tls_credentials.is_self_signed() && this->m_tls_credentials.is_expired())
        {
            // Attempt one opportunistic disk reload before failing closed on CA certificate expiration.
            this->rotate_tls_certificate(current_time);
            if (this->m_tls_credentials.is_expired())
            {
                this->destroy();
                return false;
            }
        }
        return true;
    }

    void NetworkReactor::rotate_tls_certificate(std::chrono::steady_clock::time_point const current_time)
    {
        if (!this->m_tls_credentials.rotate(current_time))
            return;

        if (this->m_server_ssl_context == nullptr)
            return;

        auto const credentials = this->m_tls_credentials.active_credentials();
        if ((credentials == nullptr) || credentials->certificate_pem.empty() || credentials->private_key_pem.empty())
            return;

        std::string const &certificate_pem = credentials->certificate_pem;
        std::string const &private_key_pem = credentials->private_key_pem;
        if ((certificate_pem.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) || (private_key_pem.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())))
            return;

        std::unique_ptr<X509, decltype(&X509_free)> certificate(nullptr, &X509_free);
        std::vector<std::unique_ptr<X509, decltype(&X509_free)>> intermediate_certificates;
        std::unique_ptr<BIO, decltype(&BIO_free)> bio_certificate(BIO_new_mem_buf(certificate_pem.data(), static_cast<int>(certificate_pem.size())), &BIO_free);
        if (bio_certificate != nullptr)
        {
            ERR_clear_error();
            certificate.reset(PEM_read_bio_X509(bio_certificate.get(), nullptr, nullptr, nullptr));
            if (certificate != nullptr)
            {
                do
                {
                    std::unique_ptr<X509, decltype(&X509_free)> chain_certificate(PEM_read_bio_X509(bio_certificate.get(), nullptr, nullptr, nullptr), &X509_free);
                    if (chain_certificate == nullptr)
                        break;
                    intermediate_certificates.push_back(std::move(chain_certificate));
                } while (true);
                ERR_clear_error();
            }
        }

        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> private_key(nullptr, &EVP_PKEY_free);
        std::unique_ptr<BIO, decltype(&BIO_free)> bio_private_key(BIO_new_mem_buf(private_key_pem.data(), static_cast<int>(private_key_pem.size())), &BIO_free);
        if (bio_private_key != nullptr)
            private_key.reset(PEM_read_bio_PrivateKey(bio_private_key.get(), nullptr, nullptr, nullptr));

        if ((certificate != nullptr) && (private_key != nullptr) && (X509_check_private_key(certificate.get(), private_key.get()) == 1))
        {
            std::unique_ptr<X509, decltype(&X509_free)> previous_certificate(nullptr, &X509_free);
            X509 *const raw_previous_certificate = SSL_CTX_get0_certificate(this->m_server_ssl_context);
            if ((raw_previous_certificate != nullptr) && (X509_up_ref(raw_previous_certificate) == 1))
                previous_certificate.reset(raw_previous_certificate);

            if (SSL_CTX_use_certificate(this->m_server_ssl_context, certificate.get()) == 1)
            {
                if (SSL_CTX_use_PrivateKey(this->m_server_ssl_context, private_key.get()) == 1)
                {
                    SSL_CTX_clear_extra_chain_certs(this->m_server_ssl_context);
                    for (std::unique_ptr<X509, decltype(&X509_free)> &intermediate_certificate : intermediate_certificates)
                        if (SSL_CTX_add_extra_chain_cert(this->m_server_ssl_context, intermediate_certificate.get()) == 1)
                            (void)intermediate_certificate.release();
                }
                else if (previous_certificate != nullptr)
                {
                    SSL_CTX_use_certificate(this->m_server_ssl_context, previous_certificate.get());
                }
            }
        }
    }

    void NetworkReactor::verify_tls_backend()
    {
        if (this->m_tls_credentials.certificate_pem().empty() || this->m_tls_credentials.private_key_pem().empty())
            throw std::runtime_error("TLS credentials are empty or invalid");
    }

    struct lws_context *NetworkReactor::context() noexcept
    {
        return this->m_websocket_context;
    }

    struct lws_context const *NetworkReactor::context() const noexcept
    {
        return this->m_websocket_context;
    }

    TransportLayerSecurityCertificate &NetworkReactor::tls_credentials() noexcept
    {
        return this->m_tls_credentials;
    }

    int NetworkReactor::raw_signal_lws_callback(struct lws *websocket_instance, enum lws_callback_reasons const reason, void * /* user_data */, void * /* inbound_data */, std::size_t const /* length */)
    {
        if (reason == LWS_CALLBACK_RAW_RX_FILE)
        {
            auto *const callback_pointer = static_cast<std::function<void()> *>(lws_get_opaque_user_data(websocket_instance));
            if ((callback_pointer != nullptr) && ((*callback_pointer) != nullptr))
                (*callback_pointer)();
        }
        return 0;
    }

    bool NetworkReactor::register_raw_file_descriptor(int const file_descriptor, std::function<void()> on_readable_callback)
    {
        if ((this->m_mesh_vhost == nullptr) || (file_descriptor < 0) || (on_readable_callback == nullptr))
            return false;

        int const duplicated_descriptor = ::fcntl(file_descriptor, F_DUPFD_CLOEXEC, 0);
        if (duplicated_descriptor < 0)
            return false;

        auto callback_holder = std::make_unique<std::function<void()>>(std::move(on_readable_callback));
        lws_adopt_desc_t adoption_info;
        std::memset(&adoption_info, 0, sizeof(adoption_info));
        adoption_info.vh = this->m_mesh_vhost;
        adoption_info.type = LWS_ADOPT_RAW_FILE_DESC;
        adoption_info.fd.filefd = static_cast<lws_filefd_type>(duplicated_descriptor);
        adoption_info.vh_prot_name = "raw-shm-signal";
        adoption_info.parent = nullptr;
        adoption_info.opaque = callback_holder.get();

        struct lws *const adopted_instance = lws_adopt_descriptor_vhost_via_info(&adoption_info);
        if (adopted_instance == nullptr)
        {
            ::close(duplicated_descriptor);
            return false;
        }

        this->m_raw_descriptor_callbacks.push_back(std::move(callback_holder));
        return true;
    }

    int NetworkReactor::lws_callback(struct lws *websocket_instance, enum lws_callback_reasons const reason, void *user_data, void *inbound_data, std::size_t const length)
    {
        struct lws_context *context = lws_get_context(websocket_instance);
        if (context == nullptr)
            return 0;

        NetworkReactor *reactor = static_cast<NetworkReactor *>(lws_context_user(context));
        if (reactor == nullptr)
            return 0;

        return reactor->handle_lws_event(websocket_instance, reason, user_data, inbound_data, length);
    }

    int NetworkReactor::handle_lws_event(struct lws *websocket_instance, enum lws_callback_reasons const reason, void *user_data, void *inbound_data, std::size_t const length)
    {
        bool const is_termination_reason = ((reason == LWS_CALLBACK_CLOSED) || (reason == LWS_CALLBACK_CLOSED_HTTP) || (reason == LWS_CALLBACK_CLOSED_CLIENT_HTTP) || (reason == LWS_CALLBACK_CLIENT_CLOSED) || (reason == LWS_CALLBACK_CLIENT_CONNECTION_ERROR) || (reason == LWS_CALLBACK_WSI_DESTROY));

        if ((websocket_instance != nullptr) && !is_termination_reason && (reason != LWS_CALLBACK_OPENSSL_LOAD_EXTRA_SERVER_VERIFY_CERTS) && (this->m_disconnecting_instances.find(websocket_instance) != this->m_disconnecting_instances.end()))
            return -1;

        core::TransportHandle transport_handle = core::TransportHandle::INVALID;
        if ((websocket_instance != nullptr) && !is_termination_reason && (reason != LWS_CALLBACK_OPENSSL_LOAD_EXTRA_SERVER_VERIFY_CERTS))
            transport_handle = this->ensure_transport_handle(websocket_instance);

        switch (reason)
        {
            case LWS_CALLBACK_ESTABLISHED:
            case LWS_CALLBACK_CLIENT_ESTABLISHED:
            case LWS_CALLBACK_ESTABLISHED_CLIENT_HTTP:
            {
                struct lws *parent_instance = lws_wt_get_session_wsi(websocket_instance);
                if ((parent_instance != nullptr) && (parent_instance != websocket_instance))
                    break;

                if (this->m_event_listener != nullptr)
                    this->m_event_listener->on_connection_established(transport_handle);
                lws_callback_on_writable(websocket_instance);
                break;
            }

            case LWS_CALLBACK_RECEIVE:
            case LWS_CALLBACK_CLIENT_RECEIVE:
            case LWS_CALLBACK_RECEIVE_CLIENT_HTTP:
            case LWS_CALLBACK_RECEIVE_CLIENT_HTTP_READ:
            case LWS_CALLBACK_HTTP_BODY:
            case LWS_CALLBACK_RAW_RX:
            case LWS_CALLBACK_QT_SERVER_RECEIVE:
            case LWS_CALLBACK_QT_CLIENT_RECEIVE:
            {
                if (this->m_event_listener != nullptr)
                    this->m_event_listener->on_wire_data_received(transport_handle, static_cast<uint8_t const *>(inbound_data), length);
                break;
            }

            case LWS_CALLBACK_SERVER_WRITEABLE:
            case LWS_CALLBACK_CLIENT_WRITEABLE:
            case LWS_CALLBACK_CLIENT_HTTP_WRITEABLE:
            case LWS_CALLBACK_HTTP_WRITEABLE:
            {
                if (this->m_event_listener != nullptr)
                    this->m_event_listener->on_peer_writable(transport_handle);
                break;
            }

            case LWS_CALLBACK_OPENSSL_LOAD_EXTRA_SERVER_VERIFY_CERTS:
            {
                this->m_server_ssl_context = static_cast<SSL_CTX *>(user_data);
                break;
            }

            case LWS_CALLBACK_CLOSED:
            case LWS_CALLBACK_CLOSED_HTTP:
            case LWS_CALLBACK_CLOSED_CLIENT_HTTP:
            case LWS_CALLBACK_CLIENT_CLOSED:
            case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
            case LWS_CALLBACK_WSI_DESTROY:
            {
                core::TransportHandle const destroyed_handle = this->release_transport_handle(websocket_instance);
                if ((destroyed_handle != core::TransportHandle::INVALID) && (this->m_event_listener != nullptr))
                    this->m_event_listener->on_connection_destroyed(destroyed_handle);
                break;
            }

            default:
                break;
        }

        return 0;
    }

    int NetworkReactor::certificate_http_lws_callback(struct lws *websocket_instance, enum lws_callback_reasons const reason, void *user_data, void *inbound_data, std::size_t const length)
    {
        struct lws_context *const context = lws_get_context(websocket_instance);
        if (context == nullptr)
            return lws_callback_http_dummy(websocket_instance, reason, user_data, inbound_data, length);

        NetworkReactor *const reactor = static_cast<NetworkReactor *>(lws_context_user(context));
        if (reactor == nullptr)
            return lws_callback_http_dummy(websocket_instance, reason, user_data, inbound_data, length);

        return reactor->handle_certificate_http_event(websocket_instance, reason, user_data, inbound_data, length);
    }

    int NetworkReactor::handle_certificate_http_event(struct lws *websocket_instance, enum lws_callback_reasons const reason, void *user_data, void *inbound_data, std::size_t const length)
    {
        switch (reason)
        {
            case LWS_CALLBACK_FILTER_NETWORK_CONNECTION:
            {
                if (this->m_active_certificate_http_connections.size() >= MAXIMUM_CONCURRENT_CERTIFICATE_HTTP_CONNECTIONS)
                    return -1;
                return 0;
            }

            case LWS_CALLBACK_SERVER_NEW_CLIENT_INSTANTIATED:
            {
                if (websocket_instance != nullptr)
                    this->m_active_certificate_http_connections.insert(websocket_instance);
                return 0;
            }

            case LWS_CALLBACK_CLOSED_HTTP:
            case LWS_CALLBACK_WSI_DESTROY:
            {
                if (websocket_instance != nullptr)
                    this->m_active_certificate_http_connections.erase(websocket_instance);
                return lws_callback_http_dummy(websocket_instance, reason, user_data, inbound_data, length);
            }

            case LWS_CALLBACK_HTTP:
            {
                if (websocket_instance != nullptr)
                    this->m_active_certificate_http_connections.insert(websocket_instance);

                std::string_view const request_uri(((inbound_data != nullptr) ? static_cast<char const *>(inbound_data) : ""), length);
                if (lws_hdr_total_length(websocket_instance, WSI_TOKEN_OPTIONS_URI) > 0)
                    return write_empty_http_status(websocket_instance, HTTP_STATUS_NO_CONTENT, this->m_certificate_hash_http_cors_origin, true);

                if (lws_hdr_total_length(websocket_instance, WSI_TOKEN_GET_URI) == 0)
                    return write_empty_http_status(websocket_instance, HTTP_STATUS_METHOD_NOT_ALLOWED, std::string_view{}, false);

                if (request_uri != "/certificate-hashes")
                    return write_empty_http_status(websocket_instance, HTTP_STATUS_NOT_FOUND, std::string_view{}, false);

                auto *const session = static_cast<CertificateHttpSession *>(user_data);
                if (session == nullptr)
                    return -1;

                std::vector<CertificateSha256Hash> const hashes = this->m_tls_credentials.active_certificate_hashes();
                std::string json_payload = (this->m_tls_credentials.is_self_signed() ? "{\"self_signed\":true,\"hashes\":[" : "{\"self_signed\":false,\"hashes\":[");
                for (std::size_t hash_index = 0U; hash_index < hashes.size(); ++hash_index)
                {
                    if (hash_index > 0U)
                        json_payload.push_back(',');
                    json_payload.push_back('"');
                    json_payload += encode_base64(hashes[hash_index].data(), hashes[hash_index].size());
                    json_payload.push_back('"');
                }
                json_payload += "]}";

                if (json_payload.size() > sizeof(session->response_body))
                    return -1;

                std::memcpy(session->response_body, json_payload.data(), json_payload.size());
                session->body_length = json_payload.size();
                session->bytes_written = 0U;

                uint8_t header_buffer[(LWS_PRE + HTTP_RESPONSE_BUFFER_CAPACITY)]{};
                unsigned char *header_start = (header_buffer + LWS_PRE);
                unsigned char *header_cursor = header_start;
                unsigned char *const header_end = (header_buffer + sizeof(header_buffer));

                bool headers_ok = (lws_add_http_common_headers(websocket_instance, HTTP_STATUS_OK, "application/json", static_cast<lws_filepos_t>(session->body_length), &header_cursor, header_end) == 0);
                headers_ok = (headers_ok && append_http_header(websocket_instance, "Cache-Control:", "no-store", header_cursor, header_end));
                if (!this->m_certificate_hash_http_cors_origin.empty())
                {
                    headers_ok = (headers_ok && append_http_header(websocket_instance, "Access-Control-Allow-Origin:", this->m_certificate_hash_http_cors_origin, header_cursor, header_end));
                    headers_ok = (headers_ok && append_http_header(websocket_instance, "Access-Control-Allow-Private-Network:", "true", header_cursor, header_end));
                }
                headers_ok = (headers_ok && (lws_finalize_write_http_header(websocket_instance, header_start, &header_cursor, header_end) == 0));
                if (!headers_ok)
                    return -1;

                lws_callback_on_writable(websocket_instance);
                return 0;
            }

            case LWS_CALLBACK_HTTP_WRITEABLE:
            {
                auto *const session = static_cast<CertificateHttpSession *>(user_data);
                if (session == nullptr)
                    return -1;

                if (lws_send_pipe_choked(websocket_instance) != 0)
                {
                    lws_callback_on_writable(websocket_instance);
                    return 0;
                }

                while (session->bytes_written < session->body_length)
                {
                    if (lws_send_pipe_choked(websocket_instance) != 0)
                    {
                        lws_callback_on_writable(websocket_instance);
                        return 0;
                    }

                    std::size_t const remaining_bytes = (session->body_length - session->bytes_written);
                    std::size_t const chunk_length = std::min<std::size_t>(remaining_bytes, HTTP_RESPONSE_BUFFER_CAPACITY);
                    bool const is_final_chunk = ((session->bytes_written + chunk_length) == session->body_length);
                    enum lws_write_protocol const write_protocol = (is_final_chunk ? LWS_WRITE_HTTP_FINAL : LWS_WRITE_HTTP);

                    uint8_t write_buffer[(LWS_PRE + HTTP_RESPONSE_BUFFER_CAPACITY)]{};
                    std::memcpy((write_buffer + LWS_PRE), (session->response_body + session->bytes_written), chunk_length);
                    int const written = lws_write(websocket_instance, (write_buffer + LWS_PRE), chunk_length, write_protocol);
                    if (written < 0)
                        return -1;

                    session->bytes_written += static_cast<std::size_t>(written);
                    if (static_cast<std::size_t>(written) < chunk_length)
                    {
                        lws_callback_on_writable(websocket_instance);
                        return 0;
                    }
                }

                return ((lws_http_transaction_completed(websocket_instance) != 0) ? -1 : 0);
            }

            default:
                return lws_callback_http_dummy(websocket_instance, reason, user_data, inbound_data, length);
        }
    }

    void NetworkReactor::request_poll() noexcept
    {
        if (this->m_websocket_context != nullptr)
            lws_cancel_service(this->m_websocket_context);
    }
} // namespace sss::communication
