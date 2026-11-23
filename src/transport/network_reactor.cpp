#include "transport/network_reactor.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>

#include <libwebsockets.h>
#include <openssl/bio.h>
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
     * @brief Supported libwebsockets sub-protocol list for WebTransport mesh framing.
     */
    struct lws_protocols const s_network_protocols[] = {{"webtransport", sss::communication::NetworkReactor::lws_callback, 0, LWS_PROTOCOL_RECEIVE_BUFFER_SIZE, 0, nullptr, LWS_PROTOCOL_RECEIVE_BUFFER_SIZE}, {nullptr, nullptr, 0, 0, 0, nullptr, 0}};

    /**
     * @brief Backoff delay table in milliseconds for peer keepalive retry.
     */
    static uint32_t const s_retry_backoff_table[] = {1000, 2000, 5000};

    /**
     * @brief Native libwebsockets retry and idle keepalive policy for ping/pong heartbeats.
     */
    static lws_retry_bo_t const s_idle_ping_policy = {s_retry_backoff_table, 3, 3, 5, 15, 20};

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
          m_server_ssl_context(nullptr),
          m_tls_credentials(),
          m_event_listener(nullptr),
          m_flow_control_paused_streams(),
          m_paused_streams_mutex(),
          m_active_handles(),
          m_active_handles_mutex(),
          m_service_timeout_timer{}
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

    bool NetworkReactor::is_active_handle(struct lws *websocket_instance) const noexcept
    {
        if (websocket_instance == nullptr)
            return false;
        std::lock_guard<concurrency::Mutex> lock(this->m_active_handles_mutex);
        return (this->m_active_handles.find(websocket_instance) != this->m_active_handles.end());
    }

    void NetworkReactor::register_active_handle(struct lws *websocket_instance) noexcept
    {
        if (websocket_instance != nullptr)
        {
            std::lock_guard<concurrency::Mutex> lock(this->m_active_handles_mutex);
            this->m_active_handles.insert(websocket_instance);
        }
    }

    void NetworkReactor::unregister_active_handle(struct lws *websocket_instance) noexcept
    {
        if (websocket_instance != nullptr)
        {
            {
                std::lock_guard<concurrency::Mutex> lock(this->m_active_handles_mutex);
                this->m_active_handles.erase(websocket_instance);
            }
            {
                std::lock_guard<concurrency::Mutex> pause_lock(this->m_paused_streams_mutex);
                auto iterator = std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), websocket_instance);
                if (iterator != this->m_flow_control_paused_streams.end())
                    this->m_flow_control_paused_streams.erase(iterator);
            }
        }
    }

    void NetworkReactor::initialize(uint16_t const listen_port, std::size_t const buffer_size_bytes, std::string const &listen_address)
    {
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
        std::size_t const clamped_buffer_size = std::min<std::size_t>(buffer_size_bytes, static_cast<std::size_t>(std::numeric_limits<unsigned int>::max()));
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

        std::string const certificate_pem = this->m_tls_credentials.certificate_pem();
        std::string const private_key_pem = this->m_tls_credentials.private_key_pem();
        if ((certificate_pem.size() > static_cast<std::size_t>(std::numeric_limits<unsigned int>::max())) || (private_key_pem.size() > static_cast<std::size_t>(std::numeric_limits<unsigned int>::max())))
        {
            this->destroy();
            throw std::runtime_error("TLS credentials exceed maximum supported buffer length");
        }

        vhost_creation_info.server_ssl_cert_mem = certificate_pem.data();
        vhost_creation_info.server_ssl_cert_mem_len = static_cast<unsigned int>(certificate_pem.size());
        vhost_creation_info.server_ssl_private_key_mem = private_key_pem.data();
        vhost_creation_info.server_ssl_private_key_mem_len = static_cast<unsigned int>(private_key_pem.size());
        vhost_creation_info.options = creation_info.options;

        struct lws_vhost *mesh_vhost = lws_create_vhost(this->m_websocket_context, &vhost_creation_info);
        if (mesh_vhost == nullptr)
        {
            this->destroy();
            throw std::runtime_error("Failed to create QUIC vhost on port " + std::to_string(listen_port));
        }

        char const *bind_address = (((listen_address == "0.0.0.0") || listen_address.empty()) ? nullptr : listen_address.c_str());

        struct lws *quic_listener = lws_create_adopt_udp(mesh_vhost, bind_address, static_cast<int>(listen_port), LWS_CAUDP_BIND, "webtransport", nullptr, nullptr, nullptr, nullptr, "quic_listen");
        if (quic_listener != nullptr)
        {
            this->register_active_handle(quic_listener);
        }
        else
        {
            this->destroy();
            throw std::runtime_error("Failed to initialize communication on address " + listen_address + " port " + std::to_string(listen_port));
        }
    }

    void NetworkReactor::destroy() noexcept
    {
        if (this->m_websocket_context != nullptr)
        {
            lws_sul_cancel(&this->m_service_timeout_timer);
            struct lws_context *context_to_destroy = this->m_websocket_context;
            this->m_websocket_context = nullptr;
            lws_context_destroy(context_to_destroy);
        }
        this->m_server_ssl_context = nullptr;
        {
            std::lock_guard<concurrency::Mutex> lock(this->m_paused_streams_mutex);
            this->m_flow_control_paused_streams.clear();
        }
        {
            std::lock_guard<concurrency::Mutex> lock(this->m_active_handles_mutex);
            this->m_active_handles.clear();
        }
    }

    int NetworkReactor::service(int const timeout_milliseconds)
    {
        if (this->m_websocket_context == nullptr)
            return 0;

        if (timeout_milliseconds <= 0)
            return lws_service(this->m_websocket_context, -1);

        lws_sul_schedule(this->m_websocket_context, 0, &this->m_service_timeout_timer, service_timeout_timer_callback, (static_cast<lws_usec_t>(timeout_milliseconds) * LWS_US_PER_MS));

        int const service_result = lws_service(this->m_websocket_context, 0);
        lws_sul_cancel(&this->m_service_timeout_timer);
        return service_result;
    }

    struct lws *NetworkReactor::connect(std::string const &host_address, uint16_t const port_number)
    {
        if (this->m_websocket_context == nullptr)
            return nullptr;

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
        connection_info.alpn = "h3";
        connection_info.disable_h3_fallback = 1;

        struct lws *websocket_instance = lws_client_connect_via_info(&connection_info);
        if (websocket_instance != nullptr)
            this->register_active_handle(websocket_instance);
        return websocket_instance;
    }

    void NetworkReactor::disconnect(struct lws *websocket_instance)
    {
        if ((websocket_instance == nullptr) || (this->m_websocket_context == nullptr))
            return;

        if (this->is_active_handle(websocket_instance))
            lws_set_timeout(websocket_instance, PENDING_TIMEOUT_CLOSE_ACK, LWS_TO_KILL_ASYNC);
    }

    void NetworkReactor::request_write(struct lws *websocket_instance) noexcept
    {
        if ((websocket_instance != nullptr) && (this->m_websocket_context != nullptr) && this->is_active_handle(websocket_instance))
            lws_callback_on_writable(websocket_instance);
    }

    int NetworkReactor::write_wire_data(struct lws *websocket_instance, uint8_t const *data_buffer, std::size_t const length, bool const is_terminal)
    {
        if ((websocket_instance == nullptr) || (data_buffer == nullptr) || (length == 0))
            return -1;

        if (!this->is_active_handle(websocket_instance))
            return -1;

        int const write_flags = (is_terminal ? LWS_WRITE_HTTP_FINAL : LWS_WRITE_HTTP);

        return lws_write(websocket_instance, const_cast<unsigned char *>(data_buffer), length, static_cast<enum lws_write_protocol>(write_flags));
    }

    void NetworkReactor::pause_stream(struct lws *stream_websocket_instance) noexcept
    {
        if (stream_websocket_instance == nullptr)
            return;

        if ((this->m_websocket_context != nullptr) && this->is_active_handle(stream_websocket_instance))
            lws_rx_flow_control(stream_websocket_instance, 0);

        std::lock_guard<concurrency::Mutex> lock(this->m_paused_streams_mutex);
        if (std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), stream_websocket_instance) == this->m_flow_control_paused_streams.end())
            this->m_flow_control_paused_streams.push_back(stream_websocket_instance);
    }

    void NetworkReactor::resume_stream(struct lws *stream_websocket_instance) noexcept
    {
        if (stream_websocket_instance == nullptr)
            return;

        if ((this->m_websocket_context != nullptr) && this->is_active_handle(stream_websocket_instance))
            lws_rx_flow_control(stream_websocket_instance, 1);

        std::lock_guard<concurrency::Mutex> lock(this->m_paused_streams_mutex);
        auto iterator = std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), stream_websocket_instance);
        if (iterator != this->m_flow_control_paused_streams.end())
            this->m_flow_control_paused_streams.erase(iterator);
    }

    bool NetworkReactor::is_stream_paused(struct lws *stream_websocket_instance) const noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_paused_streams_mutex);
        return (std::find(this->m_flow_control_paused_streams.begin(), this->m_flow_control_paused_streams.end(), stream_websocket_instance) != this->m_flow_control_paused_streams.end());
    }

    std::vector<struct lws *> NetworkReactor::paused_streams() const noexcept
    {
        std::lock_guard<concurrency::Mutex> lock(this->m_paused_streams_mutex);
        return this->m_flow_control_paused_streams;
    }

    void NetworkReactor::rotate_tls_certificate_if_needed(std::chrono::steady_clock::time_point const current_time)
    {
        if (this->m_tls_credentials.needs_rotation(current_time))
            this->rotate_tls_certificate(current_time);
    }

    void NetworkReactor::rotate_tls_certificate(std::chrono::steady_clock::time_point const current_time)
    {
        this->m_tls_credentials.rotate(current_time);

        if (this->m_server_ssl_context == nullptr)
            return;

        auto const credentials = this->m_tls_credentials.active_credentials();
        if (!credentials || credentials->certificate_pem.empty() || credentials->private_key_pem.empty())
            return;

        std::string const &certificate_pem = credentials->certificate_pem;
        std::string const &private_key_pem = credentials->private_key_pem;
        if ((certificate_pem.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) || (private_key_pem.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())))
            return;

        X509 *certificate = nullptr;
        BIO *bio_certificate = BIO_new_mem_buf(certificate_pem.data(), static_cast<int>(certificate_pem.size()));
        if (bio_certificate != nullptr)
        {
            certificate = PEM_read_bio_X509(bio_certificate, nullptr, nullptr, nullptr);
            BIO_free(bio_certificate);
        }

        EVP_PKEY *private_key = nullptr;
        BIO *bio_private_key = BIO_new_mem_buf(private_key_pem.data(), static_cast<int>(private_key_pem.size()));
        if (bio_private_key != nullptr)
        {
            private_key = PEM_read_bio_PrivateKey(bio_private_key, nullptr, nullptr, nullptr);
            BIO_free(bio_private_key);
        }

        if ((certificate != nullptr) && (private_key != nullptr) && (X509_check_private_key(certificate, private_key) == 1))
        {
            X509 *previous_certificate = SSL_CTX_get0_certificate(this->m_server_ssl_context);
            if (previous_certificate != nullptr)
                X509_up_ref(previous_certificate);
            if ((SSL_CTX_use_certificate(this->m_server_ssl_context, certificate) == 1) && (SSL_CTX_use_PrivateKey(this->m_server_ssl_context, private_key) != 1) && (previous_certificate != nullptr))
                SSL_CTX_use_certificate(this->m_server_ssl_context, previous_certificate);
            if (previous_certificate != nullptr)
                X509_free(previous_certificate);
        }

        if (certificate != nullptr)
            X509_free(certificate);
        if (private_key != nullptr)
            EVP_PKEY_free(private_key);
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

        if ((websocket_instance != nullptr) && !is_termination_reason && (reason != LWS_CALLBACK_OPENSSL_LOAD_EXTRA_SERVER_VERIFY_CERTS))
            this->register_active_handle(websocket_instance);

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
                    this->m_event_listener->on_connection_established(websocket_instance);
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
                    this->m_event_listener->on_wire_data_received(websocket_instance, static_cast<uint8_t const *>(inbound_data), length);
                break;
            }

            case LWS_CALLBACK_SERVER_WRITEABLE:
            case LWS_CALLBACK_CLIENT_WRITEABLE:
            case LWS_CALLBACK_CLIENT_HTTP_WRITEABLE:
            case LWS_CALLBACK_HTTP_WRITEABLE:
            {
                if (this->m_event_listener != nullptr)
                    this->m_event_listener->on_peer_writable(websocket_instance);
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
                this->unregister_active_handle(websocket_instance);
                if (this->m_event_listener != nullptr)
                    this->m_event_listener->on_connection_destroyed(websocket_instance);
                break;
            }

            default:
                break;
        }

        return 0;
    }

    void NetworkReactor::request_poll() noexcept
    {
        if (this->m_websocket_context != nullptr)
            lws_cancel_service(this->m_websocket_context);
    }
} // namespace sss::communication
