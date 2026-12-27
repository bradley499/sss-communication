#include "network/network_reactor.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <stdexcept>
#include <string>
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
     * @brief Initial QUIC congestion window size (256 KB).
     */
    constexpr uint64_t QUIC_INITIAL_CONGESTION_WINDOW_SIZE = (256ULL * 1024ULL);

    /**
     * @brief Maximum QUIC receive flow-control window size accepted by libwebsockets (16 MB).
     */
    constexpr uint64_t QUIC_MAXIMUM_RECEIVE_WINDOW_SIZE = (16ULL * 1024ULL * 1024ULL);

    /**
     * @brief Credit threshold covering libwebsockets' single-MTU headroom floor during congestion throttling.
     */
    constexpr int QUIC_CONGESTION_FLOOR_CREDIT_BYTES = 1500;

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
        return ((current_window < QUIC_MAXIMUM_RECEIVE_WINDOW_SIZE) ? QUIC_MAXIMUM_RECEIVE_WINDOW_SIZE : current_window);
    }

    /**
     * @brief Supported libwebsockets sub-protocol list for WebTransport mesh framing and raw local signaling.
     */
    struct lws_protocols const s_network_protocols[] = {{"webtransport", sss::communication::NetworkReactor::lws_callback, 0, LWS_PROTOCOL_RECEIVE_BUFFER_SIZE, 0, nullptr, LWS_PROTOCOL_RECEIVE_BUFFER_SIZE}, {"raw-shm-signal", sss::communication::NetworkReactor::raw_signal_lws_callback, 0, 0, 0, nullptr, 0}, {nullptr, nullptr, 0, 0, 0, nullptr, 0}};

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
          m_mesh_vhost(nullptr),
          m_quic_listener(nullptr),
          m_server_ssl_context(nullptr),
          m_tls_credentials(),
          m_event_listener(nullptr),
          m_next_transport_handle(1ULL),
          m_handle_to_lws(),
          m_lws_to_handle(),
          m_flow_control_paused_streams(),
          m_service_timeout_timer{},
          m_raw_descriptor_callbacks(),
          m_pending_flush_passes(),
          m_disconnecting_instances(),
          m_in_writable_callback(false),
          m_quic_bytes_in_flight(),
          m_quic_consecutive_discards(),
          m_congestion_deferred_handles(),
          m_current_pollout_blocked(false),
          m_certificate_hash_mutex(),
          m_current_certificate_hash(std::nullopt)
    {
        lws_set_log_level(0, nullptr);
    }

    NetworkReactor::NetworkReactor(std::filesystem::path const &certificate_path, std::filesystem::path const &private_key_path)
        : m_websocket_context(nullptr),
          m_mesh_vhost(nullptr),
          m_quic_listener(nullptr),
          m_server_ssl_context(nullptr),
          m_tls_credentials(((!certificate_path.empty() && !private_key_path.empty()) ? TransportLayerSecurityCertificate(certificate_path, private_key_path) : TransportLayerSecurityCertificate())),
          m_event_listener(nullptr),
          m_next_transport_handle(1ULL),
          m_handle_to_lws(),
          m_lws_to_handle(),
          m_flow_control_paused_streams(),
          m_service_timeout_timer{},
          m_raw_descriptor_callbacks(),
          m_pending_flush_passes(),
          m_disconnecting_instances(),
          m_in_writable_callback(false),
          m_quic_bytes_in_flight(),
          m_quic_consecutive_discards(),
          m_congestion_deferred_handles(),
          m_current_pollout_blocked(false),
          m_certificate_hash_mutex(),
          m_current_certificate_hash(std::nullopt)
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
        this->m_congestion_deferred_handles.erase(released_handle);
        this->m_quic_bytes_in_flight.erase(websocket_instance);
        this->m_quic_consecutive_discards.erase(websocket_instance);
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

    void NetworkReactor::initialize(uint16_t const listen_port, std::size_t const buffer_size_bytes, std::string const &listen_address)
    {
        struct lws_context_creation_info creation_info;
        std::memset(&creation_info, 0, sizeof(creation_info));

        creation_info.port = CONTEXT_PORT_NO_LISTEN;
        creation_info.protocols = s_network_protocols;
        creation_info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT | LWS_SERVER_OPTION_EXPLICIT_VHOSTS | LWS_SERVER_OPTION_ALLOW_NON_SSL_ON_SSL_PORT | LWS_SERVER_OPTION_ALLOW_LISTEN_SHARE | LWS_SERVER_OPTION_CMDLINE_FORCE_H3 | LWS_SERVER_OPTION_DISABLE_IPV6;
        creation_info.retry_and_idle_policy = &s_idle_ping_policy;
        creation_info.user = this;
        creation_info.quic_initial_cwnd = static_cast<unsigned int>(QUIC_INITIAL_CONGESTION_WINDOW_SIZE);

        static struct lws_cc_ops const s_quic_congestion_ops = {&NetworkReactor::quic_congestion_init, &NetworkReactor::quic_congestion_on_sent, &NetworkReactor::quic_congestion_on_acknowledgment, &NetworkReactor::quic_congestion_on_loss, &NetworkReactor::quic_congestion_on_discard, lws_cc_ops_newreno.on_persistent_congestion, &NetworkReactor::quic_congestion_can_send, &NetworkReactor::quic_congestion_get_pacing_delay};
        creation_info.quic_cc_ops = &s_quic_congestion_ops;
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

        auto const initial_credentials = this->m_tls_credentials.active_credentials();
        if (initial_credentials == nullptr)
        {
            this->destroy();
            throw std::runtime_error("TLS credentials are empty or invalid");
        }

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
            certificate_pem_storage = initial_credentials->certificate_pem;
            private_key_pem_storage = initial_credentials->private_key_pem;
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
            this->m_quic_listener = quic_listener;
            (void)this->ensure_transport_handle(quic_listener);
        }
        else
        {
            this->destroy();
            throw std::runtime_error("Failed to initialize communication on address " + listen_address + " port " + std::to_string(listen_port));
        }

        {
            std::lock_guard<std::mutex> hash_lock(this->m_certificate_hash_mutex);
            this->m_current_certificate_hash = initial_credentials->sha256_hash;
        }
    }

    void NetworkReactor::destroy() noexcept
    {
        {
            std::lock_guard<std::mutex> hash_lock(this->m_certificate_hash_mutex);
            this->m_current_certificate_hash = std::nullopt;
        }
        if (this->m_websocket_context != nullptr)
        {
            lws_sul_cancel(&this->m_service_timeout_timer);
            struct lws_context *context_to_destroy = this->m_websocket_context;
            this->m_websocket_context = nullptr;
            this->m_mesh_vhost = nullptr;
            this->m_quic_listener = nullptr;
            lws_context_destroy(context_to_destroy);
        }
        this->m_raw_descriptor_callbacks.clear();
        this->m_pending_flush_passes.clear();
        this->m_quic_bytes_in_flight.clear();
        this->m_quic_consecutive_discards.clear();
        this->m_congestion_deferred_handles.clear();
        this->m_current_pollout_blocked = false;
        this->m_disconnecting_instances.clear();
        this->m_in_writable_callback = false;
        this->m_server_ssl_context = nullptr;
        this->m_flow_control_paused_streams.clear();
        this->m_handle_to_lws.clear();
        this->m_lws_to_handle.clear();
    }

    int NetworkReactor::service(int const timeout_milliseconds)
    {
        if (this->m_websocket_context == nullptr)
            return 0;

        this->m_current_pollout_blocked = false;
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
        this->m_current_pollout_blocked = false;

        this->clear_listener_timeout();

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
        if ((websocket_instance != nullptr) && (websocket_instance != this->m_quic_listener))
        {
            this->m_disconnecting_instances.insert(websocket_instance);
            this->m_pending_flush_passes.erase(transport_handle);
            this->m_congestion_deferred_handles.erase(transport_handle);
            lws_set_timeout(websocket_instance, PENDING_TIMEOUT_CLOSE_ACK, LWS_TO_KILL_ASYNC);
        }
    }

    void NetworkReactor::request_write(core::TransportHandle const transport_handle) noexcept
    {
        if ((transport_handle == core::TransportHandle::INVALID) || (this->m_websocket_context == nullptr))
            return;

        struct lws *const websocket_instance = this->lookup_lws(transport_handle);
        if (websocket_instance == nullptr)
            return;

        if (this->m_in_writable_callback)
        {
            try
            {
                auto const existing_iterator = this->m_pending_flush_passes.find(transport_handle);
                std::size_t const current_passes = ((existing_iterator != this->m_pending_flush_passes.end()) ? existing_iterator->second : 0U);
                if (current_passes == 0U)
                    this->m_pending_flush_passes.insert_or_assign(transport_handle, 1U);
            }
            catch (...)
            {
            }
            return;
        }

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
            auto const existing_iterator = this->m_pending_flush_passes.find(transport_handle);
            std::size_t const current_passes = ((existing_iterator != this->m_pending_flush_passes.end()) ? existing_iterator->second : 0U);
            if (current_passes == 0U)
                this->m_pending_flush_passes.insert_or_assign(transport_handle, 1U);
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
                    {
                        std::lock_guard<std::mutex> hash_lock(this->m_certificate_hash_mutex);
                        this->m_current_certificate_hash = credentials->sha256_hash;
                    }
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

    TransportLayerSecurityCertificate const &NetworkReactor::tls_credentials() const noexcept
    {
        return this->m_tls_credentials;
    }

    std::optional<CertificateSha256Hash> NetworkReactor::current_certificate_hash() const
    {
        std::lock_guard<std::mutex> hash_lock(this->m_certificate_hash_mutex);
        return this->m_current_certificate_hash;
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
                if ((length == 0U) && (websocket_instance != nullptr) && (lws_wt_is_session(websocket_instance) != 0))
                {
                    this->disconnect(transport_handle);
                    return -1;
                }

                if (this->m_event_listener != nullptr)
                    this->m_event_listener->on_wire_data_received(transport_handle, static_cast<uint8_t const *>(inbound_data), length);
                break;
            }

            case LWS_CALLBACK_SERVER_WRITEABLE:
            case LWS_CALLBACK_CLIENT_WRITEABLE:
            case LWS_CALLBACK_CLIENT_HTTP_WRITEABLE:
            case LWS_CALLBACK_HTTP_WRITEABLE:
            {
                if ((lws_wt_is_unidi(websocket_instance) != 0) && (this->m_current_pollout_blocked || this->has_quic_bytes_in_flight()) && (lws_wsi_tx_credit(websocket_instance, LWSTXCR_US_TO_PEER, 0) <= QUIC_CONGESTION_FLOOR_CREDIT_BYTES))
                {
                    this->m_congestion_deferred_handles.insert(transport_handle);
                    break;
                }

                if (this->m_event_listener != nullptr)
                {
                    bool const previous_in_writable_callback = this->m_in_writable_callback;
                    this->m_in_writable_callback = true;
                    try
                    {
                        this->m_event_listener->on_peer_writable(transport_handle);
                    }
                    catch (...)
                    {
                        this->m_in_writable_callback = previous_in_writable_callback;
                        throw;
                    }
                    this->m_in_writable_callback = previous_in_writable_callback;
                }
                break;
            }

            case LWS_CALLBACK_OPENSSL_LOAD_EXTRA_SERVER_VERIFY_CERTS:
            {
                this->m_server_ssl_context = static_cast<SSL_CTX *>(user_data);
                if (this->m_server_ssl_context != nullptr)
                {
                    (void)SSL_CTX_set_options(this->m_server_ssl_context, SSL_OP_NO_TICKET);
                    (void)SSL_CTX_set_session_cache_mode(this->m_server_ssl_context, SSL_SESS_CACHE_OFF);
                    (void)SSL_CTX_set_num_tickets(this->m_server_ssl_context, 0U);
                }
                break;
            }

            case LWS_CALLBACK_CLOSED:
            case LWS_CALLBACK_CLOSED_HTTP:
            case LWS_CALLBACK_CLOSED_CLIENT_HTTP:
            case LWS_CALLBACK_CLIENT_CLOSED:
            case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
            case LWS_CALLBACK_WSI_DESTROY:
            {
                if (websocket_instance == this->m_quic_listener)
                    this->m_quic_listener = nullptr;
                else
                    this->clear_listener_timeout();

                this->m_quic_bytes_in_flight.erase(websocket_instance);
                this->m_quic_consecutive_discards.erase(websocket_instance);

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

    void NetworkReactor::clear_listener_timeout() noexcept
    {
        if ((this->m_websocket_context != nullptr) && (this->m_quic_listener != nullptr))
            lws_set_timeout(this->m_quic_listener, NO_PENDING_TIMEOUT, 0);
    }

    void NetworkReactor::on_quic_connection_initialized(struct lws *network_websocket_instance)
    {
        if (network_websocket_instance != nullptr)
        {
            this->m_quic_bytes_in_flight.insert_or_assign(network_websocket_instance, 0U);
            this->m_quic_consecutive_discards.erase(network_websocket_instance);
        }
    }

    void NetworkReactor::on_quic_bytes_sent(struct lws *network_websocket_instance, std::size_t const bytes_sent)
    {
        this->m_current_pollout_blocked = false;
        if (network_websocket_instance == nullptr)
            return;

        auto const existing_iterator = this->m_quic_bytes_in_flight.find(network_websocket_instance);
        std::size_t const current_bytes = ((existing_iterator != this->m_quic_bytes_in_flight.end()) ? existing_iterator->second : 0U);
        this->m_quic_bytes_in_flight.insert_or_assign(network_websocket_instance, current_bytes + bytes_sent);
    }

    void NetworkReactor::on_quic_bytes_acknowledged(struct lws *network_websocket_instance, std::size_t const bytes_acknowledged)
    {
        this->m_current_pollout_blocked = false;
        if (network_websocket_instance != nullptr)
        {
            this->m_quic_consecutive_discards.erase(network_websocket_instance);
            auto const existing_iterator = this->m_quic_bytes_in_flight.find(network_websocket_instance);
            if (existing_iterator != this->m_quic_bytes_in_flight.end())
            {
                if (existing_iterator->second > bytes_acknowledged)
                    existing_iterator->second -= bytes_acknowledged;
                else
                    this->m_quic_bytes_in_flight.erase(existing_iterator);
            }
        }
        this->wake_congestion_deferred_handles();
    }

    void NetworkReactor::on_quic_bytes_lost(struct lws *network_websocket_instance, std::size_t const bytes_lost) noexcept
    {
        if (network_websocket_instance == nullptr)
            return;

        auto const existing_iterator = this->m_quic_bytes_in_flight.find(network_websocket_instance);
        if (existing_iterator == this->m_quic_bytes_in_flight.end())
            return;

        if (existing_iterator->second > bytes_lost)
            existing_iterator->second -= bytes_lost;
        else
            this->m_quic_bytes_in_flight.erase(existing_iterator);
    }

    std::size_t NetworkReactor::on_quic_bytes_discarded(struct lws *network_websocket_instance, std::size_t const bytes_discarded) noexcept
    {
        if (network_websocket_instance == nullptr)
            return 0U;

        auto const existing_iterator = this->m_quic_bytes_in_flight.find(network_websocket_instance);
        if (existing_iterator != this->m_quic_bytes_in_flight.end())
        {
            if (existing_iterator->second > bytes_discarded)
                existing_iterator->second -= bytes_discarded;
            else
                this->m_quic_bytes_in_flight.erase(existing_iterator);
        }

        if (bytes_discarded == 0U)
            return 0U;

        auto const discard_iterator = this->m_quic_consecutive_discards.find(network_websocket_instance);
        std::size_t const updated_discards = (((discard_iterator != this->m_quic_consecutive_discards.end()) ? discard_iterator->second : 0U) + 1U);
        try
        {
            this->m_quic_consecutive_discards.insert_or_assign(network_websocket_instance, updated_discards);
        }
        catch (...)
        {
        }
        return updated_discards;
    }

    void NetworkReactor::on_quic_transmit_blocked_state(bool const is_blocked) noexcept
    {
        this->m_current_pollout_blocked = is_blocked;
    }

    void NetworkReactor::wake_congestion_deferred_handles() noexcept
    {
        if (this->m_congestion_deferred_handles.empty())
            return;

        std::unordered_set<core::TransportHandle> deferred_handles = std::move(this->m_congestion_deferred_handles);
        this->m_congestion_deferred_handles.clear();
        for (core::TransportHandle const deferred_handle : deferred_handles)
        {
            struct lws *const websocket_instance = this->lookup_lws(deferred_handle);
            if (websocket_instance != nullptr)
                lws_callback_on_writable(websocket_instance);
        }
    }

    bool NetworkReactor::has_quic_bytes_in_flight() const noexcept
    {
        for (auto const &entry : this->m_quic_bytes_in_flight)
            if (entry.second > 0U)
                return true;

        return false;
    }

    void NetworkReactor::quic_congestion_init(struct lws *network_websocket_instance)
    {
        if (lws_cc_ops_newreno.init != nullptr)
            lws_cc_ops_newreno.init(network_websocket_instance);

        NetworkReactor *const reactor = (((network_websocket_instance != nullptr) && (lws_get_context(network_websocket_instance) != nullptr)) ? static_cast<NetworkReactor *>(lws_context_user(lws_get_context(network_websocket_instance))) : nullptr);
        if (reactor != nullptr)
            reactor->on_quic_connection_initialized(network_websocket_instance);
    }

    void NetworkReactor::quic_congestion_on_sent(struct lws *network_websocket_instance, std::size_t const bytes_sent)
    {
        if (lws_cc_ops_newreno.on_sent != nullptr)
            lws_cc_ops_newreno.on_sent(network_websocket_instance, bytes_sent);

        NetworkReactor *const reactor = (((network_websocket_instance != nullptr) && (lws_get_context(network_websocket_instance) != nullptr)) ? static_cast<NetworkReactor *>(lws_context_user(lws_get_context(network_websocket_instance))) : nullptr);
        if (reactor != nullptr)
            reactor->on_quic_bytes_sent(network_websocket_instance, bytes_sent);
    }

    void NetworkReactor::quic_congestion_on_acknowledgment(struct lws *network_websocket_instance, std::size_t const bytes_acknowledged, lws_usec_t const round_trip_time)
    {
        if (lws_cc_ops_newreno.on_ack != nullptr)
            lws_cc_ops_newreno.on_ack(network_websocket_instance, bytes_acknowledged, round_trip_time);

        NetworkReactor *const reactor = (((network_websocket_instance != nullptr) && (lws_get_context(network_websocket_instance) != nullptr)) ? static_cast<NetworkReactor *>(lws_context_user(lws_get_context(network_websocket_instance))) : nullptr);
        if (reactor != nullptr)
            reactor->on_quic_bytes_acknowledged(network_websocket_instance, bytes_acknowledged);
    }

    void NetworkReactor::quic_congestion_on_loss(struct lws *network_websocket_instance, std::size_t const bytes_lost)
    {
        if (lws_cc_ops_newreno.on_loss != nullptr)
            lws_cc_ops_newreno.on_loss(network_websocket_instance, bytes_lost);

        NetworkReactor *const reactor = (((network_websocket_instance != nullptr) && (lws_get_context(network_websocket_instance) != nullptr)) ? static_cast<NetworkReactor *>(lws_context_user(lws_get_context(network_websocket_instance))) : nullptr);
        if (reactor != nullptr)
            reactor->on_quic_bytes_lost(network_websocket_instance, bytes_lost);
    }

    void NetworkReactor::quic_congestion_on_discard(struct lws *network_websocket_instance, std::size_t const bytes_discarded)
    {
        if (lws_cc_ops_newreno.on_discard != nullptr)
            lws_cc_ops_newreno.on_discard(network_websocket_instance, bytes_discarded);

        NetworkReactor *const reactor = (((network_websocket_instance != nullptr) && (lws_get_context(network_websocket_instance) != nullptr)) ? static_cast<NetworkReactor *>(lws_context_user(lws_get_context(network_websocket_instance))) : nullptr);
        std::size_t const consecutive_discards = ((reactor != nullptr) ? reactor->on_quic_bytes_discarded(network_websocket_instance, bytes_discarded) : ((bytes_discarded > 0U) ? 2U : 0U));

        if (consecutive_discards == 1U)
        {
            if (lws_cc_ops_newreno.on_loss != nullptr)
                lws_cc_ops_newreno.on_loss(network_websocket_instance, 0U);
        }
        else if (consecutive_discards >= 2U)
        {
            if (lws_cc_ops_newreno.on_persistent_congestion != nullptr)
                lws_cc_ops_newreno.on_persistent_congestion(network_websocket_instance);
        }
    }

    int NetworkReactor::quic_congestion_can_send(struct lws *network_websocket_instance, std::size_t const bytes_to_send)
    {
        int const allowed = ((lws_cc_ops_newreno.can_send != nullptr) ? lws_cc_ops_newreno.can_send(network_websocket_instance, bytes_to_send) : 1);

        NetworkReactor *const reactor = (((network_websocket_instance != nullptr) && (lws_get_context(network_websocket_instance) != nullptr)) ? static_cast<NetworkReactor *>(lws_context_user(lws_get_context(network_websocket_instance))) : nullptr);
        if (reactor != nullptr)
            reactor->on_quic_transmit_blocked_state(allowed == 0);

        return allowed;
    }

    lws_usec_t NetworkReactor::quic_congestion_get_pacing_delay(struct lws *network_websocket_instance, std::size_t const bytes_to_send)
    {
        lws_usec_t const pacing_delay = ((lws_cc_ops_newreno.get_pacing_delay != nullptr) ? lws_cc_ops_newreno.get_pacing_delay(network_websocket_instance, bytes_to_send) : 0);

        NetworkReactor *const reactor = (((network_websocket_instance != nullptr) && (lws_get_context(network_websocket_instance) != nullptr)) ? static_cast<NetworkReactor *>(lws_context_user(lws_get_context(network_websocket_instance))) : nullptr);
        if (reactor != nullptr)
            reactor->on_quic_transmit_blocked_state(pacing_delay > 0);

        return pacing_delay;
    }

    void NetworkReactor::request_poll() noexcept
    {
        if (this->m_websocket_context != nullptr)
            lws_cancel_service(this->m_websocket_context);
    }
} // namespace sss::communication
