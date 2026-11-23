#pragma once

#include "communication/peer_endpoint.hpp"
#include "transport/network_event_listener.hpp"
#include "transport/transport_layer_security_certificate.hpp"
#include "utility/concurrency.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_set>
#include <vector>

#include <libwebsockets.h>

struct lws_context;
struct ssl_ctx_st;
typedef struct ssl_ctx_st SSL_CTX;

namespace sss::communication
{
    /**
     * @brief Network input/output reactor managing libwebsockets contexts and raw stream sockets.
     */
    class NetworkReactor
    {
    public:
        /**
         * @brief Default constructor.
         */
        explicit NetworkReactor();

        /**
         * @brief Destructor releasing active context resources.
         */
        ~NetworkReactor();

        NetworkReactor(NetworkReactor const &) = delete;
        NetworkReactor &operator=(NetworkReactor const &) = delete;

        /**
         * @brief Register the event listener receiving socket callbacks.
         * @param listener Pointer to the event listener implementation.
         */
        void set_event_listener(NetworkEventListener *listener) noexcept;

        /**
         * @brief Initialize the network reactor listening on the specified port.
         * @param listen_port TCP/QUIC port to bind.
         * @param buffer_size_bytes Internal protocol buffer size in bytes.
         * @param listen_address Host network address or interface to bind.
         * @throws std::runtime_error If context initialization or port binding fails.
         */
        void initialize(uint16_t const listen_port, std::size_t const buffer_size_bytes, std::string const &listen_address = "0.0.0.0");

        /**
         * @brief Destroy active network context and release socket descriptors.
         */
        void destroy() noexcept;

        /**
         * @brief Execute a polling service iteration.
         * @param timeout_milliseconds Maximum duration to wait in milliseconds (-1 for default wait).
         * @returns 0 on success, or negative error code on failure.
         */
        int service(int const timeout_milliseconds);

        /**
         * @brief Initiate an outbound connection to a remote host and port.
         * @param host_address Destination hostname or IP address.
         * @param port_number Destination port number.
         * @returns Pointer to the initiated connection instance, or nullptr on failure.
         * @throws std::runtime_error If client connection initialization fails.
         */
        struct lws *connect(std::string const &host_address, uint16_t const port_number);

        /**
         * @brief Close and tear down an active network connection.
         * @param websocket_instance Pointer to the connection instance.
         */
        void disconnect(struct lws *websocket_instance);

        /**
         * @brief Request a writable callback on the specified connection instance.
         * @param websocket_instance Pointer to the connection instance.
         */
        void request_write(struct lws *websocket_instance) noexcept;

        /**
         * @brief Transmit raw binary wire data on a connection.
         * @param websocket_instance Pointer to the destination connection instance.
         * @param data_buffer Pointer to the byte buffer to transmit.
         * @param length Number of bytes to transmit.
         * @param is_terminal Flag indicating if this is the final transmission ending the stream.
         * @returns Number of bytes written, or negative error code.
         */
        int write_wire_data(struct lws *websocket_instance, uint8_t const *data_buffer, std::size_t const length, bool const is_terminal = false);

        /**
         * @brief Pause an ingress stream using receive window flow control.
         * @param stream_websocket_instance Pointer to the stream connection instance.
         */
        void pause_stream(struct lws *stream_websocket_instance) noexcept;

        /**
         * @brief Resume a paused ingress stream using receive window flow control.
         * @param stream_websocket_instance Pointer to the stream connection instance.
         */
        void resume_stream(struct lws *stream_websocket_instance) noexcept;

        /**
         * @brief Check whether a stream is currently paused under flow control.
         * @param stream_websocket_instance Pointer to the stream connection instance.
         * @returns True if the stream is currently paused.
         */
        [[nodiscard]] bool is_stream_paused(struct lws *stream_websocket_instance) const noexcept;

        /**
         * @brief Retrieve copy of currently paused stream instances.
         * @returns Vector of paused stream pointers.
         */
        [[nodiscard]] std::vector<struct lws *> paused_streams() const noexcept;

        /**
         * @brief Check whether certificate validity duration expired and rotate when required.
         * @param current_time Time point to evaluate against certificate creation time.
         */
        void rotate_tls_certificate_if_needed(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Rotate the active TLS certificate immediately.
         * @param current_time Current monotonic timestamp.
         */
        void rotate_tls_certificate(std::chrono::steady_clock::time_point const current_time = std::chrono::steady_clock::now());

        /**
         * @brief Validate that the TLS backend meets cryptographic requirements.
         */
        void verify_tls_backend();

        /**
         * @brief Request an immediate event loop poll by cancelling ongoing service wait.
         */
        void request_poll() noexcept;

        /**
         * @brief Retrieve mutable pointer to internal libwebsockets context.
         * @returns Pointer to libwebsockets context.
         */
        [[nodiscard]] struct lws_context *context() noexcept;

        /**
         * @brief Retrieve constant pointer to internal libwebsockets context.
         * @returns Constant pointer to libwebsockets context.
         */
        [[nodiscard]] struct lws_context const *context() const noexcept;

        /**
         * @brief Check whether a connection instance is a valid active libwebsockets handle.
         * @param websocket_instance Pointer to connection instance.
         * @returns True if valid active handle, false otherwise.
         */
        [[nodiscard]] bool is_active_handle(struct lws *websocket_instance) const noexcept;

        /**
         * @brief Register a connection instance as an active libwebsockets handle.
         * @param websocket_instance Pointer to connection instance.
         */
        void register_active_handle(struct lws *websocket_instance) noexcept;

        /**
         * @brief Unregister a connection instance from active libwebsockets handles.
         * @param websocket_instance Pointer to connection instance.
         */
        void unregister_active_handle(struct lws *websocket_instance) noexcept;

        /**
         * @brief Access mutable reference to TLS credentials.
         * @returns Reference to TLS credentials manager.
         */
        [[nodiscard]] TransportLayerSecurityCertificate &tls_credentials() noexcept;

        /**
         * @brief Static callback dispatcher registered with libwebsockets protocol definitions.
         * @param websocket_instance Connection instance pointer.
         * @param callback_reason Reason code for the callback invocation.
         * @param user_data Per-session user data pointer.
         * @param inbound_buffer Inbound payload buffer pointer.
         * @param buffer_length Byte length of the inbound payload buffer.
         * @returns 0 on success, or non-zero to terminate connection.
         */
        static int lws_callback(struct lws *websocket_instance, enum lws_callback_reasons callback_reason, void *user_data, void *inbound_buffer, std::size_t const buffer_length);

        /**
         * @brief Internal member event handler for libwebsockets callback dispatch.
         * @param websocket_instance Connection instance pointer.
         * @param callback_reason Reason code for the callback invocation.
         * @param user_data Per-session user data pointer.
         * @param inbound_buffer Inbound payload buffer pointer.
         * @param buffer_length Byte length of the inbound payload buffer.
         * @returns 0 on success, or non-zero to terminate connection.
         */
        int handle_lws_event(struct lws *websocket_instance, enum lws_callback_reasons callback_reason, void *user_data, void *inbound_buffer, std::size_t const buffer_length);

    private:
        /**
         * @brief Pointer to the libwebsockets context managing kernel polling loops.
         */
        struct lws_context *m_websocket_context;

        /**
         * @brief Pointer to the OpenSSL server context for certificate management.
         */
        SSL_CTX *m_server_ssl_context;

        /**
         * @brief Transport Layer Security certificate credentials manager.
         */
        TransportLayerSecurityCertificate m_tls_credentials;

        /**
         * @brief Pointer to the network event listener receiving socket callbacks.
         */
        NetworkEventListener *m_event_listener;

        /**
         * @brief List of stream instances paused under receive flow control backpressure.
         */
        std::vector<struct lws *> m_flow_control_paused_streams;

        /**
         * @brief Mutex protecting access to the flow control paused streams list.
         */
        mutable concurrency::Mutex m_paused_streams_mutex;

        /**
         * @brief Set of active libwebsockets connection handles.
         */
        std::unordered_set<struct lws *> m_active_handles;

        /**
         * @brief Mutex protecting access to active connection handles.
         */
        mutable concurrency::Mutex m_active_handles_mutex;

        /**
         * @brief Internal libwebsockets sorted microsecond list timer for bounded kernel polling.
         */
        lws_sorted_usec_list_t m_service_timeout_timer;
    };
} // namespace sss::communication
