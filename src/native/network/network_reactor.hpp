#pragma once

#include "common/peer_endpoint.hpp"
#include "core_types.hpp"
#include "network/network_event_listener.hpp"
#include "network/transport_layer_security_certificate.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <libwebsockets.h>

struct lws_context;
struct ssl_ctx_st;
typedef struct ssl_ctx_st SSL_CTX;

namespace sss::communication
{
    /**
     * @brief Network input/output reactor managing libwebsockets contexts and monotonic opaque transport handles.
     */
    class NetworkReactor
    {
    public:
        /**
         * @brief Default constructor using 14-day in-memory self-signed TLS credentials.
         */
        explicit NetworkReactor();

        /**
         * @brief Construct reactor with optional external PEM certificate chain and private key paths.
         * @param certificate_path Filesystem path to PEM leaf or chain certificate (empty uses self-signed fallback).
         * @param private_key_path Filesystem path to PEM private key (empty uses self-signed fallback).
         * @throws std::runtime_error If external certificate paths are provided but invalid.
         */
        explicit NetworkReactor(std::filesystem::path const &certificate_path, std::filesystem::path const &private_key_path);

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
         * @param listen_port UDP/QUIC port to bind.
         * @param buffer_size_bytes Internal protocol buffer size in bytes.
         * @param listen_address Host network address or interface to bind for QUIC.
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
         * @returns Monotonic transport handle of the initiated connection, or core::TransportHandle::INVALID on failure.
         * @throws std::runtime_error If client connection initialization fails.
         */
        [[nodiscard]] core::TransportHandle connect(std::string const &host_address, uint16_t const port_number);

        /**
         * @brief Close and tear down an active network connection or stream.
         * @param transport_handle Opaque transport handle of the connection or stream.
         */
        void disconnect(core::TransportHandle const transport_handle);

        /**
         * @brief Request a writable callback on the specified connection or stream handle.
         * @param transport_handle Opaque transport handle.
         */
        void request_write(core::TransportHandle const transport_handle) noexcept;

        /**
         * @brief Transmit raw binary wire data on a connection or stream.
         * @param transport_handle Opaque transport handle of the destination.
         * @param data_buffer Pointer to the byte buffer to transmit.
         * @param length Number of bytes to transmit.
         * @param is_terminal Flag indicating if this is the final transmission ending the stream.
         * @returns Number of bytes written, or negative error code.
         */
        int write_wire_data(core::TransportHandle const transport_handle, uint8_t const *data_buffer, std::size_t const length, bool const is_terminal = false);

        /**
         * @brief Create a unidirectional outbound WebTransport stream on an active session.
         * @param session_handle Opaque transport handle of the parent WebTransport session.
         * @returns Monotonic transport handle of the created stream, or core::TransportHandle::INVALID on failure.
         */
        [[nodiscard]] core::TransportHandle create_unidirectional_stream(core::TransportHandle const session_handle);

        /**
         * @brief Resolve the parent WebTransport session handle for a child stream handle.
         * @param stream_handle Opaque transport handle of the child stream or session.
         * @returns Parent session handle, or core::TransportHandle::INVALID if none exists.
         */
        [[nodiscard]] core::TransportHandle parent_session_handle(core::TransportHandle const stream_handle) const noexcept;

        /**
         * @brief Query available QUIC transmit flow-control credit for a stream or connection.
         * @param transport_handle Opaque transport handle.
         * @returns Available transmit credit in bytes, or negative error code if inactive.
         */
        [[nodiscard]] int stream_tx_credit(core::TransportHandle const transport_handle) const noexcept;

        /**
         * @brief Retrieve the remote peer IP address string for an active transport handle.
         * @param transport_handle Opaque transport handle.
         * @returns Peer IP address string, or empty string if unavailable.
         */
        [[nodiscard]] std::string peer_address_string(core::TransportHandle const transport_handle) const;

        /**
         * @brief Arm a handshake timeout on an active transport handle.
         * @param transport_handle Opaque transport handle.
         * @param timeout_seconds Timeout duration in seconds.
         */
        void set_handshake_timeout(core::TransportHandle const transport_handle, int const timeout_seconds) noexcept;

        /**
         * @brief Clear any pending protocol timeout on an active transport handle.
         * @param transport_handle Opaque transport handle.
         */
        void clear_timeout(core::TransportHandle const transport_handle) noexcept;

        /**
         * @brief Pause an ingress stream using receive window flow control.
         * @param stream_handle Opaque transport handle of the ingress stream.
         */
        void pause_stream(core::TransportHandle const stream_handle) noexcept;

        /**
         * @brief Resume a paused ingress stream using receive window flow control.
         * @param stream_handle Opaque transport handle of the ingress stream.
         */
        void resume_stream(core::TransportHandle const stream_handle) noexcept;

        /**
         * @brief Check whether a stream is currently paused under flow control.
         * @param stream_handle Opaque transport handle of the ingress stream.
         * @returns True if the stream is currently paused.
         */
        [[nodiscard]] bool is_stream_paused(core::TransportHandle const stream_handle) const noexcept;

        /**
         * @brief Retrieve copy of currently paused stream handles.
         * @returns Vector of paused stream handles.
         */
        [[nodiscard]] std::vector<core::TransportHandle> paused_streams() const noexcept;

        /**
         * @brief Check whether certificate rotation or file-backed reload is needed and shut down if a CA-signed certificate expired.
         * @param current_time Time point to evaluate against certificate creation time.
         * @returns True if TLS credentials remain valid and active, false if expired and reactor was shut down.
         */
        [[nodiscard]] bool rotate_tls_certificate_if_needed(std::chrono::steady_clock::time_point const current_time);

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
         * @brief Check whether a transport handle maps to a currently active libwebsockets instance.
         * @param transport_handle Opaque transport handle to check.
         * @returns True if valid active handle, false otherwise.
         */
        [[nodiscard]] bool is_active_handle(core::TransportHandle const transport_handle) const noexcept;

        /**
         * @brief Access mutable reference to TLS credentials.
         * @returns Reference to TLS credentials manager.
         */
        [[nodiscard]] TransportLayerSecurityCertificate &tls_credentials() noexcept;

        /**
         * @brief Access constant reference to TLS credentials.
         * @returns Constant reference to TLS credentials manager.
         */
        [[nodiscard]] TransportLayerSecurityCertificate const &tls_credentials() const noexcept;

        /**
         * @brief Query the SHA-256 fingerprint of the certificate currently loaded into SSL_CTX.
         * @returns Active SHA-256 fingerprint, or std::nullopt if no certificate is loaded.
         */
        [[nodiscard]] std::optional<CertificateSha256Hash> current_certificate_hash() const;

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
         * @brief Static callback dispatcher for adopted raw shared memory signal descriptors.
         * @param websocket_instance Adopted raw descriptor instance pointer.
         * @param callback_reason Reason code for the callback invocation.
         * @param user_data Per-session user data pointer.
         * @param inbound_buffer Inbound payload buffer pointer.
         * @param buffer_length Byte length of the inbound payload buffer.
         * @returns 0 on success.
         */
        static int raw_signal_lws_callback(struct lws *websocket_instance, enum lws_callback_reasons callback_reason, void *user_data, void *inbound_buffer, std::size_t const buffer_length);

        /**
         * @brief Register an OS file descriptor with the reactor event loop by duplicating and adopting it.
         * @param file_descriptor Pollable OS file descriptor to monitor for readability.
         * @param on_readable_callback Callback invoked when the descriptor becomes readable.
         * @returns True if the descriptor was duplicated and adopted into the reactor, false otherwise.
         */
        [[nodiscard]] bool register_raw_file_descriptor(int const file_descriptor, std::function<void()> on_readable_callback);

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
         * @brief Look up or allocate a monotonic transport handle for a live libwebsockets instance.
         * @param websocket_instance Live libwebsockets connection or stream pointer.
         * @returns Monotonic transport handle, or core::TransportHandle::INVALID if pointer is null.
         */
        [[nodiscard]] core::TransportHandle ensure_transport_handle(struct lws *websocket_instance);

        /**
         * @brief Look up the monotonic transport handle for a libwebsockets instance without allocating.
         * @param websocket_instance Candidate libwebsockets pointer.
         * @returns Existing transport handle, or core::TransportHandle::INVALID if not registered.
         */
        [[nodiscard]] core::TransportHandle lookup_handle(struct lws *websocket_instance) const noexcept;

        /**
         * @brief Look up the live libwebsockets pointer bound to an opaque transport handle.
         * @param transport_handle Opaque transport handle.
         * @returns Live libwebsockets pointer, or nullptr if handle is invalid or closed.
         */
        [[nodiscard]] struct lws *lookup_lws(core::TransportHandle const transport_handle) const noexcept;

        /**
         * @brief Unregister a libwebsockets instance and remove any flow-control pause state.
         * @param websocket_instance Closed libwebsockets pointer.
         * @returns Released transport handle, or core::TransportHandle::INVALID if not registered.
         */
        [[nodiscard]] core::TransportHandle release_transport_handle(struct lws *websocket_instance) noexcept;

        /**
         * @brief Cancel any idle keepalive timeout attached to the QUIC UDP listener socket.
         */
        void clear_listener_timeout() noexcept;

        /**
         * @brief Reset tracked in-flight bytes when libwebsockets initializes a QUIC connection congestion state.
         * @param network_websocket_instance Connection instance pointer.
         */
        void on_quic_connection_initialized(struct lws *network_websocket_instance);

        /**
         * @brief Record newly transmitted QUIC wire bytes for a connection and clear the current blocked flag.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_sent Number of wire bytes transmitted.
         */
        void on_quic_bytes_sent(struct lws *network_websocket_instance, std::size_t const bytes_sent);

        /**
         * @brief Subtract acknowledged QUIC wire bytes and wake any handles deferred at the congestion floor.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_acknowledged Number of wire bytes acknowledged by the peer.
         */
        void on_quic_bytes_acknowledged(struct lws *network_websocket_instance, std::size_t const bytes_acknowledged);

        /**
         * @brief Subtract lost QUIC wire bytes from tracked in-flight bytes for a connection.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_lost Number of wire bytes declared lost.
         */
        void on_quic_bytes_lost(struct lws *network_websocket_instance, std::size_t const bytes_lost) noexcept;

        /**
         * @brief Subtract discarded QUIC wire bytes from tracked in-flight bytes and increment the consecutive discard count.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_discarded Number of wire bytes discarded by a probe timeout sweep.
         * @returns Updated consecutive unacknowledged discard count for the connection, or zero when no bytes were discarded.
         */
        [[nodiscard]] std::size_t on_quic_bytes_discarded(struct lws *network_websocket_instance, std::size_t const bytes_discarded) noexcept;

        /**
         * @brief Update whether libwebsockets blocked transmission during the active poll pass.
         * @param is_blocked True when congestion control or pacing blocked sending.
         */
        void on_quic_transmit_blocked_state(bool const is_blocked) noexcept;

        /**
         * @brief Re-arm writable callbacks for all handles deferred at the QUIC congestion floor.
         */
        void wake_congestion_deferred_handles() noexcept;

        /**
         * @brief Check whether any QUIC connection currently tracks unacknowledged bytes in flight.
         * @returns True if at least one connection has bytes in flight, false otherwise.
         */
        [[nodiscard]] bool has_quic_bytes_in_flight() const noexcept;

        /**
         * @brief Static congestion control initialization callback registered with libwebsockets.
         * @param network_websocket_instance Connection instance pointer.
         */
        static void quic_congestion_init(struct lws *network_websocket_instance);

        /**
         * @brief Static congestion control transmit callback registered with libwebsockets.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_sent Number of wire bytes transmitted.
         */
        static void quic_congestion_on_sent(struct lws *network_websocket_instance, std::size_t const bytes_sent);

        /**
         * @brief Static congestion control acknowledgment callback registered with libwebsockets.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_acknowledged Number of wire bytes acknowledged by the peer.
         * @param round_trip_time Measured round-trip time in microseconds.
         */
        static void quic_congestion_on_acknowledgment(struct lws *network_websocket_instance, std::size_t const bytes_acknowledged, lws_usec_t const round_trip_time);

        /**
         * @brief Static congestion control packet-loss callback registered with libwebsockets.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_lost Number of wire bytes declared lost.
         */
        static void quic_congestion_on_loss(struct lws *network_websocket_instance, std::size_t const bytes_lost);

        /**
         * @brief Static congestion control discard callback registered with libwebsockets.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_discarded Number of wire bytes discarded by a probe timeout sweep.
         */
        static void quic_congestion_on_discard(struct lws *network_websocket_instance, std::size_t const bytes_discarded);

        /**
         * @brief Static congestion control send-permission callback registered with libwebsockets.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_to_send Candidate packet size in bytes.
         * @returns Non-zero if transmission is permitted, zero otherwise.
         */
        static int quic_congestion_can_send(struct lws *network_websocket_instance, std::size_t const bytes_to_send);

        /**
         * @brief Static congestion control pacing-delay callback registered with libwebsockets.
         * @param network_websocket_instance Connection instance pointer.
         * @param bytes_to_send Candidate packet size in bytes.
         * @returns Required pacing delay in microseconds before sending.
         */
        static lws_usec_t quic_congestion_get_pacing_delay(struct lws *network_websocket_instance, std::size_t const bytes_to_send);

        /**
         * @brief Pointer to the libwebsockets context managing kernel polling loops.
         */
        struct lws_context *m_websocket_context;

        /**
         * @brief Pointer to the QUIC mesh vhost hosting active listeners and adopted descriptors.
         */
        struct lws_vhost *m_mesh_vhost;

        /**
         * @brief Pointer to the QUIC UDP listener socket that must remain open when peer sessions close.
         */
        struct lws *m_quic_listener;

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
         * @brief Monotonically increasing counter allocating unique transport handles.
         */
        uint64_t m_next_transport_handle;

        /**
         * @brief Private mapping from monotonic transport handles to live libwebsockets pointers.
         */
        std::unordered_map<core::TransportHandle, struct lws *> m_handle_to_lws;

        /**
         * @brief Private reverse mapping from live libwebsockets pointers to monotonic transport handles.
         */
        std::unordered_map<struct lws *, core::TransportHandle> m_lws_to_handle;

        /**
         * @brief List of stream handles paused under receive flow control backpressure.
         */
        std::vector<core::TransportHandle> m_flow_control_paused_streams;

        /**
         * @brief Internal libwebsockets sorted microsecond list timer for bounded kernel polling.
         */
        lws_sorted_usec_list_t m_service_timeout_timer;

        /**
         * @brief Registered readability callbacks for adopted raw file descriptors.
         */
        std::vector<std::unique_ptr<std::function<void()>>> m_raw_descriptor_callbacks;

        /**
         * @brief Remaining post-service poll passes to re-arm QUIC writable state for handles with queued wire data.
         */
        std::unordered_map<core::TransportHandle, std::size_t> m_pending_flush_passes;

        /**
         * @brief Live libwebsockets instances scheduled for disconnection whose pending callbacks must be suppressed.
         */
        std::unordered_set<struct lws *> m_disconnecting_instances;

        /**
         * @brief True while handle_lws_event is dispatching a writable callback on the reactor thread.
         */
        bool m_in_writable_callback;

        /**
         * @brief Tracked unacknowledged QUIC wire bytes in flight per network connection instance.
         */
        std::unordered_map<struct lws *, std::size_t> m_quic_bytes_in_flight;

        /**
         * @brief Consecutive unacknowledged probe timeout discards observed per network connection instance.
         */
        std::unordered_map<struct lws *, std::size_t> m_quic_consecutive_discards;

        /**
         * @brief Unidirectional stream handles deferred at the libwebsockets congestion floor until an acknowledgment arrives.
         */
        std::unordered_set<core::TransportHandle> m_congestion_deferred_handles;

        /**
         * @brief True when congestion control or pacing blocked QUIC transmission during the current poll pass.
         */
        bool m_current_pollout_blocked;

        /**
         * @brief Mutex protecting concurrent reads and updates of the currently loaded SSL_CTX certificate hash.
         */
        mutable std::mutex m_certificate_hash_mutex;

        /**
         * @brief SHA-256 fingerprint of the leaf certificate currently loaded into SSL_CTX.
         */
        std::optional<CertificateSha256Hash> m_current_certificate_hash;
    };
} // namespace sss::communication
