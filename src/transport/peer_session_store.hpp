#pragma once

#include <sss/communication/communication.hpp>

#include "communication/peer_endpoint.hpp"
#include "communication/peer_limit.hpp"
#include "transport/endpoint_identifier.hpp"
#include "transport/peer_session.hpp"
#include "utility/concurrency.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Immutable description of a connected peer routing target.
     */
    struct PeerRoutingTarget
    {
        /**
         * @brief Strongly-typed endpoint identifier representing this target.
         */
        EndpointIdentifier endpoint_identifier{EndpointIdentifier::INVALID};

        /**
         * @brief Binary node identifier of the remote peer.
         */
        NodeIdentifier remote_identifier;

        /**
         * @brief Flag indicating whether the peer uses local shared memory.
         */
        bool is_local_shared_memory;

        /**
         * @brief Configured topic filter limits for this peer.
         */
        PeerLimit limit;

        /**
         * @brief Shared atomic counter tracking the peer outbound queue depth.
         */
        std::shared_ptr<std::atomic<uint32_t>> pending_count_tracker;

        /**
         * @brief Maximum number of pending frames permitted in the peer session queue.
         */
        std::size_t maximum_pending_frames{0};
    };

    /**
     * @brief Immutable snapshot of connected peers for lock-free routing.
     */
    struct PeerRoutingSnapshot
    {
        /**
         * @brief Collection of active connected peers eligible for routing.
         */
        std::vector<PeerRoutingTarget> connected_peers;
    };

    /**
     * @brief Thread-safe container managing active peer session objects and reconnect cooldown timestamps.
     */
    class PeerSessionStore
    {
    private:
        /**
         * @brief Recursive mutex protecting concurrent access to peer session collections.
         */
        mutable concurrency::RecursiveMutex m_mutex;

        /**
         * @brief Map storing unique pointers to active peer sessions indexed by libwebsockets instance.
         */
        std::unordered_map<struct lws *, std::unique_ptr<PeerSession>> m_sessions;

        /**
         * @brief Map storing monotonic timestamps of disconnected peer addresses for cooldown throttling.
         */
        std::map<std::string, std::chrono::steady_clock::time_point> m_reconnect_cooldowns;

        /**
         * @brief Shared pointer to current immutable routing snapshot.
         */
        std::shared_ptr<PeerRoutingSnapshot const> m_routing_snapshot;

        /**
         * @brief Monotonically increasing counter for allocating unique endpoint identifiers.
         */
        uint32_t m_next_endpoint_identifier;

        /**
         * @brief Map indexing active sessions by their assigned endpoint identifier.
         */
        std::unordered_map<EndpointIdentifier, struct lws *> m_endpoint_to_websocket_map;

        /**
         * @brief Callback invoked to request write readiness notifications on network reactor.
         */
        std::function<void(struct lws *)> m_write_notifier;

        /**
         * @brief Callback invoked to pause or resume ingress data streams on network reactor.
         */
        std::function<void(struct lws *, bool)> m_stream_pause_controller;

        /**
         * @brief Callback invoked to disconnect or reset child data streams on network reactor.
         */
        std::function<void(struct lws *)> m_stream_disconnect_controller;

    public:
        /**
         * @brief Default constructor initializing empty storage.
         */
        explicit PeerSessionStore();

        /**
         * @brief Destructor clearing all owned peer sessions.
         */
        ~PeerSessionStore() = default;

        PeerSessionStore(PeerSessionStore const &) = delete;
        PeerSessionStore &operator=(PeerSessionStore const &) = delete;
        PeerSessionStore(PeerSessionStore &&) noexcept = delete;
        PeerSessionStore &operator=(PeerSessionStore &&) noexcept = delete;

        /**
         * @brief Acquire reference to recursive mutex protecting session storage.
         * @returns Reference to recursive mutex.
         */
        [[nodiscard]] concurrency::RecursiveMutex &mutex() const noexcept;

        /**
         * @brief Find peer session pointer associated with target libwebsockets instance.
         * @param websocket_instance Pointer to libwebsockets connection instance.
         * @returns Pointer to PeerSession, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find(struct lws *websocket_instance) const noexcept;

        /**
         * @brief Find peer session pointer associated with target endpoint identifier.
         * @param endpoint_identifier Strongly-typed endpoint identifier.
         * @returns Pointer to PeerSession, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find(EndpointIdentifier const endpoint_identifier) const noexcept;

        /**
         * @brief Find peer session pointer associated with target endpoint identifier when mutex is held.
         * @param endpoint_identifier Strongly-typed endpoint identifier.
         * @returns Pointer to PeerSession, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find_locked(EndpointIdentifier const endpoint_identifier) const noexcept;

        /**
         * @brief Find peer session pointer associated with target instance when mutex is already held.
         * @param websocket_instance Pointer to libwebsockets connection instance.
         * @returns Pointer to PeerSession, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find_locked(struct lws *websocket_instance) const noexcept;

        /**
         * @brief Find peer session pointer matching remote endpoint address when mutex is already held.
         * @param peer_address Hostname and port string formatted as host:port.
         * @returns Pointer to PeerSession, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find_by_address_locked(std::string const &peer_address) const noexcept;

        /**
         * @brief Find peer session pointer matching remote identifier when mutex is already held.
         * @param node_identifier Const reference to unique binary node identifier.
         * @returns Pointer to PeerSession, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find_by_identifier_locked(NodeIdentifier const &node_identifier) const noexcept;

        /**
         * @brief Resolve peer session and parent session pointer from potential child stream instance.
         * @param websocket_instance Candidate child stream or session connection instance.
         * @param session_websocket_instance Output reference receiving primary session instance pointer.
         * @returns Pointer to resolved PeerSession, or nullptr if instance is unknown.
         */
        [[nodiscard]] PeerSession *resolve_session(struct lws *websocket_instance, struct lws *&session_websocket_instance) const noexcept;

        /**
         * @brief Resolve peer session when mutex is already held.
         * @param websocket_instance Candidate child stream or session connection instance.
         * @param session_websocket_instance Output reference receiving primary session instance pointer.
         * @returns Pointer to resolved PeerSession, or nullptr if instance is unknown.
         */
        [[nodiscard]] PeerSession *resolve_session_locked(struct lws *websocket_instance, struct lws *&session_websocket_instance) const noexcept;

        /**
         * @brief Insert a new peer session into storage under connection instance.
         * @param websocket_instance Pointer to libwebsockets connection instance.
         * @param session Unique pointer to new PeerSession object.
         * @returns Raw pointer to inserted PeerSession.
         */
        PeerSession *insert(struct lws *websocket_instance, std::unique_ptr<PeerSession> session);

        /**
         * @brief Insert a new peer session into storage when mutex is already held.
         * @param websocket_instance Pointer to libwebsockets connection instance.
         * @param session Unique pointer to new PeerSession object.
         * @returns Raw pointer to inserted PeerSession.
         */
        PeerSession *insert_locked(struct lws *websocket_instance, std::unique_ptr<PeerSession> session);

        /**
         * @brief Set callback for requesting write readiness notifications on active sessions.
         * @param notifier Callback accepting WebSocket instance pointer.
         */
        void set_write_notifier(std::function<void(struct lws *)> notifier) noexcept;

        /**
         * @brief Set callback for controlling ingress stream pause state on active sessions.
         * @param controller Callback accepting WebSocket instance pointer and paused state flag.
         */
        void set_stream_pause_controller(std::function<void(struct lws *, bool)> controller) noexcept;

        /**
         * @brief Set callback for disconnecting child data streams on active sessions.
         * @param disconnect_controller Callback accepting WebSocket instance pointer.
         */
        void set_stream_disconnect_controller(std::function<void(struct lws *)> disconnect_controller) noexcept;

        /**
         * @brief Erase peer session associated with connection instance.
         * @param websocket_instance Pointer to connection instance to erase.
         * @returns True if session was found and removed, false otherwise.
         */
        bool erase(struct lws *websocket_instance);

        /**
         * @brief Erase peer session associated with connection instance when mutex is already held.
         * @param websocket_instance Pointer to connection instance to erase.
         * @returns True if session was found and removed, false otherwise.
         */
        bool erase_locked(struct lws *websocket_instance);

        /**
         * @brief Clear all stored peer sessions and reconnection cooldown timestamps.
         */
        void clear() noexcept;

        /**
         * @brief Clear all stored peer sessions and cooldowns when mutex is already held.
         */
        void clear_locked() noexcept;

        /**
         * @brief Check whether storage currently contains zero peer sessions.
         * @returns True if empty, false otherwise.
         */
        [[nodiscard]] bool empty() const noexcept;

        /**
         * @brief Check whether storage is empty when mutex is already held.
         * @returns True if empty, false otherwise.
         */
        [[nodiscard]] bool empty_locked() const noexcept;

        /**
         * @brief Get total count of stored peer sessions.
         * @returns Number of registered peer sessions.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Get total count of stored peer sessions when mutex is already held.
         * @returns Number of registered peer sessions.
         */
        [[nodiscard]] std::size_t size_locked() const noexcept;

        /**
         * @brief Count peer sessions that completed handshake negotiation successfully.
         * @returns Number of handshaked connected peers.
         */
        [[nodiscard]] std::size_t connected_peers_count() const noexcept;

        /**
         * @brief Count handshaked peer sessions when mutex is already held.
         * @returns Number of handshaked connected peers.
         */
        [[nodiscard]] std::size_t connected_peers_count_locked() const noexcept;

        /**
         * @brief Record reconnection cooldown timestamp for a disconnected peer address.
         * @param peer_address Hostname and port string of disconnected peer.
         * @param timestamp Monotonic clock timestamp when disconnection occurred.
         */
        void record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const timestamp);

        /**
         * @brief Record reconnection cooldown timestamp when mutex is already held.
         * @param peer_address Hostname and port string of disconnected peer.
         * @param timestamp Monotonic clock timestamp when disconnection occurred.
         */
        void record_reconnect_cooldown_locked(std::string const &peer_address, std::chrono::steady_clock::time_point const timestamp);

        /**
         * @brief Check if reconnect cooldown is active when mutex is already held.
         * @param peer_address Hostname and port string.
         * @param current_time Monotonic clock current timestamp.
         * @param cooldown_duration Minimum cooldown duration threshold.
         * @returns True if still in cooldown, false if eligible for reconnection.
         */
        [[nodiscard]] bool is_reconnect_cooldown_active_locked(std::string const &peer_address, std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const cooldown_duration) const noexcept;

        /**
         * @brief Clear reconnection cooldown timestamp when mutex is already held.
         * @param peer_address Hostname and port string.
         */
        void clear_reconnect_cooldown_locked(std::string const &peer_address);

        /**
         * @brief Access internal map storing peer sessions.
         * @returns Const reference to internal session map.
         */
        [[nodiscard]] std::unordered_map<struct lws *, std::unique_ptr<PeerSession>> const &sessions() const noexcept;

        /**
         * @brief Rebuild and publish an updated immutable routing snapshot.
         */
        void update_snapshot();

        /**
         * @brief Rebuild and publish an updated immutable routing snapshot when mutex is already held.
         */
        void update_snapshot_locked();

        /**
         * @brief Acquire the current immutable routing snapshot.
         * @returns Shared pointer to immutable PeerRoutingSnapshot.
         */
        [[nodiscard]] std::shared_ptr<PeerRoutingSnapshot const> routing_snapshot() const noexcept;

        /**
         * @brief Callback function type for resolving parent WebTransport session handles.
         */
        using ParentSessionResolver = std::function<struct lws *(struct lws *)>;

        /**
         * @brief Set resolver callback for parent WebTransport session handles.
         * @param resolver Callback returning parent session connection instance.
         */
        void set_parent_session_resolver(ParentSessionResolver resolver) noexcept;

    private:
        /**
         * @brief Resolver callback providing the parent WebTransport session handle for child stream handles.
         */
        ParentSessionResolver m_parent_session_resolver;
    };
} // namespace sss::communication
