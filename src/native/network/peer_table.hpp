#pragma once

#include "core_types.hpp"
#include "network/peer_session.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace sss::communication
{
    class NetworkReactor;

    /**
     * @brief Registry owning active PeerSession instances, endpoint identifiers, and reconnection cooldown timers.
     */
    class PeerTable
    {
    public:
        /**
         * @brief Construct an empty peer table wired to an optional non-owning reactor.
         * @param reactor Optional reactor pointer injected into inserted sessions.
         */
        explicit PeerTable(NetworkReactor *const reactor = nullptr) noexcept;

        /**
         * @brief Destructor releasing owned peer sessions.
         */
        ~PeerTable() = default;

        PeerTable(PeerTable const &) = delete;
        PeerTable &operator=(PeerTable const &) = delete;
        PeerTable(PeerTable &&) noexcept = delete;
        PeerTable &operator=(PeerTable &&) noexcept = delete;

        /**
         * @brief Bind or update the reactor pointer propagated to sessions.
         * @param reactor Non-owning reactor pointer.
         */
        void set_reactor(NetworkReactor *const reactor) noexcept;

        /**
         * @brief Lookup an active session by primary transport handle.
         * @param transport_handle Underlying primary transport handle.
         * @returns Pointer to matching session, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find(core::TransportHandle const transport_handle) const noexcept;

        /**
         * @brief Lookup an active session by endpoint identifier.
         * @param endpoint_identifier Strongly-typed endpoint identifier.
         * @returns Pointer to matching session, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find(core::EndpointIdentifier const endpoint_identifier) const noexcept;

        /**
         * @brief Lookup an active session by peer network address string.
         * @param peer_address Peer address string (host:port).
         * @returns Pointer to matching session, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find_by_address(std::string const &peer_address) const noexcept;

        /**
         * @brief Lookup an active session by remote peer binary node identifier.
         * @param node_identifier Remote peer binary node identifier.
         * @returns Pointer to matching session, or nullptr if not found.
         */
        [[nodiscard]] PeerSession *find_by_identifier(NodeIdentifier const &node_identifier) const noexcept;

        /**
         * @brief Resolve session owning a primary handle or child stream handle via local lanes or reactor parent lookup.
         * @param transport_handle Incoming connection or child stream transport handle.
         * @param session_transport_handle Output parameter set to the owning parent session handle.
         * @returns Pointer to owning session, or nullptr if unknown.
         */
        [[nodiscard]] PeerSession *resolve_session(core::TransportHandle const transport_handle, core::TransportHandle &session_transport_handle) const noexcept;

        /**
         * @brief Insert or replace an active session for the given primary transport handle.
         * @param transport_handle Primary transport handle key.
         * @param session Owned session instance to store.
         * @returns Raw non-owning pointer to inserted session, or nullptr on invalid inputs.
         */
        PeerSession *insert(core::TransportHandle const transport_handle, std::unique_ptr<PeerSession> session);

        /**
         * @brief Erase the session bound to a primary transport handle.
         * @param transport_handle Primary transport handle key to remove.
         * @returns True if an active session was removed, false otherwise.
         */
        bool erase(core::TransportHandle const transport_handle);

        /**
         * @brief Remove all active sessions and cooldown entries.
         */
        void clear() noexcept;

        /**
         * @brief Check whether no peer sessions are currently registered.
         * @returns True if empty.
         */
        [[nodiscard]] bool empty() const noexcept;

        /**
         * @brief Query total count of registered sessions (including pending handshakes).
         * @returns Registered session count.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Query atomic count of handshake-completed connected peer sessions.
         * @returns Completed peer session count.
         */
        [[nodiscard]] std::size_t connected_peers_count() const noexcept;

        /**
         * @brief Record a timestamp for reconnection cooldown tracking on peer_address.
         * @param peer_address Normalized host:port address string.
         * @param timestamp Monotonic timestamp of disconnect or failed dial attempt.
         */
        void record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const timestamp);

        /**
         * @brief Check whether cooldown_duration has elapsed since the last failure for peer_address.
         * @param peer_address Normalized host:port address string.
         * @param current_time Reference monotonic timestamp.
         * @param cooldown_duration Minimum backoff window duration.
         * @returns True if cooldown period is still active.
         */
        [[nodiscard]] bool is_reconnect_cooldown_active(std::string const &peer_address, std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const cooldown_duration) const noexcept;

        /**
         * @brief Remove any recorded reconnection cooldown for peer_address.
         * @param peer_address Normalized host:port address string.
         */
        void clear_reconnect_cooldown(std::string const &peer_address);

        /**
         * @brief Access read-only list of all active owned peer session pointers.
         * @returns Const reference to session vector.
         */
        [[nodiscard]] std::vector<std::unique_ptr<PeerSession>> const &sessions() const noexcept;

    private:
        /**
         * @brief Active peer sessions keyed implicitly by linear scan over small mesh cardinalities.
         */
        std::vector<std::unique_ptr<PeerSession>> m_sessions;

        /**
         * @brief Atomic count of handshake-completed sessions maintained automatically by PeerSession transitions.
         */
        std::atomic<std::size_t> m_connected_peers_count;

        /**
         * @brief Map of normalized peer addresses to last reconnect failure timestamps.
         */
        std::unordered_map<std::string, std::chrono::steady_clock::time_point> m_reconnect_cooldowns;

        /**
         * @brief Monotonic allocator counter for endpoint identifiers (zero and one are reserved).
         */
        uint64_t m_next_endpoint_identifier;

        /**
         * @brief Non-owning reactor pointer used to resolve parent handles and wired into inserted sessions.
         */
        NetworkReactor *m_reactor;
    };
} // namespace sss::communication
