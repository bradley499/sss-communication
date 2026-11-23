#pragma once

#include "communication/configuration.hpp"
#include "communication/peer_endpoint.hpp"
#include "communication/shared_transport_context.hpp"
#include "memory/circular_fifo_queue.hpp"
#include "memory/memory_arena.hpp"
#include "memory/shared_memory_manager.hpp"
#include "messaging/mesh_engine.hpp"
#include "transport/network_reactor.hpp"
#include "utility/concurrency.hpp"
#include "utility/scheduled_event_manager.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Core communication orchestrator managing reactor engine, sockets, peer sessions, and arenas.
     */
    class CommunicationManager
    {
        friend class CommunicationTestAccess;

    private:
        /**
         * @brief Parsed configuration settings.
         */
        Configuration m_configuration;

        /**
         * @brief Binary identifier of this local node.
         */
        NodeIdentifier m_node_identifier_bytes;

        /**
         * @brief Kernel boot identifier of the local machine host.
         */
        NodeIdentifier m_machine_boot_identifier;

        /**
         * @brief Shared memory IPC manager for local peer communications.
         */
        std::unique_ptr<SharedMemoryManager> m_shared_memory_manager;

        /**
         * @brief Preallocated static memory arena allocator.
         */
        MemoryArena m_arena;

        /**
         * @brief Shared context providing runtime resources to modular subsystems.
         */
        SharedTransportContext m_transport_context;

        /**
         * @brief Dedicated reactor managing libwebsockets event loop and socket streams.
         */
        NetworkReactor m_reactor;

        /**
         * @brief Dedicated mesh engine managing framing, slicing, reassembly, deduplication, and relaying.
         */
        MeshEngine m_mesh_engine;

        /**
         * @brief Staged inbound message ready for caller extraction.
         */
        std::optional<Message> m_staged_message;

        /**
         * @brief Secondary buffer holding un-staged completed messages when backpressured.
         */
        CircularFifoQueue<Message> m_backpressure_inbound_queue;

        /**
         * @brief Flag set if a message was staged during the current poll pass.
         */
        std::atomic<bool> m_staged_during_current_poll;

        /**
         * @brief Scheduled event manager for deadline-driven recurring and one-shot tasks.
         */
        utility::ScheduledEventManager m_scheduled_event_manager;

        /**
         * @brief Atomic monotonic clock offset in milliseconds for test simulation.
         */
        std::atomic<int64_t> m_simulated_clock_offset_milliseconds;

        /**
         * @brief Mutex protecting inbound staging message extraction.
         */
        mutable concurrency::Mutex m_staging_mutex;

        /**
         * @brief Mutex orchestrating thread-safe leader/follower polling passes.
         */
        concurrency::Mutex m_poll_mutex;

        /**
         * @brief Condition variable notifying waiting follower polling threads.
         */
        concurrency::ConditionVariable m_poll_condition_variable;

        /**
         * @brief Flag indicating if an active leader thread is currently executing the reactor loop.
         */
        std::atomic<bool> m_is_poll_active;

        /**
         * @brief Monotonically increasing generation counter for polling leadership rounds.
         */
        uint64_t m_poll_generation;

        /**
         * @brief Deadline timestamp for active leader polling loop pass.
         */
        std::chrono::steady_clock::time_point m_active_poll_deadline;

        /**
         * @brief Flag indicating if the communication manager is currently destroying.
         */
        std::atomic<bool> m_is_destroying;

        /**
         * @brief Mutex protecting pending peer connection and disconnection requests.
         */
        mutable concurrency::Mutex m_pending_peer_operations_mutex;

        /**
         * @brief Queue of pending outbound peer connect endpoints submitted across threads.
         */
        std::vector<PeerEndpoint> m_pending_connect_endpoints;

        /**
         * @brief Queue of pending peer disconnect instances submitted across threads.
         */
        std::vector<struct lws *> m_pending_disconnect_instances;

        /**
         * @brief Initialize scheduled background events.
         */
        void initialize_scheduled_events();

        /**
         * @brief Process queued pending peer connection and disconnection requests.
         */
        void process_pending_peer_operations();

        /**
         * @brief Execute a single internal poll pass servicing reactor and mesh queues.
         * @param timeout_milliseconds Maximum duration in milliseconds to wait in the network reactor.
         * @returns True if a message was staged or processed.
         */
        bool execute_poll_pass(uint32_t const timeout_milliseconds = 0);

        /**
         * @brief Release active leader polling state and notify waiting follower threads.
         * @param poll_lock Reference to the unique lock protecting polling leadership.
         */
        void release_leader_poll_state(std::unique_lock<concurrency::Mutex> &poll_lock) noexcept;

    public:
        /**
         * @brief Construct the CommunicationManager reactor instance from file path.
         * @param configuration_file_path Filesystem path to the YAML configuration file.
         */
        explicit CommunicationManager(std::filesystem::path const &configuration_file_path);

        /**
         * @brief Construct the CommunicationManager reactor instance from configuration object.
         * @param configuration Configuration object.
         */
        explicit CommunicationManager(Configuration configuration);

        /**
         * @brief Destroy the CommunicationManager reactor instance.
         */
        virtual ~CommunicationManager();

        CommunicationManager(CommunicationManager const &) = delete;
        CommunicationManager &operator=(CommunicationManager const &) = delete;

        /**
         * @brief Broadcast a payload to all connected peers.
         * @param subject Topic subject string view.
         * @param payload_data Binary payload data pointer.
         * @param payload_size Binary payload size in bytes.
         * @param reliability_mode Reliability mode.
         * @returns True if accepted, false otherwise.
         */
        bool broadcast(std::string_view const subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode);

        /**
         * @brief Convenience broadcast overload for std::vector payload.
         * @param subject Topic subject string view.
         * @param payload Binary payload vector.
         * @param reliability_mode Reliability mode.
         * @returns True if accepted, false otherwise.
         */
        bool broadcast(std::string_view const subject, std::vector<uint8_t> const &payload, ReliabilityMode const reliability_mode);

        /**
         * @brief Convenience broadcast overload for std::string_view payload.
         * @param subject Topic subject string view.
         * @param payload String payload view.
         * @param reliability_mode Reliability mode.
         * @returns True if accepted, false otherwise.
         */
        bool broadcast(std::string_view const subject, std::string_view const payload, ReliabilityMode const reliability_mode);

        /**
         * @brief Convenience broadcast overload for void const* payload.
         * @param subject Topic subject string view.
         * @param data Pointer to raw payload bytes.
         * @param size Size in bytes of payload data.
         * @param reliability_mode Reliability mode.
         * @returns True if accepted, false otherwise.
         */
        bool broadcast(std::string_view const subject, void const *data, std::size_t const size, ReliabilityMode const reliability_mode);

        /**
         * @brief Get total messages received through shared memory.
         * @returns Count of messages received through shared memory.
         */
        [[nodiscard]] uint64_t total_shared_memory_messages_received() const noexcept;

        /**
         * @brief Execute a single network reactor processing pass.
         * @param timeout_milliseconds Processing duration in milliseconds.
         * @returns True if a message was staged during this iteration, false otherwise.
         */
        bool process(uint32_t const timeout_milliseconds);

        /**
         * @brief Pop the currently staged inbound message if available.
         * @returns Optional containing message.
         */
        [[nodiscard]] std::optional<Message> pop_message();

        /**
         * @brief Connect to a remote peer.
         * @param peer_endpoint Peer endpoint structure containing hostname and port.
         */
        void connect_to_peer(PeerEndpoint const &peer_endpoint);

        /**
         * @brief Connect to a remote peer by formatted address string.
         * @param peer_address Peer address formatted as "hostname:port".
         */
        void connect_to_peer(std::string const &peer_address);

        /**
         * @brief Connect to a remote peer by formatted address C-string.
         * @param peer_address Peer address formatted as "hostname:port".
         */
        void connect_to_peer(char const *peer_address);

        /**
         * @brief Get count of actively connected peers with completed handshakes.
         * @returns Connected peers count.
         */
        [[nodiscard]] std::size_t connected_peers_count() const noexcept;

        /**
         * @brief Get binary node identifier bytes.
         * @returns Node identifier array.
         */
        [[nodiscard]] NodeIdentifier const &node_identifier_bytes() const noexcept;

    private:
        /**
         * @brief Get the current simulated steady clock time.
         * @returns Time point.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point now() const noexcept;
    };
} // namespace sss::communication
