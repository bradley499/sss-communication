#pragma once

#include "common/circular_fifo_queue.hpp"
#include "common/configuration.hpp"
#include "common/peer_endpoint.hpp"
#include "common/scheduled_event_manager.hpp"
#include "context/native_mesh_core.hpp"
#include "context/transport_services.hpp"
#include "mesh/inbound_message_receiver.hpp"
#include "mesh/mesh_engine.hpp"
#include "network/network_reactor.hpp"
#include "shared_memory/shared_memory_manager.hpp"
#include "shared_memory/shared_memory_signal_channel.hpp"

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
#include <thread>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Core communication orchestrator managing reactor engine, sockets, peer sessions, and arenas.
     */
    class CommunicationManager : public InboundMessageReceiver
    {
        friend class CommunicationTestAccess;

    private:
        /**
         * @brief Parsed configuration settings.
         */
        Configuration m_configuration;

        /**
         * @brief Shared memory IPC manager for local peer communications.
         */
        std::unique_ptr<SharedMemoryManager> m_shared_memory_manager;

        /**
         * @brief Local host Linux kernel boot identifier scoping same-host signaling channels.
         */
        NodeIdentifier m_machine_boot_identifier;

        /**
         * @brief Abstract AF_UNIX datagram signaling channel for local shared memory notifications and acknowledgments.
         */
        std::unique_ptr<SharedMemorySignalChannel> m_shared_memory_signal_channel;

        /**
         * @brief Thread-safe synchronized adapter owning single-threaded MeshCore, private arena, and pooled descriptors.
         */
        NativeMeshCore m_mesh_core;

        /**
         * @brief Dedicated reactor managing libwebsockets event loop and socket streams.
         */
        NetworkReactor m_reactor;

        /**
         * @brief Shared context providing runtime resources to modular subsystems.
         */
        TransportServices m_transport_context;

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
         * @brief Staged outbound broadcast submitted from a non-leader caller thread.
         */
        struct PendingBroadcast
        {
            /**
             * @brief Topic subject string.
             */
            std::string subject;

            /**
             * @brief Copied payload bytes staged outside locks.
             */
            std::vector<uint8_t> payload;

            /**
             * @brief Transmission reliability mode.
             */
            ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};
        };

        /**
         * @brief Atomic monotonic clock offset in milliseconds for test simulation.
         */
        std::atomic<int64_t> m_simulated_clock_offset_milliseconds;

        /**
         * @brief Transient pointer directing inbound message delivery during direct synchronous polling.
         */
        std::optional<Message> *m_active_direct_message_output;

        /**
         * @brief Transient flag indicating whether direct poll staging transitions should be tracked.
         */
        bool m_active_track_poll_staging;

        /**
         * @brief Deliver a completed inbound message from MeshEngine into staging or backpressure queue.
         * @param inbound_message Completed public Message with payload storage lease.
         * @param stream_handle Transport stream handle on which completion occurred.
         */
        void on_inbound_message(Message &&inbound_message, core::TransportHandle const stream_handle) override;

        /**
         * @brief Check whether staging or backpressure queues can accept another completed message.
         * @returns True if staging queue or backpressure queue has available space.
         */
        [[nodiscard]] bool can_accept_inbound_message() const noexcept override;

        /**
         * @brief Mutex protecting cross-thread boundary queues and inbound message staging.
         */
        mutable std::mutex m_boundary_mutex;

        /**
         * @brief Mutex orchestrating thread-safe leader/follower polling passes.
         */
        std::mutex m_poll_mutex;

        /**
         * @brief Condition variable notifying waiting follower polling threads.
         */
        std::condition_variable_any m_poll_condition_variable;

        /**
         * @brief Flag indicating if an active leader thread is currently executing the reactor loop.
         */
        std::atomic<bool> m_is_poll_active;

        /**
         * @brief Thread identifier of the thread currently holding poll leadership.
         */
        std::atomic<std::thread::id> m_poll_leader_thread_identifier;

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
         * @brief Queue of pending outbound peer connect endpoints submitted across threads.
         */
        std::vector<PeerEndpoint> m_pending_connect_endpoints;

        /**
         * @brief Queue of pending peer disconnect transport handles submitted across threads.
         */
        std::vector<core::TransportHandle> m_pending_disconnect_instances;

        /**
         * @brief Queue of pending outbound broadcasts submitted while another thread holds poll leadership.
         */
        std::vector<PendingBroadcast> m_pending_broadcasts;

        /**
         * @brief Initialize scheduled background events.
         */
        void initialize_scheduled_events();

        /**
         * @brief Process queued pending peer connection, disconnection, and broadcast requests.
         */
        void process_pending_boundary_operations();

        /**
         * @brief Execute a single internal poll pass servicing reactor and mesh queues.
         * @param timeout_milliseconds Maximum duration in milliseconds to wait in the network reactor.
         * @returns True if a message was staged or processed.
         */
        bool execute_poll_pass(uint32_t const timeout_milliseconds = 0);

        /**
         * @brief Drain completed inbound messages into staging buffers under m_boundary_mutex.
         * @param direct_message_output Optional direct message slot populated first before staging.
         * @param track_poll_staging True to record whether a message was staged during the current poll pass.
         */
        void drain_inbound_to_staging(std::optional<Message> *direct_message_output = nullptr, bool const track_poll_staging = false);

        /**
         * @brief Check whether the caller currently holds poll leadership on this thread.
         * @returns True if calling thread is the active poll leader.
         */
        [[nodiscard]] bool is_poll_leader_thread() const noexcept;

        /**
         * @brief Release active leader polling state and notify waiting follower threads.
         * @param poll_lock Reference to the unique lock protecting polling leadership.
         */
        void release_leader_poll_state(std::unique_lock<std::mutex> &poll_lock) noexcept;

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
         * @brief Get binary node identifier bytes.
         * @returns Node identifier array.
         */
        [[nodiscard]] NodeIdentifier const &node_identifier_bytes() const noexcept;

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
         * @brief Get total messages received through shared memory.
         * @returns Count of messages received through shared memory.
         */
        [[nodiscard]] uint64_t total_shared_memory_messages_received() const noexcept;

        /**
         * @brief Get count of actively connected peers with completed handshakes.
         * @returns Connected peers count.
         */
        [[nodiscard]] std::size_t connected_peers_count() const noexcept;

        /**
         * @brief Get the current simulated steady clock time.
         * @returns Time point.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point now() const noexcept;
    };
} // namespace sss::communication
