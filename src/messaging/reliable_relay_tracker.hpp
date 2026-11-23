#pragma once

#include <sss/communication/communication.hpp>

#include "messaging/message_descriptor.hpp"
#include "transport/endpoint_identifier.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Pending reliable relay descriptor tracking unacknowledged peer transmissions.
     */
    struct MeshPendingReliableRelay
    {
        /**
         * @brief Ingress connection instance from which relay originated.
         */
        struct lws *source_websocket_instance{nullptr};

        /**
         * @brief Original source node identifier.
         */
        NodeIdentifier source_identifier{};

        /**
         * @brief Unique sequence number assigned by origin node.
         */
        uint64_t sequence_number{0};

        /**
         * @brief Topic subject string.
         */
        std::string subject{};

        /**
         * @brief Origin message timestamp in milliseconds.
         */
        int64_t origin_timestamp_milliseconds{0};

        /**
         * @brief Chunks comprising the frame to relay.
         */
        std::vector<std::shared_ptr<MessageDescriptor>> chunk_descriptors{};

        /**
         * @brief Downstream peer instances pending relay transmission.
         */
        std::vector<struct lws *> pending_peers{};

        /**
         * @brief Creation timestamp for timeout accounting.
         */
        std::chrono::steady_clock::time_point creation_time{};

        /**
         * @brief Whether writing to shared memory is still pending.
         */
        bool needs_shared_memory_write{false};

        /**
         * @brief Co-located shared memory peers awaiting relay write.
         */
        std::vector<NodeIdentifier> deferred_shared_memory_target_peers{};

        /**
         * @brief Cached payload storage for deferred shared memory write.
         */
        std::shared_ptr<std::vector<uint8_t>> deferred_payload_storage{nullptr};

        /**
         * @brief Ingress peer awaiting acknowledgment after downstream relay completes.
         */
        struct lws *deferred_acknowledgment_peer{nullptr};
    };

    /**
     * @brief Pending acknowledgment descriptor queued for retry upon backpressure.
     */
    struct MeshPendingAcknowledgment
    {
        /**
         * @brief Connection instance on which acknowledgment must be sent.
         */
        struct lws *websocket_instance{nullptr};

        /**
         * @brief Endpoint identifier on which acknowledgment must be sent.
         */
        EndpointIdentifier endpoint_identifier{EndpointIdentifier::INVALID};

        /**
         * @brief Sequence number to acknowledge.
         */
        uint64_t sequence_number{0};

        /**
         * @brief Origin node identifier.
         */
        NodeIdentifier origin_identifier{};

        /**
         * @brief Monotonic creation timestamp.
         */
        std::chrono::steady_clock::time_point timestamp{};
    };

    /**
     * @brief Tracker managing pending reliable relay transmissions and retry acknowledgments.
     */
    class ReliableRelayTracker
    {
    private:
        /**
         * @brief Vector of pending reliable relays awaiting downstream transmission.
         */
        std::vector<MeshPendingReliableRelay> m_pending_relays;

        /**
         * @brief Vector of pending acknowledgment descriptors queued for retry.
         */
        std::vector<MeshPendingAcknowledgment> m_pending_acknowledgments;

    public:
        /**
         * @brief Default constructor initializing empty relay and acknowledgment queues.
         */
        explicit ReliableRelayTracker();

        /**
         * @brief Destructor releasing tracking state.
         */
        ~ReliableRelayTracker() = default;

        ReliableRelayTracker(ReliableRelayTracker const &) = delete;
        ReliableRelayTracker &operator=(ReliableRelayTracker const &) = delete;

        /**
         * @brief Move constructor.
         */
        ReliableRelayTracker(ReliableRelayTracker &&) noexcept = default;
        ReliableRelayTracker &operator=(ReliableRelayTracker &&) noexcept = default;

        /**
         * @brief Access mutable collection of pending reliable relays.
         * @returns Reference to vector of pending reliable relays.
         */
        [[nodiscard]] std::vector<MeshPendingReliableRelay> &pending_relays() noexcept;

        /**
         * @brief Access immutable collection of pending reliable relays.
         * @returns Const reference to vector of pending reliable relays.
         */
        [[nodiscard]] std::vector<MeshPendingReliableRelay> const &pending_relays() const noexcept;

        /**
         * @brief Access mutable collection of pending acknowledgments.
         * @returns Reference to vector of pending acknowledgments.
         */
        [[nodiscard]] std::vector<MeshPendingAcknowledgment> &pending_acknowledgments() noexcept;

        /**
         * @brief Add a pending reliable relay to track.
         * @param relay Pending relay descriptor to store.
         */
        void add_relay(MeshPendingReliableRelay relay);

        /**
         * @brief Find pending relay matching source identifier and sequence number.
         * @param source_identifier Binary source node identifier.
         * @param sequence_number Sequence counter.
         * @returns Pointer to matching relay descriptor, or nullptr if not found.
         */
        [[nodiscard]] MeshPendingReliableRelay *find_relay(NodeIdentifier const &source_identifier, uint64_t sequence_number) noexcept;

        /**
         * @brief Record or update a pending reliable chunk awaiting peer availability under backpressure.
         * @param chunk_descriptor Chunk descriptor to record.
         * @param connection_websocket_instance Target peer connection instance.
         * @param creation_time Current monotonic timestamp.
         */
        void record_or_update_pending_chunk(std::shared_ptr<MessageDescriptor> const &chunk_descriptor, struct lws *connection_websocket_instance, std::chrono::steady_clock::time_point creation_time);

        /**
         * @brief Record a pending acknowledgment for delayed transmission if not already present.
         * @param websocket_instance Target connection instance.
         * @param sequence_number Sequence number to acknowledge.
         * @param origin_identifier Origin node identifier.
         * @param timestamp Monotonic creation timestamp.
         */
        void record_acknowledgment(struct lws *websocket_instance, uint64_t sequence_number, NodeIdentifier const &origin_identifier, std::chrono::steady_clock::time_point timestamp);

        /**
         * @brief Record a pending acknowledgment with endpoint identifier.
         * @param endpoint_identifier Target endpoint identifier.
         * @param sequence_number Sequence number to acknowledge.
         * @param origin_identifier Origin node identifier.
         * @param timestamp Monotonic creation timestamp.
         */
        void record_acknowledgment(EndpointIdentifier const endpoint_identifier, uint64_t sequence_number, NodeIdentifier const &origin_identifier, std::chrono::steady_clock::time_point timestamp);

        /**
         * @brief Drain all pending acknowledgments into an output vector.
         * @returns Vector containing drained pending acknowledgments.
         */
        [[nodiscard]] std::vector<MeshPendingAcknowledgment> pop_pending_acknowledgments();

        /**
         * @brief Purge all references to a disconnected connection instance.
         * @param websocket_instance Disconnected connection instance.
         * @param is_matching Predicate to test whether a connection instance matches target.
         * @param disconnected_identifier Disconnected remote node identifier, if any.
         */
        void purge_peer_references(struct lws *websocket_instance, std::function<bool(struct lws *)> const &is_matching, NodeIdentifier const &disconnected_identifier = NodeIdentifier{});

        /**
         * @brief Evict expired pending reliable relays that exceed the timeout duration.
         * @param current_time Reference monotonic timestamp.
         * @param timeout_milliseconds Maximum allowed pending duration in milliseconds.
         * @param on_expired_callback Callback invoked for each evicted relay.
         */
        void evict_expired_relays(std::chrono::steady_clock::time_point current_time, uint32_t timeout_milliseconds, std::function<void(MeshPendingReliableRelay &)> const &on_expired_callback);

        /**
         * @brief Remove a specific sequence dropped by a peer from pending relays.
         * @param source_identifier Origin node identifier.
         * @param sequence_number Sequence counter.
         * @param websocket_instance Peer connection that dropped the sequence.
         */
        void prune_dropped_sequence_peer(NodeIdentifier const &source_identifier, uint64_t const sequence_number, struct lws *websocket_instance);

        /**
         * @brief Get count of active pending reliable relays.
         * @returns Number of pending reliable relays.
         */
        [[nodiscard]] std::size_t relay_count() const noexcept;

        /**
         * @brief Get count of active pending acknowledgments.
         * @returns Number of pending acknowledgments.
         */
        [[nodiscard]] std::size_t acknowledgment_count() const noexcept;

        /**
         * @brief Clear all tracked pending relays and acknowledgments.
         */
        void clear() noexcept;
    };
} // namespace sss::communication
