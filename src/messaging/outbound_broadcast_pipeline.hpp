#pragma once

#include <sss/communication/communication.hpp>

#include "communication/shared_transport_context.hpp"
#include "memory/multi_producer_multi_consumer_queue.hpp"
#include "messaging/central_registry.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/message_descriptor.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/outbound_wire_transmitter.hpp"
#include "messaging/reassembly_manager.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"
#include "transport/peer_session_store.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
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
     * @brief Pipeline managing outbound message slicing, ring buffer queuing, and split-horizon relay routing.
     */
    class OutboundBroadcastPipeline
    {
    public:
        friend class CommunicationTestAccess;
        /**
         * @brief Structure recording a sequence number and its topic subject string.
         */
        struct SequenceSubjectEntry
        {
            /**
             * @brief Logical sequence number.
             */
            uint64_t sequence_number = 0;

            /**
             * @brief Topic subject string.
             */
            std::string subject;
        };

        /**
         * @brief Callback invoked when a fully assembled inbound message is ready.
         */
        using InboundMessageSink = std::function<void(Message, struct lws *)>;

        /**
         * @brief Callback invoked to destroy or terminate a connection violating limits.
         */
        using ConnectionDestroyCallback = std::function<void(struct lws *)>;

        /**
         * @brief Callback invoked to trigger retry of pending acknowledgments.
         */
        using RetryAcknowledgmentsCallback = std::function<void()>;

        /**
         * @brief Construct the outbound broadcast pipeline.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param session_store Reference to peer session store.
         * @param descriptor_pool Shared pointer to message descriptor pool.
         * @param message_sink Callback receiving completed inbound messages.
         * @param connection_destroy_callback Callback to destroy connections violating limits.
         * @param retry_acknowledgments_callback Callback to retry pending acknowledgments.
         */
        explicit OutboundBroadcastPipeline(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> descriptor_pool, InboundMessageSink message_sink, ConnectionDestroyCallback connection_destroy_callback, RetryAcknowledgmentsCallback retry_acknowledgments_callback);

        /**
         * @brief Destructor.
         */
        ~OutboundBroadcastPipeline() = default;

        OutboundBroadcastPipeline(OutboundBroadcastPipeline const &) = delete;
        OutboundBroadcastPipeline &operator=(OutboundBroadcastPipeline const &) = delete;
        OutboundBroadcastPipeline(OutboundBroadcastPipeline &&) noexcept = delete;
        OutboundBroadcastPipeline &operator=(OutboundBroadcastPipeline &&) noexcept = delete;

        /**
         * @brief Broadcast a message across the mesh network.
         * @param subject Topic subject string.
         * @param payload_data Pointer to binary payload.
         * @param payload_size Size of binary payload in bytes.
         * @param reliability_mode Reliability transmission mode.
         * @returns True if successfully queued for transmission.
         */
        bool broadcast(std::string const &subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode);

        /**
         * @brief Slice an outbound payload into message chunk descriptors.
         * @param subject Topic subject string view.
         * @param payload_data Pointer to raw payload bytes.
         * @param payload_size Length of payload in bytes.
         * @param reliability_mode Reliability transmission mode.
         * @param sequence_number Monotonic sequence number.
         * @returns Vector of shared pointers to message chunk descriptors.
         */
        [[nodiscard]] std::vector<std::shared_ptr<MessageDescriptor>> slice_message(std::string_view subject, uint8_t const *payload_data, std::size_t payload_size, ReliabilityMode reliability_mode, uint64_t sequence_number);

        /**
         * @brief Drain the outbound queue and push chunk descriptors to target peer queues.
         */
        void service_outbound_queue();

        /**
         * @brief Invoked when a network connection becomes ready to transmit outbound data.
         * @param websocket_instance Pointer to the writable connection instance.
         */
        void on_peer_writable(struct lws *websocket_instance);

        /**
         * @brief Rollback a partially queued broadcast sequence upon downstream saturation.
         * @param sequence_number Sequence number to roll back.
         * @param has_local_shared_memory_peers Whether shared memory peers were included.
         */
        void rollback_broadcast_sequence(uint64_t const sequence_number, bool const has_local_shared_memory_peers);

        /**
         * @brief Drain and retransmit pending reliable relays.
         */
        void drain_pending_reliable_relays();

        /**
         * @brief Evict expired relays in the tracker.
         * @param current_time Current monotonic timestamp.
         */
        void evict_stale_relays(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Lookup topic subject recorded for the given sequence number.
         * @param sequence_number Sequence counter to lookup.
         * @returns Optional containing subject string if found.
         */
        [[nodiscard]] std::optional<std::string> lookup_sequence_subject(uint64_t const sequence_number) const noexcept;

        /**
         * @brief Create shared memory descriptor for zero-copy local peer notification.
         * @param sequence_number Sequence number.
         * @param shared_memory_offset Byte offset into shared memory ring buffer.
         * @param payload_length Byte length of payload.
         * @param subject Topic subject string.
         * @param timestamp_milliseconds Unix timestamp in milliseconds.
         * @param source_identifier Originating node identifier (empty for local).
         * @param reliability_mode Transmission reliability mode.
         * @param filter Target peer delivery filter.
         * @returns Shared pointer to created descriptor, or nullptr.
         */
        std::shared_ptr<MessageDescriptor> create_shared_memory_descriptor(uint64_t const sequence_number, uint64_t const shared_memory_offset, std::size_t const payload_length, std::string const &subject, int64_t const timestamp_milliseconds, NodeIdentifier const &source_identifier = NodeIdentifier{}, ReliabilityMode const reliability_mode = ReliabilityMode::RELIABLE, MessageDescriptor::TargetFilter const filter = MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);

        /**
         * @brief Access CentralRegistry tracking active message sequences.
         * @returns Reference to central registry.
         */
        [[nodiscard]] CentralRegistry &central_registry() noexcept;

        /**
         * @brief Access internal MeshRelayRouter instance.
         * @returns Reference to mesh relay router.
         */
        [[nodiscard]] MeshRelayRouter &relay_router() noexcept;

        /**
         * @brief Access constant internal MeshRelayRouter instance.
         * @returns Constant reference to mesh relay router.
         */
        [[nodiscard]] MeshRelayRouter const &relay_router() const noexcept;

        /**
         * @brief Access outbound message queue.
         * @returns Reference to outbound queue ring buffer.
         */
        [[nodiscard]] MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue() noexcept;

        /**
         * @brief Access descriptor pool.
         * @returns Shared pointer to descriptor pool.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptorPool> const &descriptor_pool() const noexcept;

        /**
         * @brief Remove a specific sequence dropped by a peer from pending relays.
         * @param source_identifier Origin node identifier.
         * @param sequence_number Sequence counter.
         * @param websocket_instance Peer connection that dropped the sequence.
         */
        void prune_dropped_sequence_peer(NodeIdentifier const &source_identifier, uint64_t const sequence_number, struct lws *websocket_instance);

        /**
         * @brief Purge peer references from relay tracker when peer is disconnected.
         * @param websocket_instance Connection instance pointer.
         * @param is_matching Predicate checking connection pointer equality.
         * @param peer_identifier Node identifier of disconnected peer.
         */
        void purge_peer_references(struct lws *websocket_instance, std::function<bool(struct lws *)> const &is_matching, NodeIdentifier const &peer_identifier);

    private:
        /**
         * @brief Reference to the shared transport context.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Reference to the network reactor.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Reference to the peer session store.
         */
        PeerSessionStore &m_session_store;

        /**
         * @brief Shared pointer to the message descriptor pool.
         */
        std::shared_ptr<MessageDescriptorPool> m_descriptor_pool;

        /**
         * @brief Ring buffer queue holding outbound message descriptors.
         */
        MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> m_outbound_queue;

        /**
         * @brief Central registry tracking outbound sequence chunks.
         */
        CentralRegistry m_central_registry;

        /**
         * @brief Atomic sequence counter allocating transmission numbers.
         */
        std::atomic<uint64_t> m_next_sequence_number;

        /**
         * @brief Mutex synchronizing sequence subject ring operations.
         */
        mutable concurrency::Mutex m_sequence_subject_ring_mutex;

        /**
         * @brief Ring buffer mapping sequence numbers to broadcast subjects.
         */
        std::vector<SequenceSubjectEntry> m_sequence_subject_ring;

        /**
         * @brief Relay router forwarding mesh messages to connected peers.
         */
        MeshRelayRouter m_relay_router;

        /**
         * @brief Dedicated transmitter serializing chunks over socket and stream handles.
         */
        OutboundWireTransmitter m_wire_transmitter;

        /**
         * @brief Callback invoked to retry acknowledgments when writable.
         */
        RetryAcknowledgmentsCallback m_retry_acknowledgments_callback;

        /**
         * @brief Callback invoked to destroy connections on write failure.
         */
        ConnectionDestroyCallback m_connection_destroy_callback;
    };
} // namespace sss::communication
