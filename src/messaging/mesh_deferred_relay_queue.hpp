#pragma once

#include "communication/shared_transport_context.hpp"
#include "messaging/message_descriptor_pool.hpp"
#include "messaging/reliable_relay_tracker.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session_store.hpp"

#include <chrono>
#include <functional>
#include <memory>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Manages deferred reliable relay queues when downstream peers or shared memory buffers saturate.
     */
    class MeshDeferredRelayQueue
    {
    public:
        /**
         * @brief Callback invoked to service the outbound queue when a deferred descriptor is pushed.
         */
        using OutboundServiceCallback = std::function<void()>;

        /**
         * @brief Callback invoked to send an acknowledgment when a deferred relay successfully delivers.
         */
        using AcknowledgmentSender = std::function<void(struct lws *, uint64_t, NodeIdentifier const &)>;

        /**
         * @brief Callback invoked to create a shared memory descriptor for deferred payloads.
         */
        using SharedMemoryDescriptorFactory = std::function<std::shared_ptr<MessageDescriptor>(uint64_t, uint64_t, std::size_t, std::string const &, int64_t, NodeIdentifier const &)>;

        /**
         * @brief Construct the deferred relay queue coordinator.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param session_store Reference to peer session store.
         * @param descriptor_pool Shared pointer to message descriptor pool.
         * @param outbound_queue Reference to outbound queue.
         * @param relay_tracker Reference to reliable relay tracker.
         * @param service_outbound_queue_callback Callback to service the outbound queue.
         * @param acknowledgment_sender Callback to dispatch acknowledgments.
         * @param descriptor_factory Callback to create shared memory descriptors.
         */
        explicit MeshDeferredRelayQueue(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &outbound_queue, ReliableRelayTracker &relay_tracker, OutboundServiceCallback service_outbound_queue_callback, AcknowledgmentSender acknowledgment_sender, SharedMemoryDescriptorFactory descriptor_factory);

        /**
         * @brief Destructor.
         */
        ~MeshDeferredRelayQueue() = default;

        MeshDeferredRelayQueue(MeshDeferredRelayQueue const &) = delete;
        MeshDeferredRelayQueue &operator=(MeshDeferredRelayQueue const &) = delete;
        MeshDeferredRelayQueue(MeshDeferredRelayQueue &&) noexcept = delete;
        MeshDeferredRelayQueue &operator=(MeshDeferredRelayQueue &&) noexcept = delete;

        /**
         * @brief Drain pending reliable relays and retransmit chunks to unblocked peers.
         */
        void drain();

        /**
         * @brief Evict expired pending reliable relays that exceeded timeout threshold.
         * @param current_time Reference monotonic timestamp point.
         */
        void evict_stale(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Process a deferred shared memory payload write for a reliable relay.
         * @param relay Reference to pending reliable relay descriptor.
         */
        void process_deferred_shared_memory_relay(MeshPendingReliableRelay &relay);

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
         * @brief Reference to the outbound message queue.
         */
        MultiProducerMultiConsumerQueue<std::shared_ptr<MessageDescriptor>> &m_outbound_queue;

        /**
         * @brief Reference to the reliable relay tracker.
         */
        ReliableRelayTracker &m_relay_tracker;

        /**
         * @brief Callback invoked to service the outbound queue.
         */
        OutboundServiceCallback m_service_outbound_queue_callback;

        /**
         * @brief Callback invoked to dispatch acknowledgments.
         */
        AcknowledgmentSender m_acknowledgment_sender;

        /**
         * @brief Callback invoked to construct shared memory descriptors.
         */
        SharedMemoryDescriptorFactory m_descriptor_factory;
    };
} // namespace sss::communication
