#pragma once

#include "communication/peer_endpoint.hpp"
#include "communication/shared_transport_context.hpp"
#include "messaging/inbound_message_pipeline.hpp"
#include "messaging/outbound_broadcast_pipeline.hpp"
#include "transport/mesh_session_manager.hpp"
#include "transport/network_event_listener.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

struct lws;

namespace sss::communication
{
    /**
     * @brief Orchestrator coordinating network events across session, inbound, and outbound pipelines.
     */
    class MeshEngine : public NetworkEventListener
    {
    public:
        friend class CommunicationTestAccess;

        /**
         * @brief Callback invoked when a fully assembled inbound message is ready.
         */
        using InboundMessageSink = std::function<void(Message, struct lws *)>;

        /**
         * @brief Callback invoked to check whether inbound backpressure queue has capacity for messages.
         */
        using InboundCapacityQuery = std::function<bool()>;

        /**
         * @brief Construct the mesh engine.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param message_sink Callback receiving completed inbound messages.
         * @param capacity_query Callback checking inbound queue capacity.
         */
        explicit MeshEngine(SharedTransportContext &context, NetworkReactor &reactor, InboundMessageSink message_sink, InboundCapacityQuery capacity_query = nullptr);

        /**
         * @brief Destructor releasing active sessions and buffers.
         */
        ~MeshEngine() override;

        MeshEngine(MeshEngine const &) = delete;
        MeshEngine &operator=(MeshEngine const &) = delete;
        MeshEngine(MeshEngine &&) noexcept = delete;
        MeshEngine &operator=(MeshEngine &&) noexcept = delete;

        /**
         * @brief Invoked when a network connection is established.
         * @param websocket_instance Pointer to the connection instance.
         */
        void on_connection_established(struct lws *websocket_instance) override;

        /**
         * @brief Invoked when a network connection is closed or destroyed.
         * @param websocket_instance Pointer to the connection instance.
         */
        void on_connection_destroyed(struct lws *websocket_instance) override;

        /**
         * @brief Invoked when raw wire data arrives on a connection.
         * @param websocket_instance Pointer to the connection instance.
         * @param data_buffer Pointer to the inbound data payload.
         * @param length Byte length of the inbound payload.
         */
        void on_wire_data_received(struct lws *websocket_instance, uint8_t const *data_buffer, std::size_t const length) override;

        /**
         * @brief Invoked when a network connection becomes ready to transmit outbound data.
         * @param websocket_instance Pointer to the writable connection instance.
         */
        void on_peer_writable(struct lws *websocket_instance) override;

        /**
         * @brief Broadcast a message across the mesh network.
         * @param subject Topic subject string.
         * @param payload Pointer to binary payload.
         * @param size Size of binary payload in bytes.
         * @param mode Reliability transmission mode.
         * @returns True if successfully queued for transmission.
         */
        bool broadcast(std::string const &subject, uint8_t const *payload, std::size_t size, ReliabilityMode mode);

        /**
         * @brief Service all pending outbound transmissions including acknowledgments, reliable relays, and queues.
         */
        void service_outbound_transmissions();

        /**
         * @brief Drain completed inbound messages to a consumer callback and resume streams when clear.
         * @param consumer Callback receiving assembled messages.
         * @param maximum_messages Maximum count of completed messages to assemble and drain.
         */
        void drain_inbound_messages(MessageDeliveryConsumer const &consumer, std::size_t const maximum_messages = std::numeric_limits<std::size_t>::max());

        /**
         * @brief Notify mesh engine that consumer inbound capacity has relaxed, checking and resuming paused streams.
         */
        void on_inbound_capacity_relaxed();

        /**
         * @brief Reclaim unreferenced sequence descriptors from central registry.
         * @param is_referenced Predicate determining if a sequence counter is actively referenced.
         */
        void reclaim_unreferenced_sequences(std::function<bool(uint64_t)> const &is_referenced);

        /**
         * @brief Evict stale and expired reassembly contexts and relays.
         * @param current_time Current monotonic timestamp.
         */
        void evict_stale_reassemblies(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Initiate a connection to a known peer endpoint.
         * @param peer_endpoint Destination peer endpoint descriptor.
         */
        void connect_to_peer(PeerEndpoint const &peer_endpoint);

        /**
         * @brief Disconnect and tear down a peer connection.
         * @param websocket_instance Pointer to the connection instance.
         */
        void disconnect_peer(struct lws *websocket_instance);

        /**
         * @brief Service periodic peer maintenance including handshakes and reconnect timers.
         * @param current_timestamp Monotonic timestamp of current maintenance pass.
         */
        void service_peer_maintenance(std::chrono::steady_clock::time_point const current_timestamp);

        /**
         * @brief Query count of currently active and verified peer connections.
         * @returns Connected peers count.
         */
        [[nodiscard]] std::size_t connected_peers_count() const noexcept;

        /**
         * @brief Query total count of shared memory messages received.
         * @returns Cumulative count of shared memory messages received.
         */
        [[nodiscard]] std::size_t total_shared_memory_messages_received() const noexcept;

        /**
         * @brief Access session manager component.
         * @returns Reference to session manager.
         */
        [[nodiscard]] MeshSessionManager &session_manager() noexcept;

        /**
         * @brief Access outbound broadcast pipeline component.
         * @returns Reference to outbound broadcast pipeline.
         */
        [[nodiscard]] OutboundBroadcastPipeline &outbound_pipeline() noexcept;

        /**
         * @brief Access outbound broadcast pipeline component (const overload).
         * @returns Const reference to outbound broadcast pipeline.
         */
        [[nodiscard]] OutboundBroadcastPipeline const &outbound_pipeline() const noexcept;

        /**
         * @brief Access inbound message pipeline component.
         * @returns Reference to inbound message pipeline.
         */
        [[nodiscard]] InboundMessagePipeline &inbound_pipeline() noexcept;

        /**
         * @brief Access inbound message pipeline component (const overload).
         * @returns Const reference to inbound message pipeline.
         */
        [[nodiscard]] InboundMessagePipeline const &inbound_pipeline() const noexcept;

    private:
        /**
         * @brief Attach drop callback to a peer session for shared memory lease acknowledgment.
         * @param session Pointer to target peer session.
         */
        void attach_session_drop_callback(PeerSession *session);

        /**
         * @brief Reference to the shared transport context.
         */
        SharedTransportContext &m_context;

        /**
         * @brief Reference to the network reactor.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Inbound message sink receiving completed messages.
         */
        InboundMessageSink m_message_sink;

        /**
         * @brief Shared pointer to the message descriptor pool.
         */
        std::shared_ptr<MessageDescriptorPool> m_descriptor_pool;

        /**
         * @brief Session manager controlling peer connection lifecycles.
         */
        MeshSessionManager m_session_manager;

        /**
         * @brief Outbound broadcast pipeline managing outbound messaging.
         */
        OutboundBroadcastPipeline m_outbound_pipeline;

        /**
         * @brief Inbound message pipeline processing wire frames and reassembly.
         */
        InboundMessagePipeline m_inbound_pipeline;
    };
} // namespace sss::communication
