#pragma once

#include "communication/shared_transport_context.hpp"
#include "messaging/mesh_ingress_dispatcher.hpp"
#include "messaging/mesh_relay_router.hpp"
#include "messaging/reassembly_manager.hpp"
#include "messaging/sequence_cache_table.hpp"
#include "transport/network_reactor.hpp"
#include "transport/peer_session_store.hpp"
#include "transport/stream_frame_decoder.hpp"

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
     * @brief Pipeline managing inbound wire frames, frame decoding, and sequence reassembly.
     */
    class InboundMessagePipeline
    {
    public:
        /**
         * @brief Callback invoked when a fully assembled inbound message is ready.
         */
        using InboundMessageSink = std::function<void(Message, struct lws *)>;

        /**
         * @brief Callback invoked to initiate peer handshake.
         */
        using HandshakeCallback = std::function<void(struct lws *)>;

        /**
         * @brief Callback invoked to destroy a connection violating safety policies.
         */
        using ConnectionDestroyCallback = std::function<void(struct lws *)>;

        /**
         * @brief Callback invoked to attach sequence drop notification to a peer session.
         */
        using DropCallbackAttachment = std::function<void(PeerSession *)>;

        /**
         * @brief Callback invoked to lookup sequence subject for continuation chunks.
         */
        using SubjectLookupCallback = std::function<std::optional<std::string>(uint64_t)>;

        /**
         * @brief Callback invoked to check whether inbound backpressure queue has capacity for messages.
         */
        using InboundCapacityQuery = std::function<bool()>;

        /**
         * @brief Construct the inbound message pipeline.
         * @param context Reference to shared transport context.
         * @param reactor Reference to network reactor.
         * @param session_store Reference to peer session store.
         * @param central_registry Reference to central outbound registry.
         * @param relay_router Reference to mesh relay router.
         * @param message_sink Inbound message sink receiving completed messages.
         * @param send_handshake_callback Callback sending handshake frames.
         * @param connection_destroy_callback Callback destroying violating connections.
         * @param drop_callback_attachment Callback attaching drop notifications.
         * @param subject_lookup_callback Callback looking up sequence subjects.
         * @param capacity_query Callback to check inbound message queue capacity.
         */
        explicit InboundMessagePipeline(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, CentralRegistry &central_registry, MeshRelayRouter &relay_router, InboundMessageSink message_sink, HandshakeCallback send_handshake_callback, ConnectionDestroyCallback connection_destroy_callback, DropCallbackAttachment drop_callback_attachment, SubjectLookupCallback subject_lookup_callback, InboundCapacityQuery capacity_query = nullptr);

        /**
         * @brief Destructor releasing active reassemblies.
         */
        ~InboundMessagePipeline();

        InboundMessagePipeline(InboundMessagePipeline const &) = delete;
        InboundMessagePipeline &operator=(InboundMessagePipeline const &) = delete;
        InboundMessagePipeline(InboundMessagePipeline &&) noexcept = delete;
        InboundMessagePipeline &operator=(InboundMessagePipeline &&) noexcept = delete;

        /**
         * @brief Evict stale and expired reassembly contexts.
         * @param current_time Current monotonic timestamp.
         */
        void evict_stale_reassemblies(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Resume ingress streams previously paused under flow control when memory relaxes.
         */
        void resume_flow_controlled_streams();

        /**
         * @brief Purge all reassembly contexts associated with a stream instance.
         * @param stream_instance Stream instance pointer.
         */
        void purge_stream(struct lws *stream_instance);

        /**
         * @brief Purge strict pending chunks matching an ingress connection matcher.
         * @param matcher Predicate matching ingress connection instance.
         */
        void purge_strict_pending_by_ingress_websocket(std::function<bool(struct lws *)> const &matcher);

        /**
         * @brief Access internal reassembly manager.
         * @returns Reference to reassembly manager.
         */
        [[nodiscard]] ReassemblyManager &reassembly_manager() noexcept;

        /**
         * @brief Access internal reassembly manager (const overload).
         * @returns Const reference to reassembly manager.
         */
        [[nodiscard]] ReassemblyManager const &reassembly_manager() const noexcept;

        /**
         * @brief Access internal saturation drop sequence cache.
         * @returns Reference to drop sequence cache.
         */
        [[nodiscard]] SequenceCacheTable &drop_sequence_cache() noexcept;

        /**
         * @brief Access internal deduplication sequence cache.
         * @returns Reference to deduplication sequence cache.
         */
        [[nodiscard]] SequenceCacheTable &deduplication_sequence_cache() noexcept;

        /**
         * @brief Access ingress dispatcher.
         * @returns Reference to ingress dispatcher.
         */
        [[nodiscard]] MeshIngressDispatcher &ingress_dispatcher() noexcept;

        /**
         * @brief Access ingress dispatcher (const overload).
         * @returns Const reference to ingress dispatcher.
         */
        [[nodiscard]] MeshIngressDispatcher const &ingress_dispatcher() const noexcept;

        /**
         * @brief Access internal stream frame decoder.
         * @returns Reference to stream frame decoder.
         */
        [[nodiscard]] StreamFrameDecoder &stream_frame_decoder() noexcept;

    private:
        /**
         * @brief Reference to the network reactor.
         */
        NetworkReactor &m_reactor;

        /**
         * @brief Decoder parsing stream chunks from wire frames.
         */
        StreamFrameDecoder m_stream_frame_decoder;

        /**
         * @brief Sequence cache tracking dropped sequences to suppress cascades.
         */
        SequenceCacheTable m_drop_sequence_cache;

        /**
         * @brief Cache identifying previously processed sequence numbers.
         */
        SequenceCacheTable m_deduplication_sequence_cache;

        /**
         * @brief Reassembly manager reconstructing incoming chunk sequences.
         */
        ReassemblyManager m_reassembly_manager;

        /**
         * @brief Reference to the mesh relay router.
         */
        MeshRelayRouter &m_relay_router;

        /**
         * @brief Ingress frame dispatcher routing raw wire payloads.
         */
        MeshIngressDispatcher m_ingress_dispatcher;
    };
} // namespace sss::communication
