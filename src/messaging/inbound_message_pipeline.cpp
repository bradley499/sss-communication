#include "messaging/inbound_message_pipeline.hpp"

#include <utility>
#include <vector>

namespace sss::communication
{
    InboundMessagePipeline::InboundMessagePipeline(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, CentralRegistry &central_registry, MeshRelayRouter &relay_router, InboundMessageSink message_sink, HandshakeCallback send_handshake_callback, ConnectionDestroyCallback connection_destroy_callback, DropCallbackAttachment drop_callback_attachment, SubjectLookupCallback subject_lookup_callback, InboundCapacityQuery capacity_query)
        : m_reactor(reactor),
          m_stream_frame_decoder(),
          m_drop_sequence_cache(context.configuration().dropped_message_cache_size()),
          m_deduplication_sequence_cache(context.configuration().deduplication_cache_size()),
          m_reassembly_manager(context.arena(), context.configuration().maximum_orphaned_packets_per_peer(), context.configuration().unreliable_reassembly_timeout_milliseconds(), context.configuration().reliable_reassembly_timeout_milliseconds(), context.configuration().reassembly_inline_chunk_capacity(), context.configuration().reassembly_context_pool_capacity(), context.configuration().maximum_message_size_bytes(), &this->m_drop_sequence_cache),
          m_relay_router(relay_router),
          m_ingress_dispatcher(context, reactor, session_store, this->m_stream_frame_decoder, central_registry, this->m_drop_sequence_cache, this->m_deduplication_sequence_cache, this->m_reassembly_manager, relay_router, std::move(message_sink), std::move(send_handshake_callback), std::move(connection_destroy_callback), std::move(drop_callback_attachment), std::move(subject_lookup_callback), std::move(capacity_query))
    {
        this->m_relay_router.set_inbound_subject_lookup(
            [this](NodeIdentifier const &source_identifier, uint64_t const sequence_number) -> std::optional<std::string>
            {
                return this->m_reassembly_manager.get_subject(source_identifier, sequence_number);
            });

        this->m_reassembly_manager.set_completion_hook(
            [this](Message const &completed_message, uint64_t const sequence_number, ReliabilityMode const reliability_mode, struct lws *const stream_websocket_instance)
            {
                MeshRelayDecision const relay_decision = this->m_relay_router.evaluate_relay_targets(stream_websocket_instance, completed_message.source_node_identifier, sequence_number, completed_message.subject);
                if (relay_decision.has_local_shared_memory_peers)
                    this->m_relay_router.relay_reassembled_shared_memory_message(completed_message, relay_decision, sequence_number, reliability_mode);
            });
    }

    InboundMessagePipeline::~InboundMessagePipeline()
    {
        this->m_reassembly_manager.set_completion_hook(nullptr);
        this->m_relay_router.set_inbound_subject_lookup(nullptr);
    }

    void InboundMessagePipeline::evict_stale_reassemblies(std::chrono::steady_clock::time_point const current_time)
    {
        std::vector<struct lws *> expired_streams;
        this->m_reassembly_manager.evict_expired(expired_streams, current_time);
        for (auto *stream_websocket_instance : expired_streams)
        {
            if (stream_websocket_instance != nullptr)
            {
                this->m_reactor.resume_stream(stream_websocket_instance);
                this->m_stream_frame_decoder.erase_stream_buffer(stream_websocket_instance);
                this->m_reactor.disconnect(stream_websocket_instance);
            }
        }

        this->m_relay_router.evict_stale_relays(current_time);
    }

    void InboundMessagePipeline::resume_flow_controlled_streams()
    {
        if (this->m_reassembly_manager.has_pending_assemblies())
            return;
        this->m_relay_router.resume_flow_controlled_streams();
    }

    void InboundMessagePipeline::purge_stream(struct lws *stream_instance)
    {
        this->m_reassembly_manager.purge_stream(stream_instance);
        this->m_stream_frame_decoder.erase_stream_buffer(stream_instance);
    }

    void InboundMessagePipeline::purge_strict_pending_by_ingress_websocket(std::function<bool(struct lws *)> const &matcher)
    {
        if (!matcher)
            return;

        this->m_reassembly_manager.purge_strict_by_ingress_websocket(matcher);
        this->m_stream_frame_decoder.purge_buffers_matching(matcher);
    }

    ReassemblyManager &InboundMessagePipeline::reassembly_manager() noexcept
    {
        return this->m_reassembly_manager;
    }

    ReassemblyManager const &InboundMessagePipeline::reassembly_manager() const noexcept
    {
        return this->m_reassembly_manager;
    }

    SequenceCacheTable &InboundMessagePipeline::drop_sequence_cache() noexcept
    {
        return this->m_drop_sequence_cache;
    }

    SequenceCacheTable &InboundMessagePipeline::deduplication_sequence_cache() noexcept
    {
        return this->m_deduplication_sequence_cache;
    }

    MeshIngressDispatcher &InboundMessagePipeline::ingress_dispatcher() noexcept
    {
        return this->m_ingress_dispatcher;
    }

    MeshIngressDispatcher const &InboundMessagePipeline::ingress_dispatcher() const noexcept
    {
        return this->m_ingress_dispatcher;
    }

    StreamFrameDecoder &InboundMessagePipeline::stream_frame_decoder() noexcept
    {
        return this->m_stream_frame_decoder;
    }
} // namespace sss::communication
