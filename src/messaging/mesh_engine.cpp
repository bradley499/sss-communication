#include "messaging/mesh_engine.hpp"

#include <algorithm>
#include <utility>
#include <vector>

namespace sss::communication
{
    MeshEngine::MeshEngine(SharedTransportContext &context, NetworkReactor &reactor, InboundMessageSink message_sink, InboundCapacityQuery capacity_query)
        : m_context(context),
          m_reactor(reactor),
          m_message_sink(std::move(message_sink)),
          m_descriptor_pool(std::make_shared<MessageDescriptorPool>(context.arena(), context.configuration().message_descriptor_pool_capacity())),
          m_session_manager(context, reactor, this->m_descriptor_pool),
          m_outbound_pipeline(
              context, reactor, this->m_session_manager.session_store(), this->m_descriptor_pool,
              [this](Message message, struct lws *const websocket_instance)
              {
                  if (this->m_message_sink)
                      this->m_message_sink(std::move(message), websocket_instance);
              },
              [this](struct lws *const websocket_instance)
              {
                  this->on_connection_destroyed(websocket_instance);
              },
              [this]()
              {
                  this->m_outbound_pipeline.relay_router().retry_pending_acknowledgments();
              }),
          m_inbound_pipeline(
              context, reactor, this->m_session_manager.session_store(), this->m_outbound_pipeline.central_registry(), this->m_outbound_pipeline.relay_router(),
              [this](Message message, struct lws *const websocket_instance)
              {
                  if (this->m_message_sink)
                      this->m_message_sink(std::move(message), websocket_instance);
              },
              [this](struct lws *const websocket_instance)
              {
                  this->m_session_manager.send_handshake(websocket_instance);
              },
              [this](struct lws *const websocket_instance)
              {
                  this->on_connection_destroyed(websocket_instance);
              },
              [this](PeerSession *const session)
              {
                  this->attach_session_drop_callback(session);
              },
              [this](uint64_t const sequence_number) -> std::optional<std::string>
              {
                  return this->m_outbound_pipeline.lookup_sequence_subject(sequence_number);
              },
              std::move(capacity_query))
    {
    }

    MeshEngine::~MeshEngine()
    {
    }

    void MeshEngine::on_connection_established(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        this->m_session_manager.on_connection_established(websocket_instance);
        PeerSession *session = this->m_session_manager.session_store().find(websocket_instance);
        if (session != nullptr)
            this->attach_session_drop_callback(session);
    }

    void MeshEngine::on_connection_destroyed(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        this->m_reactor.resume_stream(websocket_instance);
        this->m_inbound_pipeline.purge_stream(websocket_instance);

        std::vector<struct lws *> active_stream_instances;
        PeerSession *session = this->m_session_manager.session_store().find(websocket_instance);
        if (session != nullptr)
        {
            active_stream_instances = session->active_stream_handles();
            for (struct lws *const active_stream_instance : active_stream_instances)
            {
                if ((active_stream_instance != nullptr) && (active_stream_instance != websocket_instance))
                {
                    this->m_reactor.resume_stream(active_stream_instance);
                    this->m_inbound_pipeline.purge_stream(active_stream_instance);
                    this->m_reactor.disconnect(active_stream_instance);
                }
            }
        }

        auto is_matching_instance = [websocket_instance, &active_stream_instances](struct lws *const candidate_instance)
        {
            return ((candidate_instance == websocket_instance) || (std::find(active_stream_instances.begin(), active_stream_instances.end(), candidate_instance) != active_stream_instances.end()));
        };

        this->m_inbound_pipeline.purge_strict_pending_by_ingress_websocket(is_matching_instance);

        this->m_session_manager.on_connection_destroyed(websocket_instance,
                                                        [this, &is_matching_instance](struct lws *const disconnected_websocket_instance, NodeIdentifier const &disconnected_peer_identifier)
                                                        {
                                                            this->m_outbound_pipeline.purge_peer_references(disconnected_websocket_instance, is_matching_instance, disconnected_peer_identifier);
                                                        });

        this->m_outbound_pipeline.drain_pending_reliable_relays();
    }

    void MeshEngine::on_wire_data_received(struct lws *websocket_instance, uint8_t const *data_buffer, std::size_t const length)
    {
        this->m_inbound_pipeline.ingress_dispatcher().handle_incoming_payload(websocket_instance, data_buffer, length);
    }

    void MeshEngine::on_peer_writable(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return;

        this->m_outbound_pipeline.on_peer_writable(websocket_instance);
    }

    bool MeshEngine::broadcast(std::string const &subject, uint8_t const *payload, std::size_t size, ReliabilityMode mode)
    {
        return this->m_outbound_pipeline.broadcast(subject, payload, size, mode);
    }

    void MeshEngine::service_outbound_transmissions()
    {
        this->m_outbound_pipeline.relay_router().retry_pending_acknowledgments();
        this->m_outbound_pipeline.drain_pending_reliable_relays();
        this->m_outbound_pipeline.service_outbound_queue();
    }

    void MeshEngine::drain_inbound_messages(MessageDeliveryConsumer const &consumer, std::size_t const maximum_messages)
    {
        this->m_inbound_pipeline.reassembly_manager().drain_completed_assemblies(consumer, maximum_messages);
        if (!this->m_inbound_pipeline.reassembly_manager().has_pending_assemblies())
            this->m_inbound_pipeline.resume_flow_controlled_streams();
    }

    void MeshEngine::on_inbound_capacity_relaxed()
    {
        if (!this->m_inbound_pipeline.reassembly_manager().has_pending_assemblies())
            this->m_inbound_pipeline.resume_flow_controlled_streams();
    }

    void MeshEngine::reclaim_unreferenced_sequences(std::function<bool(uint64_t)> const &is_referenced)
    {
        this->m_outbound_pipeline.central_registry().evict_unreferenced_sequences(is_referenced);
    }

    void MeshEngine::evict_stale_reassemblies(std::chrono::steady_clock::time_point const current_time)
    {
        this->m_inbound_pipeline.evict_stale_reassemblies(current_time);
        this->m_outbound_pipeline.evict_stale_relays(current_time);
    }

    void MeshEngine::connect_to_peer(PeerEndpoint const &peer_endpoint)
    {
        this->m_session_manager.connect_to_peer(peer_endpoint);
    }

    void MeshEngine::disconnect_peer(struct lws *websocket_instance)
    {
        this->m_session_manager.disconnect_peer(websocket_instance);
        if (!this->m_reactor.is_active_handle(websocket_instance))
            this->on_connection_destroyed(websocket_instance);
    }

    void MeshEngine::service_peer_maintenance(std::chrono::steady_clock::time_point const current_timestamp)
    {
        this->m_session_manager.service_handshake_retransmissions(current_timestamp);
        this->m_session_manager.service_peer_reconnections(current_timestamp);
    }

    std::size_t MeshEngine::connected_peers_count() const noexcept
    {
        return this->m_session_manager.session_store().connected_peers_count();
    }

    std::size_t MeshEngine::total_shared_memory_messages_received() const noexcept
    {
        return this->m_outbound_pipeline.relay_router().total_shared_memory_messages_received();
    }

    MeshSessionManager &MeshEngine::session_manager() noexcept
    {
        return this->m_session_manager;
    }

    OutboundBroadcastPipeline &MeshEngine::outbound_pipeline() noexcept
    {
        return this->m_outbound_pipeline;
    }

    OutboundBroadcastPipeline const &MeshEngine::outbound_pipeline() const noexcept
    {
        return this->m_outbound_pipeline;
    }

    InboundMessagePipeline &MeshEngine::inbound_pipeline() noexcept
    {
        return this->m_inbound_pipeline;
    }

    InboundMessagePipeline const &MeshEngine::inbound_pipeline() const noexcept
    {
        return this->m_inbound_pipeline;
    }

    void MeshEngine::attach_session_drop_callback(PeerSession *session)
    {
        struct lws *const session_websocket = (session ? session->websocket_instance() : nullptr);
        this->m_session_manager.attach_session_drop_callback(session,
                                                             [this, session_websocket](NodeIdentifier const &source_identifier, uint64_t const sequence_number)
                                                             {
                                                                 this->m_inbound_pipeline.drop_sequence_cache().insert(source_identifier, sequence_number);
                                                                 if (session_websocket != nullptr)
                                                                     this->m_outbound_pipeline.prune_dropped_sequence_peer(source_identifier, sequence_number, session_websocket);
                                                             });
    }
} // namespace sss::communication
