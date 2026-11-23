#include "messaging/relay_acknowledgment_coordinator.hpp"

#include "communication.pb.h"
#include "utility/node_identifier_utility.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include <libwebsockets.h>

namespace
{
    /**
     * @brief Zero-copy leading pre-padding bytes required by libwebsockets ahead of payload data.
     */
    constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = LWS_PRE;
} // namespace

namespace sss::communication
{
    RelayAcknowledgmentCoordinator::RelayAcknowledgmentCoordinator(SharedTransportContext &context, NetworkReactor &reactor, PeerSessionStore &session_store, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool, ReliableRelayTracker &relay_tracker)
        : m_context(context),
          m_reactor(reactor),
          m_session_store(session_store),
          m_descriptor_pool(descriptor_pool),
          m_relay_tracker(relay_tracker)
    {
    }

    void RelayAcknowledgmentCoordinator::send_acknowledgment(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier)
    {
        if ((websocket_instance == nullptr) || (sequence_number == 0))
            return;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        this->send_acknowledgment_locked(websocket_instance, sequence_number, origin_identifier);
    }

    void RelayAcknowledgmentCoordinator::send_acknowledgment_locked(struct lws *websocket_instance, uint64_t const sequence_number, NodeIdentifier const &origin_identifier)
    {
        if ((websocket_instance == nullptr) || (sequence_number == 0))
            return;

        struct lws *session_websocket_instance = nullptr;
        PeerSession *target_session = this->m_session_store.resolve_session_locked(websocket_instance, session_websocket_instance);
        if (target_session == nullptr)
            return;

        NodeIdentifier const effective_origin = ((!is_node_identifier_empty(origin_identifier)) ? origin_identifier : target_session->remote_identifier());

        auto enqueue_pending_acknowledgment = [this, session_websocket_instance, sequence_number, &effective_origin]()
        {
            this->m_relay_tracker.record_acknowledgment(session_websocket_instance, sequence_number, effective_origin, this->m_context.now());
        };

        proto::MeshFrame frame;
        frame.set_mode(proto::ReliabilityMode::RELIABLE);
        frame.set_source_universally_unique_identifier(this->m_context.node_identifier_bytes().data(), this->m_context.node_identifier_bytes().size());

        auto *acknowledgement = frame.mutable_acknowledgment();
        acknowledgement->set_sequence_number(sequence_number);
        acknowledgement->set_origin_universally_unique_identifier(effective_origin.data(), effective_origin.size());

        std::size_t const protobuf_size = frame.ByteSizeLong();
        std::size_t const varint_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
        std::size_t const total_wire_length = (varint_length + protobuf_size);

        SlotDescriptor slot = this->m_context.arena().acquire_slot(total_wire_length + LIBWEBSOCKETS_PRE_PADDING);
        if (!slot.is_valid() || (this->m_descriptor_pool == nullptr))
        {
            enqueue_pending_acknowledgment();
            return;
        }

        uint8_t *slot_buffer = slot.buffer_pointer();
        uint8_t *wire_destination = (slot_buffer + LIBWEBSOCKETS_PRE_PADDING);
        variable_length_integer_codec::encode_uint32(wire_destination, static_cast<uint32_t>(protobuf_size));

        uint8_t *protobuf_destination = (wire_destination + varint_length);
        frame.SerializeToArray(protobuf_destination, static_cast<int>(protobuf_size));

        auto descriptor = this->m_descriptor_pool->acquire_descriptor(std::move(slot), nullptr, LIBWEBSOCKETS_PRE_PADDING, total_wire_length, varint_length, protobuf_size, 0, 0, 1, ReliabilityMode::RELIABLE, this->m_context.now(), false, "", this->m_context.node_identifier_bytes());
        if (descriptor == nullptr)
        {
            enqueue_pending_acknowledgment();
            return;
        }

        if (!target_session->enqueue_chunk(descriptor, this->m_context.configuration().drop_stagnant_unreliable_on_peer_backpressure(), this->m_context.configuration().unreliable_stagnation_timeout_milliseconds(), this->m_context.now()))
        {
            enqueue_pending_acknowledgment();
            return;
        }

        target_session->request_write();
    }

    void RelayAcknowledgmentCoordinator::retry_pending_acknowledgments()
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        if (this->m_relay_tracker.acknowledgment_count() == 0)
            return;

        std::vector<MeshPendingAcknowledgment> current_pending = this->m_relay_tracker.pop_pending_acknowledgments();

        for (MeshPendingAcknowledgment const &pending_acknowledgment : current_pending)
        {
            if (pending_acknowledgment.websocket_instance != nullptr)
            {
                this->send_acknowledgment_locked(pending_acknowledgment.websocket_instance, pending_acknowledgment.sequence_number, pending_acknowledgment.origin_identifier);
            }
            else if (pending_acknowledgment.endpoint_identifier != EndpointIdentifier::INVALID)
            {
                auto const target_session = this->m_session_store.find_locked(pending_acknowledgment.endpoint_identifier);
                if ((target_session != nullptr) && (target_session->websocket_instance() != nullptr))
                    this->send_acknowledgment_locked(target_session->websocket_instance(), pending_acknowledgment.sequence_number, pending_acknowledgment.origin_identifier);
            }
        }
    }

    void RelayAcknowledgmentCoordinator::resume_flow_controlled_streams_locked()
    {
        double const current_saturation = this->m_context.arena().saturation_ratio();
        double const resume_threshold = this->m_context.configuration().flow_control_resume_threshold();
        if (current_saturation > resume_threshold)
            return;

        std::vector<struct lws *> const currently_paused = this->m_reactor.paused_streams();

        for (struct lws *stream_websocket_instance : currently_paused)
        {
            struct lws *session_websocket_instance = nullptr;
            PeerSession *session = this->m_session_store.resolve_session_locked(stream_websocket_instance, session_websocket_instance);

            bool stream_has_pending_relays = false;
            for (auto const &pending_relay : this->m_relay_tracker.pending_relays())
            {
                if ((pending_relay.source_websocket_instance == stream_websocket_instance) || ((session != nullptr) && ((pending_relay.source_websocket_instance == session->websocket_instance()) || session->owns_stream(pending_relay.source_websocket_instance))))
                {
                    stream_has_pending_relays = true;
                    break;
                }
            }

            if (!stream_has_pending_relays)
            {
                if (session != nullptr)
                    session->set_ingress_paused(false);
                else
                    this->m_reactor.resume_stream(stream_websocket_instance);
            }
        }
    }

    void RelayAcknowledgmentCoordinator::resume_flow_controlled_streams()
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_session_store.mutex());
        this->resume_flow_controlled_streams_locked();
    }
} // namespace sss::communication
