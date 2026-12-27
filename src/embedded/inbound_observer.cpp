#include "inbound_observer.hpp"

namespace sss::communication::embedded
{
    InboundObserver::InboundObserver() noexcept
        : m_local_node_identifier{},
          m_has_local_node_identifier(false),
          m_remote_node_identifier{},
          m_peer_handshake_completed(false),
          m_local_handshake_sent(false),
          m_handshake_reply_pending(false),
          m_handshake_completed_event_pending(false),
          m_protocol_violation(false)
    {
    }

    void InboundObserver::set_local_node_identifier(NodeIdentifier const &node_identifier) noexcept
    {
        this->m_local_node_identifier = node_identifier;
        this->m_has_local_node_identifier = !core::is_node_identifier_empty(node_identifier);
    }

    bool InboundObserver::has_protocol_violation() const noexcept
    {
        return this->m_protocol_violation;
    }

    void InboundObserver::clear_protocol_violation() noexcept
    {
        this->m_protocol_violation = false;
    }

    void InboundObserver::mark_local_handshake_sent() noexcept
    {
        this->m_local_handshake_sent = true;
    }

    bool InboundObserver::consume_handshake_reply_pending() noexcept
    {
        bool const pending = this->m_handshake_reply_pending;
        this->m_handshake_reply_pending = false;
        return pending;
    }

    bool InboundObserver::consume_handshake_completed_event() noexcept
    {
        bool const pending = this->m_handshake_completed_event_pending;
        this->m_handshake_completed_event_pending = false;
        return pending;
    }

    void InboundObserver::on_protocol_violation()
    {
        this->m_protocol_violation = true;
    }

    bool InboundObserver::is_session_valid() const noexcept
    {
        return !this->m_protocol_violation;
    }

    bool InboundObserver::is_handshake_completed() const
    {
        return this->m_peer_handshake_completed;
    }

    bool InboundObserver::on_handshake_frame(core::DecodedHandshakeFrame const &handshake_frame)
    {
        if (!this->m_has_local_node_identifier || !handshake_frame.is_supported_protocol_version || core::is_node_identifier_empty(handshake_frame.source_identifier) || (handshake_frame.source_identifier == this->m_local_node_identifier))
        {
            this->m_protocol_violation = true;
            return false;
        }

        if (this->m_peer_handshake_completed)
        {
            if (handshake_frame.source_identifier != this->m_remote_node_identifier)
            {
                this->m_protocol_violation = true;
                return false;
            }
            return true;
        }

        this->m_remote_node_identifier = handshake_frame.source_identifier;
        this->m_peer_handshake_completed = true;
        if (this->m_local_handshake_sent)
            this->m_handshake_completed_event_pending = true;
        else
            this->m_handshake_reply_pending = true;
        return true;
    }

    bool InboundObserver::has_inbound_delivery_capacity() const
    {
        return false;
    }
} // namespace sss::communication::embedded
