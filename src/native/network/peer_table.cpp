#include "network/peer_table.hpp"

#include "network/network_reactor.hpp"

#include <utility>

namespace sss::communication
{
    PeerTable::PeerTable(NetworkReactor *const reactor) noexcept
        : m_sessions(),
          m_connected_peers_count(0U),
          m_reconnect_cooldowns(),
          m_next_endpoint_identifier(2U), // 0=INVALID, 1=LOCAL_NODE, dynamic peers start at 2
          m_reactor(reactor)
    {
    }

    void PeerTable::set_reactor(NetworkReactor *const reactor) noexcept
    {
        this->m_reactor = reactor;
        for (std::unique_ptr<PeerSession> const &peer_session : this->m_sessions)
            if (peer_session != nullptr)
                peer_session->bind_transport_services(this->m_reactor, &this->m_connected_peers_count);
    }

    PeerSession *PeerTable::find(core::TransportHandle const transport_handle) const noexcept
    {
        if (transport_handle == core::TransportHandle::INVALID)
            return nullptr;

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_sessions)
            if ((peer_session != nullptr) && (peer_session->transport_handle() == transport_handle))
                return peer_session.get();

        return nullptr;
    }

    PeerSession *PeerTable::find(core::EndpointIdentifier const endpoint_identifier) const noexcept
    {
        if (endpoint_identifier == core::EndpointIdentifier::INVALID)
            return nullptr;

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_sessions)
            if ((peer_session != nullptr) && (peer_session->endpoint_identifier() == endpoint_identifier))
                return peer_session.get();

        return nullptr;
    }

    PeerSession *PeerTable::find_by_address(std::string const &peer_address) const noexcept
    {
        if (peer_address.empty())
            return nullptr;

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_sessions)
            if ((peer_session != nullptr) && (peer_session->peer_address() == peer_address))
                return peer_session.get();

        return nullptr;
    }

    PeerSession *PeerTable::find_by_identifier(NodeIdentifier const &node_identifier) const noexcept
    {
        if (core::is_node_identifier_empty(node_identifier))
            return nullptr;

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_sessions)
            if ((peer_session != nullptr) && (peer_session->remote_identifier() == node_identifier))
                return peer_session.get();

        return nullptr;
    }

    PeerSession *PeerTable::resolve_session(core::TransportHandle const transport_handle, core::TransportHandle &session_transport_handle) const noexcept
    {
        session_transport_handle = transport_handle;
        if (transport_handle == core::TransportHandle::INVALID)
            return nullptr;

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_sessions)
            if ((peer_session != nullptr) && (peer_session->transport_handle() == transport_handle))
                return peer_session.get();

        for (std::unique_ptr<PeerSession> const &peer_session : this->m_sessions)
        {
            if ((peer_session != nullptr) && peer_session->owns_stream(transport_handle))
            {
                session_transport_handle = peer_session->transport_handle();
                return peer_session.get();
            }
        }

        if (this->m_reactor != nullptr)
        {
            core::TransportHandle const parent_handle = this->m_reactor->parent_session_handle(transport_handle);
            if ((parent_handle != core::TransportHandle::INVALID) && (parent_handle != transport_handle))
            {
                session_transport_handle = parent_handle;
                return this->find(parent_handle);
            }
        }

        return nullptr;
    }

    PeerSession *PeerTable::insert(core::TransportHandle const transport_handle, std::unique_ptr<PeerSession> session)
    {
        if ((transport_handle == core::TransportHandle::INVALID) || (session == nullptr))
            return nullptr;

        for (auto session_iterator = this->m_sessions.begin(); session_iterator != this->m_sessions.end(); ++session_iterator)
        {
            if ((*session_iterator != nullptr) && ((*session_iterator)->transport_handle() == transport_handle))
            {
                this->m_sessions.erase(session_iterator);
                break;
            }
        }

        PeerSession *const raw_session_pointer = session.get();
        core::EndpointIdentifier allocated_identifier = static_cast<core::EndpointIdentifier>(this->m_next_endpoint_identifier++);
        while ((allocated_identifier == core::EndpointIdentifier::INVALID) || (allocated_identifier == core::EndpointIdentifier::LOCAL_NODE) || (this->find(allocated_identifier) != nullptr))
        {
            if (this->m_next_endpoint_identifier < 2U)
                this->m_next_endpoint_identifier = 2U;
            allocated_identifier = static_cast<core::EndpointIdentifier>(this->m_next_endpoint_identifier++);
        }
        raw_session_pointer->set_endpoint_identifier(allocated_identifier);
        raw_session_pointer->bind_transport_services(this->m_reactor, &this->m_connected_peers_count);

        this->m_sessions.push_back(std::move(session));
        return raw_session_pointer;
    }

    bool PeerTable::erase(core::TransportHandle const transport_handle)
    {
        if (transport_handle == core::TransportHandle::INVALID)
            return false;

        for (auto session_iterator = this->m_sessions.begin(); session_iterator != this->m_sessions.end(); ++session_iterator)
        {
            if ((*session_iterator != nullptr) && ((*session_iterator)->transport_handle() == transport_handle))
            {
                this->m_sessions.erase(session_iterator);
                return true;
            }
        }
        return false;
    }

    void PeerTable::clear() noexcept
    {
        this->m_sessions.clear();
        this->m_reconnect_cooldowns.clear();
        this->m_connected_peers_count.store(0U, std::memory_order_release);
    }

    bool PeerTable::empty() const noexcept
    {
        return this->m_sessions.empty();
    }

    std::size_t PeerTable::size() const noexcept
    {
        return this->m_sessions.size();
    }

    std::size_t PeerTable::connected_peers_count() const noexcept
    {
        return this->m_connected_peers_count.load(std::memory_order_acquire);
    }

    void PeerTable::record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const timestamp)
    {
        if (peer_address.empty())
            return;
        this->m_reconnect_cooldowns.insert_or_assign(peer_address, timestamp);
    }

    bool PeerTable::is_reconnect_cooldown_active(std::string const &peer_address, std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const cooldown_duration) const noexcept
    {
        if (peer_address.empty())
            return false;

        auto const cooldown_iterator = this->m_reconnect_cooldowns.find(peer_address);
        if (cooldown_iterator == this->m_reconnect_cooldowns.end())
            return false;

        return ((current_time - cooldown_iterator->second) < cooldown_duration);
    }

    void PeerTable::clear_reconnect_cooldown(std::string const &peer_address)
    {
        if (peer_address.empty())
            return;
        this->m_reconnect_cooldowns.erase(peer_address);
    }

    std::vector<std::unique_ptr<PeerSession>> const &PeerTable::sessions() const noexcept
    {
        return this->m_sessions;
    }
} // namespace sss::communication
