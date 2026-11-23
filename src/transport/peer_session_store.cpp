#include "transport/peer_session_store.hpp"
#include "utility/node_identifier_utility.hpp"

namespace sss::communication
{
    PeerSessionStore::PeerSessionStore()
        : m_mutex(),
          m_sessions(),
          m_reconnect_cooldowns(),
          m_routing_snapshot(std::make_shared<PeerRoutingSnapshot const>()),
          m_next_endpoint_identifier(2), // 0=INVALID, 1=LOCAL_NODE, dynamic peers start at 2
          m_endpoint_to_websocket_map(),
          m_write_notifier(nullptr),
          m_stream_pause_controller(nullptr),
          m_stream_disconnect_controller(nullptr),
          m_parent_session_resolver(nullptr)
    {
    }

    concurrency::RecursiveMutex &PeerSessionStore::mutex() const noexcept
    {
        return this->m_mutex;
    }

    PeerSession *PeerSessionStore::find(struct lws *websocket_instance) const noexcept
    {
        if (websocket_instance == nullptr)
            return nullptr;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->find_locked(websocket_instance);
    }

    PeerSession *PeerSessionStore::find(EndpointIdentifier const endpoint_identifier) const noexcept
    {
        if (endpoint_identifier == EndpointIdentifier::INVALID)
            return nullptr;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->find_locked(endpoint_identifier);
    }

    PeerSession *PeerSessionStore::find_locked(struct lws *websocket_instance) const noexcept
    {
        if (websocket_instance == nullptr)
            return nullptr;

        auto const session_iterator = this->m_sessions.find(websocket_instance);
        return ((session_iterator != this->m_sessions.end()) ? session_iterator->second.get() : nullptr);
    }

    PeerSession *PeerSessionStore::find_locked(EndpointIdentifier const endpoint_identifier) const noexcept
    {
        if (endpoint_identifier == EndpointIdentifier::INVALID)
            return nullptr;

        auto const endpoint_iterator = this->m_endpoint_to_websocket_map.find(endpoint_identifier);
        if (endpoint_iterator != this->m_endpoint_to_websocket_map.end())
            return this->find_locked(endpoint_iterator->second);
        return nullptr;
    }

    PeerSession *PeerSessionStore::find_by_address_locked(std::string const &peer_address) const noexcept
    {
        if (peer_address.empty())
            return nullptr;

        for (auto const &[connection_instance, peer_session] : this->m_sessions)
            if (peer_session && (peer_session->peer_address() == peer_address))
                return peer_session.get();
        return nullptr;
    }

    PeerSession *PeerSessionStore::find_by_identifier_locked(NodeIdentifier const &node_identifier) const noexcept
    {
        if (is_node_identifier_empty(node_identifier))
            return nullptr;

        for (auto const &[connection_instance, peer_session] : this->m_sessions)
            if (peer_session && (peer_session->remote_identifier() == node_identifier))
                return peer_session.get();
        return nullptr;
    }

    PeerSession *PeerSessionStore::resolve_session(struct lws *websocket_instance, struct lws *&session_websocket_instance) const noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->resolve_session_locked(websocket_instance, session_websocket_instance);
    }

    PeerSession *PeerSessionStore::resolve_session_locked(struct lws *websocket_instance, struct lws *&session_websocket_instance) const noexcept
    {
        session_websocket_instance = websocket_instance;
        if (websocket_instance == nullptr)
            return nullptr;

        auto const direct_iterator = this->m_sessions.find(websocket_instance);
        if (direct_iterator != this->m_sessions.end())
            return direct_iterator->second.get();

        for (auto const &[connection_instance, peer_session] : this->m_sessions)
        {
            if (peer_session && peer_session->owns_stream(websocket_instance))
            {
                session_websocket_instance = connection_instance;
                return peer_session.get();
            }
        }

        if (this->m_parent_session_resolver)
        {
            struct lws *parent_instance = this->m_parent_session_resolver(websocket_instance);
            if ((parent_instance != nullptr) && (parent_instance != websocket_instance))
            {
                session_websocket_instance = parent_instance;
                auto const parent_iterator = this->m_sessions.find(parent_instance);
                if (parent_iterator != this->m_sessions.end())
                    return parent_iterator->second.get();
            }
        }

        return nullptr;
    }

    void PeerSessionStore::set_parent_session_resolver(ParentSessionResolver resolver) noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        this->m_parent_session_resolver = std::move(resolver);
    }

    PeerSession *PeerSessionStore::insert(struct lws *websocket_instance, std::unique_ptr<PeerSession> session)
    {
        if ((websocket_instance == nullptr) || !session)
            return nullptr;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->insert_locked(websocket_instance, std::move(session));
    }

    PeerSession *PeerSessionStore::insert_locked(struct lws *websocket_instance, std::unique_ptr<PeerSession> session)
    {
        if ((websocket_instance == nullptr) || !session)
            return nullptr;

        auto const existing_session_iterator = this->m_sessions.find(websocket_instance);
        if ((existing_session_iterator != this->m_sessions.end()) && existing_session_iterator->second)
        {
            existing_session_iterator->second->set_on_mutation_callback(nullptr);
            this->m_endpoint_to_websocket_map.erase(existing_session_iterator->second->endpoint_identifier());
        }

        PeerSession *raw_session_pointer = session.get();
        if (raw_session_pointer != nullptr)
        {
            EndpointIdentifier allocated_identifier = static_cast<EndpointIdentifier>(this->m_next_endpoint_identifier++);
            while ((allocated_identifier == EndpointIdentifier::INVALID) || (allocated_identifier == EndpointIdentifier::LOCAL_NODE) || (this->m_endpoint_to_websocket_map.find(allocated_identifier) != this->m_endpoint_to_websocket_map.end()))
            {
                if (this->m_next_endpoint_identifier < 2)
                    this->m_next_endpoint_identifier = 2;
                allocated_identifier = static_cast<EndpointIdentifier>(this->m_next_endpoint_identifier++);
            }
            raw_session_pointer->set_endpoint_identifier(allocated_identifier);
            this->m_endpoint_to_websocket_map[allocated_identifier] = websocket_instance;

            if (this->m_write_notifier)
                raw_session_pointer->set_write_notifier(this->m_write_notifier);
            if (this->m_stream_pause_controller)
                raw_session_pointer->set_stream_pause_controller(this->m_stream_pause_controller);
            if (this->m_stream_disconnect_controller)
                raw_session_pointer->set_stream_disconnect_controller(this->m_stream_disconnect_controller);

            raw_session_pointer->set_on_mutation_callback(
                [this]()
                {
                    this->update_snapshot();
                });
        }
        this->m_sessions[websocket_instance] = std::move(session);
        this->update_snapshot_locked();
        return raw_session_pointer;
    }

    void PeerSessionStore::set_write_notifier(std::function<void(struct lws *)> notifier) noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        this->m_write_notifier = std::move(notifier);
        for (auto const &[connection_instance, peer_session] : this->m_sessions)
            if (peer_session)
                peer_session->set_write_notifier(this->m_write_notifier);
    }

    void PeerSessionStore::set_stream_pause_controller(std::function<void(struct lws *, bool)> controller) noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        this->m_stream_pause_controller = std::move(controller);
        for (auto const &[connection_instance, peer_session] : this->m_sessions)
            if (peer_session)
                peer_session->set_stream_pause_controller(this->m_stream_pause_controller);
    }

    void PeerSessionStore::set_stream_disconnect_controller(std::function<void(struct lws *)> disconnect_controller) noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        this->m_stream_disconnect_controller = std::move(disconnect_controller);
        for (auto const &[connection_instance, peer_session] : this->m_sessions)
            if (peer_session)
                peer_session->set_stream_disconnect_controller(this->m_stream_disconnect_controller);
    }

    bool PeerSessionStore::erase(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return false;

        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->erase_locked(websocket_instance);
    }

    bool PeerSessionStore::erase_locked(struct lws *websocket_instance)
    {
        if (websocket_instance == nullptr)
            return false;

        auto const session_iterator = this->m_sessions.find(websocket_instance);
        if (session_iterator != this->m_sessions.end())
        {
            if (session_iterator->second)
            {
                session_iterator->second->set_on_mutation_callback(nullptr);
                this->m_endpoint_to_websocket_map.erase(session_iterator->second->endpoint_identifier());
            }
            this->m_sessions.erase(session_iterator);
            this->update_snapshot_locked();
            return true;
        }
        return false;
    }

    void PeerSessionStore::clear() noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        this->clear_locked();
    }

    void PeerSessionStore::clear_locked() noexcept
    {
        for (auto const &[connection_instance, peer_session] : this->m_sessions)
        {
            (void)connection_instance;
            if (peer_session)
                peer_session->set_on_mutation_callback(nullptr);
        }
        this->m_sessions.clear();
        this->m_endpoint_to_websocket_map.clear();
        this->m_reconnect_cooldowns.clear();
        this->update_snapshot_locked();
    }

    bool PeerSessionStore::empty() const noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->empty_locked();
    }

    bool PeerSessionStore::empty_locked() const noexcept
    {
        return this->m_sessions.empty();
    }

    std::size_t PeerSessionStore::size() const noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->size_locked();
    }

    std::size_t PeerSessionStore::size_locked() const noexcept
    {
        return this->m_sessions.size();
    }

    std::size_t PeerSessionStore::connected_peers_count() const noexcept
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        return this->connected_peers_count_locked();
    }

    std::size_t PeerSessionStore::connected_peers_count_locked() const noexcept
    {
        std::size_t connected_count = 0;
        for (auto const &[connection_instance, peer_session] : this->m_sessions)
            if (peer_session && peer_session->is_handshake_completed())
                connected_count += 1;
        return connected_count;
    }

    void PeerSessionStore::record_reconnect_cooldown(std::string const &peer_address, std::chrono::steady_clock::time_point const timestamp)
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        this->record_reconnect_cooldown_locked(peer_address, timestamp);
    }

    void PeerSessionStore::record_reconnect_cooldown_locked(std::string const &peer_address, std::chrono::steady_clock::time_point const timestamp)
    {
        if (peer_address.empty())
            return;
        this->m_reconnect_cooldowns[peer_address] = timestamp;
    }

    bool PeerSessionStore::is_reconnect_cooldown_active_locked(std::string const &peer_address, std::chrono::steady_clock::time_point const current_time, std::chrono::milliseconds const cooldown_duration) const noexcept
    {
        if (peer_address.empty())
            return false;
        auto const cooldown_iterator = this->m_reconnect_cooldowns.find(peer_address);
        if (cooldown_iterator == this->m_reconnect_cooldowns.end())
            return false;
        return ((current_time - cooldown_iterator->second) < cooldown_duration);
    }

    void PeerSessionStore::clear_reconnect_cooldown_locked(std::string const &peer_address)
    {
        if (peer_address.empty())
            return;
        this->m_reconnect_cooldowns.erase(peer_address);
    }

    std::unordered_map<struct lws *, std::unique_ptr<PeerSession>> const &PeerSessionStore::sessions() const noexcept
    {
        return this->m_sessions;
    }

    void PeerSessionStore::update_snapshot()
    {
        std::lock_guard<concurrency::RecursiveMutex> session_lock(this->m_mutex);
        this->update_snapshot_locked();
    }

    void PeerSessionStore::update_snapshot_locked()
    {
        auto new_snapshot = std::make_shared<PeerRoutingSnapshot>();
        for (auto const &[connection_instance, peer_session] : this->m_sessions)
        {
            if (peer_session)
            {
                if (peer_session->is_handshake_completed())
                    new_snapshot->connected_peers.push_back({peer_session->endpoint_identifier(), peer_session->remote_identifier(), peer_session->is_local_shared_memory(), peer_session->limit(), peer_session->pending_count_tracker(), peer_session->maximum_pending_frames()});
            }
        }
        std::atomic_store_explicit(&this->m_routing_snapshot, std::shared_ptr<PeerRoutingSnapshot const>(std::move(new_snapshot)), std::memory_order_release);
    }

    std::shared_ptr<PeerRoutingSnapshot const> PeerSessionStore::routing_snapshot() const noexcept
    {
        return std::atomic_load_explicit(&this->m_routing_snapshot, std::memory_order_acquire);
    }
} // namespace sss::communication
