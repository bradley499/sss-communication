#include "communication/communication_manager.hpp"

#include "utility/universally_unique_identifier.hpp"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <thread>

namespace sss::communication
{
    CommunicationManager::CommunicationManager(std::filesystem::path const &configuration_file_path)
        : CommunicationManager(Configuration(configuration_file_path))
    {
    }

    CommunicationManager::CommunicationManager(Configuration configuration)
        : m_configuration(std::move(configuration)),
          m_node_identifier_bytes(generate_random_universally_unique_identifier()),
          m_machine_boot_identifier(get_machine_boot_identifier()),
          m_shared_memory_manager(nullptr),
          m_arena(this->m_configuration.arena_size_bytes(), this->m_configuration.buffer_size_bytes(), this->m_configuration.maximum_heap_overflow_bytes()),
          m_transport_context(this->m_configuration, this->m_arena, this->m_node_identifier_bytes, this->m_machine_boot_identifier, this->m_shared_memory_manager,
                              [this]()
                              {
                                  return this->now();
                              }),
          m_reactor(),
          m_mesh_engine(
              this->m_transport_context, this->m_reactor,
              [this](Message inbound_message, struct lws *const stream_websocket_instance)
              {
                  std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
                  if (!this->m_staged_message.has_value())
                  {
                      this->m_staged_message = std::move(inbound_message);
                      this->m_staged_during_current_poll.store(true, std::memory_order_release);
                  }
                  else
                  {
                      if (this->m_backpressure_inbound_queue.size() < this->m_configuration.maximum_inbound_backpressure_queue_size())
                          this->m_backpressure_inbound_queue.push_back(std::move(inbound_message));
                      else if (stream_websocket_instance != nullptr)
                          this->m_reactor.pause_stream(stream_websocket_instance);
                  }
              },
              [this]() noexcept -> bool
              {
                  std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
                  return (!this->m_staged_message.has_value() || (this->m_backpressure_inbound_queue.size() < this->m_configuration.maximum_inbound_backpressure_queue_size()));
              }),
          m_staged_message(std::nullopt),
          m_backpressure_inbound_queue(this->m_configuration.maximum_inbound_backpressure_queue_size()),
          m_staged_during_current_poll(false),
          m_scheduled_event_manager(),
          m_simulated_clock_offset_milliseconds(0),
          m_staging_mutex(),
          m_poll_mutex(),
          m_poll_condition_variable(),
          m_is_poll_active(false),
          m_poll_generation(0),
          m_active_poll_deadline(),
          m_is_destroying(false),
          m_pending_peer_operations_mutex(),
          m_pending_connect_endpoints(),
          m_pending_disconnect_instances()
    {
        this->m_reactor.verify_tls_backend();
        this->m_reactor.set_event_listener(&this->m_mesh_engine);

        try
        {
            if (this->m_configuration.prefer_shared_memory())
            {
                try
                {
                    this->m_shared_memory_manager = std::make_unique<SharedMemoryManager>(this->m_node_identifier_bytes, this->m_configuration.arena_size_bytes(), this->m_configuration.shared_memory_lease_timeout_milliseconds());
                    if (!this->m_shared_memory_manager->is_valid())
                        this->m_shared_memory_manager.reset();
                }
                catch (...)
                {
                    this->m_shared_memory_manager.reset();
                }
            }

            this->m_reactor.initialize(this->m_configuration.listen_port(), this->m_configuration.buffer_size_bytes(), this->m_configuration.listen_address());

            for (PeerEndpoint const &peer_endpoint : this->m_configuration.known_peers())
                this->connect_to_peer(peer_endpoint);

            this->initialize_scheduled_events();
        }
        catch (...)
        {
            this->m_is_destroying = true;
            this->m_reactor.destroy();
            this->m_shared_memory_manager.reset();
            throw;
        }
    }

    CommunicationManager::~CommunicationManager()
    {
        this->m_is_destroying.store(true, std::memory_order_release);
        this->m_reactor.request_poll();

        {
            std::unique_lock<concurrency::Mutex> poll_lock(this->m_poll_mutex);
            this->m_poll_condition_variable.wait(poll_lock,
                                                 [this]()
                                                 {
                                                     return !this->m_is_poll_active;
                                                 });
            this->m_poll_condition_variable.notify_all();
        }

        this->m_scheduled_event_manager.clear();
        this->m_reactor.destroy();
    }

    void CommunicationManager::initialize_scheduled_events()
    {
        // 1. Periodic TLS certificate rotation check (every 60 seconds)
        this->m_scheduled_event_manager.schedule_periodic(std::chrono::seconds(60),
                                                          [this](std::chrono::steady_clock::time_point const current_timestamp)
                                                          {
                                                              this->m_reactor.rotate_tls_certificate_if_needed(current_timestamp);
                                                          });

        // 2. Periodic handshake retransmissions and peer reconnection evaluation (every 500 milliseconds)
        this->m_scheduled_event_manager.schedule_periodic(std::chrono::milliseconds(500),
                                                          [this](std::chrono::steady_clock::time_point const current_timestamp)
                                                          {
                                                              this->m_mesh_engine.service_peer_maintenance(current_timestamp);
                                                          });

        // 3. Stale reassembly eviction (every 100 milliseconds)
        this->m_scheduled_event_manager.schedule_periodic(std::chrono::milliseconds(100),
                                                          [this](std::chrono::steady_clock::time_point const current_timestamp)
                                                          {
                                                              this->m_mesh_engine.evict_stale_reassemblies(current_timestamp);
                                                          });

        // 4. Shared memory expired lease eviction (every 1000 milliseconds)
        this->m_scheduled_event_manager.schedule_periodic(std::chrono::milliseconds(1000),
                                                          [this](std::chrono::steady_clock::time_point const current_timestamp)
                                                          {
                                                              if (this->m_shared_memory_manager != nullptr)
                                                                  this->m_shared_memory_manager->evict_expired_leases(current_timestamp, std::chrono::milliseconds(this->m_configuration.shared_memory_lease_timeout_milliseconds()));
                                                          });
    }

    bool CommunicationManager::broadcast(std::string_view const subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode)
    {
        if (subject.empty() || (subject.size() > MAXIMUM_SUBJECT_LENGTH))
            return false;
        this->m_arena.drain_deferred_reclamation_queue();
        return this->m_mesh_engine.broadcast(std::string(subject), payload_data, payload_size, reliability_mode);
    }

    bool CommunicationManager::broadcast(std::string_view const subject, std::vector<uint8_t> const &payload, ReliabilityMode const reliability_mode)
    {
        return this->broadcast(subject, payload.data(), payload.size(), reliability_mode);
    }

    bool CommunicationManager::broadcast(std::string_view const subject, std::string_view const payload, ReliabilityMode const reliability_mode)
    {
        return this->broadcast(subject, reinterpret_cast<uint8_t const *>(payload.data()), payload.size(), reliability_mode);
    }

    bool CommunicationManager::broadcast(std::string_view const subject, void const *data, std::size_t const size, ReliabilityMode const reliability_mode)
    {
        return this->broadcast(subject, static_cast<uint8_t const *>(data), size, reliability_mode);
    }

    void CommunicationManager::process_pending_peer_operations()
    {
        std::vector<PeerEndpoint> pending_connect_endpoints;
        std::vector<struct lws *> pending_disconnect_instances;
        {
            std::lock_guard<concurrency::Mutex> operations_lock(this->m_pending_peer_operations_mutex);
            pending_connect_endpoints.swap(this->m_pending_connect_endpoints);
            pending_disconnect_instances.swap(this->m_pending_disconnect_instances);
        }
        for (auto const &endpoint : pending_connect_endpoints)
            this->m_mesh_engine.connect_to_peer(endpoint);
        for (auto *websocket_instance : pending_disconnect_instances)
            this->m_mesh_engine.disconnect_peer(websocket_instance);
    }

    bool CommunicationManager::execute_poll_pass(uint32_t const timeout_milliseconds)
    {
        this->m_staged_during_current_poll.store(false, std::memory_order_release);

        // Process pending peer connect and disconnect operations
        this->process_pending_peer_operations();

        // Drain deferred memory reclamation queue
        this->m_arena.drain_deferred_reclamation_queue();

        // Resume any flow-controlled streams if arena saturation has relaxed
        this->m_mesh_engine.on_inbound_capacity_relaxed();

        // Service outbound transmissions (retry acknowledgments, reliable relays, outbound queue)
        this->m_mesh_engine.service_outbound_transmissions();

        // Dispatch scheduled recurring tasks
        this->m_scheduled_event_manager.dispatch_due_events(this->now());

        // Reactor event loop pass
        if (this->m_reactor.context() != nullptr)
        {
            int service_result = 0;
            do
            {
                service_result = this->m_reactor.service(static_cast<int>(timeout_milliseconds));
            } while ((service_result < 0) && errno == EINTR);
        }

        // Process any peer operations queued during reactor service pass
        this->process_pending_peer_operations();

        // Reclaim unreferenced central registry sequences
        this->m_mesh_engine.reclaim_unreferenced_sequences(
            [this](uint64_t const sequence_number) noexcept -> bool
            {
                if (this->m_shared_memory_manager != nullptr)
                    return this->m_shared_memory_manager->has_active_lease(this->m_node_identifier_bytes, sequence_number);
                return false;
            });

        // Drain deferred memory reclamation queue
        this->m_arena.drain_deferred_reclamation_queue();

        // Drain completed inbound messages into staging buffer and unpause streams when clear
        {
            std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
            this->m_mesh_engine.drain_inbound_messages(
                [this](Message &&completed_message) -> bool
                {
                    if (!this->m_staged_message.has_value())
                    {
                        this->m_staged_message = std::move(completed_message);
                        this->m_staged_during_current_poll.store(true, std::memory_order_release);
                        return true;
                    }
                    if (this->m_backpressure_inbound_queue.size() < this->m_configuration.maximum_inbound_backpressure_queue_size())
                    {
                        this->m_backpressure_inbound_queue.push_back(std::move(completed_message));
                        return true;
                    }
                    return false;
                });

            if (!this->m_staged_message.has_value() && !this->m_backpressure_inbound_queue.empty())
            {
                this->m_staged_message = this->m_backpressure_inbound_queue.pop_front();
                this->m_staged_during_current_poll.store(true, std::memory_order_release);
            }
        }

        return this->m_staged_during_current_poll.load(std::memory_order_acquire);
    }

    void CommunicationManager::release_leader_poll_state(std::unique_lock<concurrency::Mutex> &poll_lock) noexcept
    {
        if (!poll_lock.owns_lock())
            poll_lock.lock();
        this->m_arena.clear_reactor_thread_identifier();
        this->m_is_poll_active = false;
        ++this->m_poll_generation;
        this->m_poll_condition_variable.notify_all();
    }

    bool CommunicationManager::process(uint32_t const timeout_milliseconds)
    {
        if (this->m_is_destroying.load(std::memory_order_acquire))
            return false;

        auto const start_time = this->now();
        auto const caller_deadline = ((timeout_milliseconds > 0) ? (start_time + std::chrono::milliseconds(timeout_milliseconds)) : start_time);

        std::unique_lock<concurrency::Mutex> poll_lock(this->m_poll_mutex);

        // Leader / Follower loop
        do
        {
            if (this->m_is_destroying.load(std::memory_order_acquire))
                return false;

            if (!this->m_is_poll_active)
            {
                // Become the active leader poller
                this->m_is_poll_active = true;
                this->m_active_poll_deadline = caller_deadline;
                this->m_arena.set_reactor_thread_identifier(std::this_thread::get_id());

                try
                {
                    // Execute reactor iterations until target deadline or messages processed
                    do
                    {
                        if (this->m_is_destroying.load(std::memory_order_acquire))
                            break;

                        auto const current_timestamp = this->now();
                        uint32_t iteration_timeout_milliseconds = 0;
                        if (timeout_milliseconds > 0)
                        {
                            auto const remaining_caller_wait = std::chrono::duration_cast<std::chrono::milliseconds>((this->m_active_poll_deadline - current_timestamp)).count();
                            int64_t const clamped_caller_wait = std::clamp<int64_t>(remaining_caller_wait, 0, static_cast<int64_t>(std::numeric_limits<uint32_t>::max()));
                            iteration_timeout_milliseconds = static_cast<uint32_t>(clamped_caller_wait);

                            auto const next_event_deadline = this->m_scheduled_event_manager.next_due_deadline();
                            if (next_event_deadline.has_value())
                            {
                                auto const event_remaining = std::chrono::duration_cast<std::chrono::milliseconds>((next_event_deadline.value() - current_timestamp)).count();
                                int64_t const clamped_event_wait = std::clamp<int64_t>(event_remaining, 0, static_cast<int64_t>(std::numeric_limits<uint32_t>::max()));
                                uint32_t const event_wait_milliseconds = static_cast<uint32_t>(clamped_event_wait);
                                iteration_timeout_milliseconds = std::min(iteration_timeout_milliseconds, event_wait_milliseconds);
                            }
                        }

                        poll_lock.unlock();

                        this->execute_poll_pass(iteration_timeout_milliseconds);

                        poll_lock.lock();

                        if (this->m_is_destroying.load(std::memory_order_acquire))
                            break;

                        // Check if messages became available in staging slot
                        {
                            std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
                            if (this->m_staged_message.has_value())
                                break;
                        }

                        if (timeout_milliseconds == 0)
                            break;

                        if (this->now() >= this->m_active_poll_deadline)
                            break;
                    } while (true);
                }
                catch (...)
                {
                    this->release_leader_poll_state(poll_lock);
                    throw;
                }

                this->release_leader_poll_state(poll_lock);

                std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
                return this->m_staged_message.has_value();
            }

            // Another thread is actively polling. Check deadline comparison.
            uint64_t const observed_generation = this->m_poll_generation;

            if ((timeout_milliseconds > 0) && (caller_deadline > this->m_active_poll_deadline))
            {
                this->m_active_poll_deadline = caller_deadline;
                this->m_reactor.request_poll();
            }

            // Wait until follower timeout expires or active polling completely finishes
            if (timeout_milliseconds > 0)
            {
                auto const wait_duration = (caller_deadline - this->now());
                if (wait_duration <= std::chrono::milliseconds(0))
                {
                    std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
                    return this->m_staged_message.has_value();
                }

                this->m_poll_condition_variable.wait_for(poll_lock, wait_duration,
                                                         [this, observed_generation]()
                                                         {
                                                             return ((this->m_poll_generation != observed_generation) || !this->m_is_poll_active || this->m_is_destroying.load(std::memory_order_acquire));
                                                         });
            }
            else
            {
                std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
                return this->m_staged_message.has_value();
            }

            if (this->m_is_destroying.load(std::memory_order_acquire))
                return false;

            // Check if messages became available
            {
                std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
                if (this->m_staged_message.has_value())
                    return true;
            }

            // Check if caller deadline has expired
            if (this->now() >= caller_deadline)
                return false;

        } while (true);
    }

    std::optional<Message> CommunicationManager::pop_message()
    {
        this->m_arena.drain_deferred_reclamation_queue();

        std::optional<Message> message;
        {
            std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);

            if (this->m_staged_message.has_value())
            {
                message = std::move(this->m_staged_message);
                this->m_staged_message = std::nullopt;

                if (!this->m_backpressure_inbound_queue.empty())
                    this->m_staged_message = this->m_backpressure_inbound_queue.pop_front();
            }

            std::size_t const maximum_allowed = this->m_configuration.maximum_inbound_backpressure_queue_size();
            this->m_mesh_engine.drain_inbound_messages(
                [this, &message, maximum_allowed](Message &&completed_message) -> bool
                {
                    if (!message.has_value() && !this->m_staged_message.has_value())
                    {
                        message = std::move(completed_message);
                        return true;
                    }
                    if (!this->m_staged_message.has_value())
                    {
                        this->m_staged_message = std::move(completed_message);
                        return true;
                    }
                    if (this->m_backpressure_inbound_queue.size() < maximum_allowed)
                    {
                        this->m_backpressure_inbound_queue.push_back(std::move(completed_message));
                        return true;
                    }
                    return false;
                });
        }

        if (message.has_value())
            this->m_reactor.request_poll();

        bool is_staging_relaxed = false;
        {
            std::lock_guard<concurrency::Mutex> staging_lock(this->m_staging_mutex);
            is_staging_relaxed = (!this->m_staged_message.has_value() || (this->m_backpressure_inbound_queue.size() < this->m_configuration.maximum_inbound_backpressure_queue_size()));
        }
        if (is_staging_relaxed)
            this->m_mesh_engine.on_inbound_capacity_relaxed();

        return message;
    }

    void CommunicationManager::connect_to_peer(PeerEndpoint const &peer_endpoint)
    {
        std::unique_lock<concurrency::Mutex> poll_lock(this->m_poll_mutex);
        if (this->m_is_poll_active && !this->m_arena.is_reactor_thread())
        {
            std::lock_guard<concurrency::Mutex> operations_lock(this->m_pending_peer_operations_mutex);
            this->m_pending_connect_endpoints.push_back(peer_endpoint);
            this->m_reactor.request_poll();
        }
        else
        {
            this->m_mesh_engine.connect_to_peer(peer_endpoint);
        }
    }

    void CommunicationManager::connect_to_peer(std::string const &peer_address)
    {
        this->connect_to_peer(PeerEndpoint(peer_address));
    }

    void CommunicationManager::connect_to_peer(char const *peer_address)
    {
        if (peer_address != nullptr)
            this->connect_to_peer(PeerEndpoint(std::string(peer_address)));
    }

    std::size_t CommunicationManager::connected_peers_count() const noexcept
    {
        return this->m_mesh_engine.connected_peers_count();
    }

    NodeIdentifier const &CommunicationManager::node_identifier_bytes() const noexcept
    {
        return this->m_node_identifier_bytes;
    }

    std::chrono::steady_clock::time_point CommunicationManager::now() const noexcept
    {
        return (std::chrono::steady_clock::now() + std::chrono::milliseconds(this->m_simulated_clock_offset_milliseconds.load()));
    }

    uint64_t CommunicationManager::total_shared_memory_messages_received() const noexcept
    {
        return this->m_mesh_engine.total_shared_memory_messages_received();
    }
} // namespace sss::communication
