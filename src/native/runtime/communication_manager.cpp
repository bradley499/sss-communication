#include "runtime/communication_manager.hpp"

#include "common/universally_unique_identifier.hpp"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <thread>

namespace
{
    /**
     * @brief Encode binary bytes into standard RFC 4648 Base64 text.
     * @param input_bytes Pointer to raw binary input bytes.
     * @param input_length Number of bytes to encode.
     * @returns Base64-encoded ASCII string.
     */
    [[nodiscard]] std::string encode_base64(uint8_t const *const input_bytes, std::size_t const input_length)
    {
        static char const *const base64_alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        std::string encoded;
        if ((input_bytes == nullptr) || (input_length == 0U))
            return encoded;

        encoded.reserve((((input_length + 2U) / 3U) * 4U));
        for (std::size_t byte_index = 0U; byte_index < input_length; byte_index += 3U)
        {
            uint32_t const octet_zero = static_cast<uint32_t>(input_bytes[byte_index]);
            uint32_t const octet_one = (((byte_index + 1U) < input_length) ? static_cast<uint32_t>(input_bytes[(byte_index + 1U)]) : 0U);
            uint32_t const octet_two = (((byte_index + 2U) < input_length) ? static_cast<uint32_t>(input_bytes[(byte_index + 2U)]) : 0U);
            uint32_t const packed_triple = ((octet_zero << 16U) | (octet_one << 8U) | octet_two);

            encoded.push_back(base64_alphabet[((packed_triple >> 18U) & 0x3FU)]);
            encoded.push_back(base64_alphabet[((packed_triple >> 12U) & 0x3FU)]);
            encoded.push_back((((byte_index + 1U) < input_length) ? base64_alphabet[((packed_triple >> 6U) & 0x3FU)] : '='));
            encoded.push_back((((byte_index + 2U) < input_length) ? base64_alphabet[(packed_triple & 0x3FU)] : '='));
        }
        return encoded;
    }
} // namespace

namespace sss::communication
{
    CommunicationManager::CommunicationManager(std::filesystem::path const &configuration_file_path)
        : CommunicationManager(Configuration(configuration_file_path))
    {
    }

    CommunicationManager::CommunicationManager(Configuration configuration)
        : m_configuration(std::move(configuration)),
          m_shared_memory_manager(nullptr),
          m_machine_boot_identifier(get_machine_boot_identifier()),
          m_shared_memory_signal_channel(nullptr),
          m_mesh_core(this->m_configuration, generate_random_universally_unique_identifier()),
          m_reactor(this->m_configuration.tls_certificate_path(), this->m_configuration.tls_private_key_path()),
          m_transport_context(this->m_configuration, this->m_mesh_core, this->m_reactor, this->m_shared_memory_manager, &this->m_simulated_clock_offset_milliseconds, this->m_machine_boot_identifier, &this->m_shared_memory_signal_channel),
          m_mesh_engine(this->m_transport_context, this),
          m_staged_message(std::nullopt),
          m_backpressure_inbound_queue(this->m_configuration.maximum_inbound_backpressure_queue_size()),
          m_staged_during_current_poll(false),
          m_scheduled_event_manager(),
          m_simulated_clock_offset_milliseconds(0),
          m_active_direct_message_output(nullptr),
          m_active_track_poll_staging(true),
          m_boundary_mutex(),
          m_poll_mutex(),
          m_poll_condition_variable(),
          m_is_poll_active(false),
          m_poll_leader_thread_identifier(std::thread::id{}),
          m_poll_generation(0),
          m_active_poll_deadline(),
          m_is_destroying(false),
          m_pending_connect_endpoints(),
          m_pending_disconnect_instances(),
          m_pending_broadcasts()
    {
        this->m_reactor.verify_tls_backend();
        this->m_reactor.set_event_listener(&this->m_mesh_engine);

        try
        {
            if (this->m_configuration.prefer_shared_memory())
            {
                try
                {
                    this->m_shared_memory_manager = std::make_unique<SharedMemoryManager>(this->m_mesh_core.local_node_identifier(), this->m_configuration.arena_size_bytes(), this->m_configuration.shared_memory_lease_timeout_milliseconds());
                    this->m_shared_memory_signal_channel = std::make_unique<SharedMemorySignalChannel>(this->m_mesh_core.local_node_identifier(), this->m_machine_boot_identifier);
                    if (!this->m_shared_memory_manager->is_valid() || !this->m_shared_memory_signal_channel->is_valid())
                    {
                        this->m_shared_memory_signal_channel.reset();
                        this->m_shared_memory_manager.reset();
                    }
                }
                catch (...)
                {
                    this->m_shared_memory_signal_channel.reset();
                    this->m_shared_memory_manager.reset();
                }
            }

            this->m_reactor.initialize(this->m_configuration.listen_port(), this->m_configuration.buffer_size_bytes(), this->m_configuration.listen_address());

            if ((this->m_shared_memory_signal_channel != nullptr) && this->m_shared_memory_signal_channel->is_valid())
            {
                (void)this->m_reactor.register_raw_file_descriptor(this->m_shared_memory_signal_channel->file_descriptor(),
                                                                   [this]()
                                                                   {
                                                                       this->m_mesh_engine.service_shared_memory_signals();
                                                                   });
            }

            for (PeerEndpoint const &peer_endpoint : this->m_configuration.known_peers())
                this->connect_to_peer(peer_endpoint);

            this->initialize_scheduled_events();
        }
        catch (...)
        {
            this->m_is_destroying.store(true, std::memory_order_release);
            this->m_reactor.destroy();
            this->m_shared_memory_signal_channel.reset();
            this->m_shared_memory_manager.reset();
            throw;
        }
    }

    CommunicationManager::~CommunicationManager()
    {
        this->m_is_destroying.store(true, std::memory_order_release);
        this->m_reactor.request_poll();

        {
            std::unique_lock<std::mutex> poll_lock(this->m_poll_mutex);
            this->m_poll_condition_variable.wait(poll_lock,
                                                 [this]()
                                                 {
                                                     return !this->m_is_poll_active.load(std::memory_order_acquire);
                                                 });
            this->m_poll_condition_variable.notify_all();
        }

        this->m_scheduled_event_manager.clear();
        this->m_reactor.destroy();
    }

    void CommunicationManager::initialize_scheduled_events()
    {
        // 1. Periodic in-memory TLS certificate swap / expiration check (every 5 seconds; disk polling runs on background thread)
        this->m_scheduled_event_manager.schedule_periodic(std::chrono::seconds(5),
                                                          [this](std::chrono::steady_clock::time_point const current_timestamp)
                                                          {
                                                              if (!this->m_reactor.rotate_tls_certificate_if_needed(current_timestamp))
                                                                  this->m_is_destroying.store(true, std::memory_order_release);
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

        if (((payload_size > 0U) && (payload_data == nullptr)) || (payload_size > this->m_configuration.maximum_message_size_bytes()))
            return false;

        if (this->m_is_destroying.load(std::memory_order_acquire))
            return false;

        std::unique_lock<std::mutex> poll_lock(this->m_poll_mutex);
        if (this->m_is_destroying.load(std::memory_order_acquire))
            return false;

        if (this->m_is_poll_active.load(std::memory_order_acquire) && this->is_poll_leader_thread())
        {
            poll_lock.unlock();
            return this->m_mesh_engine.broadcast(std::string(subject), payload_data, payload_size, reliability_mode);
        }

        if (!this->m_is_poll_active.load(std::memory_order_acquire))
        {
            this->m_is_poll_active.store(true, std::memory_order_release);
            this->m_poll_leader_thread_identifier.store(std::this_thread::get_id(), std::memory_order_release);
            poll_lock.unlock();

            bool broadcast_accepted = false;
            try
            {
                broadcast_accepted = this->m_mesh_engine.broadcast(std::string(subject), payload_data, payload_size, reliability_mode);

                // Drain any concurrent broadcasts queued while we held leadership before releasing ownership.
                while (true)
                {
                    std::vector<PendingBroadcast> queued_broadcasts;
                    poll_lock.lock();
                    {
                        std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
                        if (this->m_pending_broadcasts.empty())
                        {
                            this->release_leader_poll_state(poll_lock);
                            return broadcast_accepted;
                        }
                        queued_broadcasts.swap(this->m_pending_broadcasts);
                    }
                    poll_lock.unlock();

                    for (PendingBroadcast const &pending : queued_broadcasts)
                        (void)this->m_mesh_engine.broadcast(pending.subject, pending.payload.data(), pending.payload.size(), pending.reliability_mode);
                }
            }
            catch (...)
            {
                this->release_leader_poll_state(poll_lock);
                throw;
            }
        }

        poll_lock.unlock();

        // Another thread is actively running the reactor; copy payload outside locks and hand off under m_boundary_mutex.
        PendingBroadcast pending_broadcast;
        pending_broadcast.subject.assign(subject.data(), subject.size());
        if (payload_size > 0U)
            pending_broadcast.payload.assign(payload_data, (payload_data + payload_size));
        pending_broadcast.reliability_mode = reliability_mode;

        {
            std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
            if (this->m_pending_broadcasts.size() >= this->m_configuration.maximum_outbound_queue_depth())
                return false;
            this->m_pending_broadcasts.push_back(std::move(pending_broadcast));
        }

        this->m_reactor.request_poll();
        return true;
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

    void CommunicationManager::process_pending_boundary_operations()
    {
        std::vector<PeerEndpoint> pending_connect_endpoints;
        std::vector<core::TransportHandle> pending_disconnect_instances;
        std::vector<PendingBroadcast> pending_broadcasts;
        {
            std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
            pending_connect_endpoints.swap(this->m_pending_connect_endpoints);
            pending_disconnect_instances.swap(this->m_pending_disconnect_instances);
            pending_broadcasts.swap(this->m_pending_broadcasts);
        }
        for (auto const &endpoint : pending_connect_endpoints)
            this->m_mesh_engine.connect_to_peer(endpoint);
        for (core::TransportHandle const transport_handle : pending_disconnect_instances)
            this->m_mesh_engine.disconnect_peer(transport_handle);
        for (PendingBroadcast const &pending : pending_broadcasts)
            (void)this->m_mesh_engine.broadcast(pending.subject, pending.payload.data(), pending.payload.size(), pending.reliability_mode);
    }

    bool CommunicationManager::execute_poll_pass(uint32_t const timeout_milliseconds)
    {
        this->m_staged_during_current_poll.store(false, std::memory_order_release);

        // Return any off-thread retired core message slots back to MeshCore before servicing passes
        this->m_mesh_core.flush_retired_buffers();

        // Process pending peer connect, disconnect, and broadcast operations
        this->process_pending_boundary_operations();

        // Resume any flow-controlled streams if arena saturation has relaxed
        this->m_mesh_engine.on_inbound_capacity_relaxed();

        // Service pending transmissions (shared memory retries, acknowledgments, and deferred reliable relays)
        this->m_mesh_engine.service_pending_transmissions();

        // Dispatch scheduled recurring tasks
        this->m_scheduled_event_manager.dispatch_due_events(this->now());
        if (this->m_is_destroying.load(std::memory_order_acquire))
        {
            this->m_scheduled_event_manager.clear();
            this->m_reactor.destroy();
            this->m_shared_memory_signal_channel.reset();
            this->m_shared_memory_manager.reset();
            return false;
        }

        // Reactor event loop pass
        if (this->m_reactor.context() != nullptr)
        {
            int service_result = 0;
            do
            {
                service_result = this->m_reactor.service(static_cast<int>(timeout_milliseconds));
            } while ((service_result < 0) && errno == EINTR);
        }

        // Process any boundary operations queued during reactor service pass
        this->process_pending_boundary_operations();

        // Drain any remaining local shared memory signals before sequence reclamation and inbound staging
        this->m_mesh_engine.service_shared_memory_signals();

        // Reclaim unreferenced active replay sequences
        this->m_mesh_engine.reclaim_unreferenced_sequences();

        // Drain completed inbound messages into staging buffer and unpause streams when clear
        this->drain_inbound_to_staging(nullptr, true);

        return this->m_staged_during_current_poll.load(std::memory_order_acquire);
    }

    void CommunicationManager::on_inbound_message(Message &&inbound_message, core::TransportHandle const stream_handle)
    {
        std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
        if ((this->m_active_direct_message_output != nullptr) && !this->m_active_direct_message_output->has_value() && !this->m_staged_message.has_value())
        {
            *this->m_active_direct_message_output = std::move(inbound_message);
            return;
        }

        if (!this->m_staged_message.has_value())
        {
            this->m_staged_message = std::move(inbound_message);
            if (this->m_active_track_poll_staging)
                this->m_staged_during_current_poll.store(true, std::memory_order_release);
            return;
        }

        if (this->m_backpressure_inbound_queue.size() < this->m_configuration.maximum_inbound_backpressure_queue_size())
            this->m_backpressure_inbound_queue.push_back(std::move(inbound_message));
        else if (stream_handle != core::TransportHandle::INVALID)
            this->m_reactor.pause_stream(stream_handle);
    }

    bool CommunicationManager::can_accept_inbound_message() const noexcept
    {
        std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
        return (!this->m_staged_message.has_value() || (this->m_backpressure_inbound_queue.size() < this->m_configuration.maximum_inbound_backpressure_queue_size()));
    }

    void CommunicationManager::drain_inbound_to_staging(std::optional<Message> *direct_message_output, bool const track_poll_staging)
    {
        this->m_active_direct_message_output = direct_message_output;
        this->m_active_track_poll_staging = track_poll_staging;
        this->m_mesh_engine.drain_inbound_messages();
        this->m_active_direct_message_output = nullptr;
        this->m_active_track_poll_staging = true;

        if (direct_message_output == nullptr)
        {
            std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
            if (!this->m_staged_message.has_value() && !this->m_backpressure_inbound_queue.empty())
            {
                this->m_staged_message = this->m_backpressure_inbound_queue.pop_front();
                if (track_poll_staging)
                    this->m_staged_during_current_poll.store(true, std::memory_order_release);
            }
        }
    }

    bool CommunicationManager::is_poll_leader_thread() const noexcept
    {
        return (std::this_thread::get_id() == this->m_poll_leader_thread_identifier.load(std::memory_order_acquire));
    }

    void CommunicationManager::release_leader_poll_state(std::unique_lock<std::mutex> &poll_lock) noexcept
    {
        if (!poll_lock.owns_lock())
            poll_lock.lock();
        this->m_poll_leader_thread_identifier.store(std::thread::id{}, std::memory_order_release);
        this->m_is_poll_active.store(false, std::memory_order_release);
        ++this->m_poll_generation;
        this->m_poll_condition_variable.notify_all();
    }

    bool CommunicationManager::process(uint32_t const timeout_milliseconds)
    {
        if (this->m_is_destroying.load(std::memory_order_acquire))
            return false;

        auto const start_time = this->now();
        auto const caller_deadline = ((timeout_milliseconds > 0) ? (start_time + std::chrono::milliseconds(timeout_milliseconds)) : start_time);

        std::unique_lock<std::mutex> poll_lock(this->m_poll_mutex);

        // Leader / Follower loop
        do
        {
            if (this->m_is_destroying.load(std::memory_order_acquire))
                return false;

            if (!this->m_is_poll_active.load(std::memory_order_acquire))
            {
                // Become the active leader poller
                this->m_is_poll_active.store(true, std::memory_order_release);
                this->m_active_poll_deadline = caller_deadline;
                this->m_poll_leader_thread_identifier.store(std::this_thread::get_id(), std::memory_order_release);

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
                            std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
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

                std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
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
                    std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
                    return this->m_staged_message.has_value();
                }

                this->m_poll_condition_variable.wait_for(poll_lock, wait_duration,
                                                         [this, observed_generation]()
                                                         {
                                                             return ((this->m_poll_generation != observed_generation) || !this->m_is_poll_active.load(std::memory_order_acquire) || this->m_is_destroying.load(std::memory_order_acquire));
                                                         });
            }
            else
            {
                std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
                return this->m_staged_message.has_value();
            }

            if (this->m_is_destroying.load(std::memory_order_acquire))
                return false;

            // Check if messages became available
            {
                std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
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
        std::optional<Message> message;
        {
            std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);

            if (this->m_staged_message.has_value())
            {
                message = std::move(this->m_staged_message);
                this->m_staged_message = std::nullopt;

                if (!this->m_backpressure_inbound_queue.empty())
                    this->m_staged_message = this->m_backpressure_inbound_queue.pop_front();
            }
        }

        std::unique_lock<std::mutex> poll_lock(this->m_poll_mutex);
        if (!this->m_is_poll_active.load(std::memory_order_acquire) && !this->m_is_destroying.load(std::memory_order_acquire))
        {
            this->m_is_poll_active.store(true, std::memory_order_release);
            this->m_poll_leader_thread_identifier.store(std::this_thread::get_id(), std::memory_order_release);
            poll_lock.unlock();

            try
            {
                this->drain_inbound_to_staging(&message, false);

                bool is_staging_relaxed = false;
                std::size_t const maximum_allowed = this->m_configuration.maximum_inbound_backpressure_queue_size();
                {
                    std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
                    is_staging_relaxed = (!this->m_staged_message.has_value() || (this->m_backpressure_inbound_queue.size() < maximum_allowed));
                }
                if (is_staging_relaxed)
                    this->m_mesh_engine.on_inbound_capacity_relaxed();
            }
            catch (...)
            {
                this->release_leader_poll_state(poll_lock);
                throw;
            }

            this->release_leader_poll_state(poll_lock);
        }
        else
        {
            poll_lock.unlock();
            this->m_reactor.request_poll();
        }

        if (message.has_value())
            this->m_reactor.request_poll();

        return message;
    }

    void CommunicationManager::connect_to_peer(PeerEndpoint const &peer_endpoint)
    {
        if (this->m_is_destroying.load(std::memory_order_acquire))
            return;

        std::unique_lock<std::mutex> poll_lock(this->m_poll_mutex);
        if (this->m_is_poll_active.load(std::memory_order_acquire) && !this->is_poll_leader_thread())
        {
            std::lock_guard<std::mutex> boundary_lock(this->m_boundary_mutex);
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
        return this->m_mesh_core.local_node_identifier();
    }

    CertificateHashSnapshot CommunicationManager::certificate_hash() const
    {
        bool const self_signed = this->m_reactor.tls_credentials().is_self_signed();
        if (this->m_is_destroying.load(std::memory_order_acquire))
            return CertificateHashSnapshot{self_signed, std::nullopt};

        return CertificateHashSnapshot{self_signed, this->m_reactor.current_certificate_hash()};
    }

    std::string CommunicationManager::certificate_hash_json() const
    {
        CertificateHashSnapshot const snapshot = this->certificate_hash();
        std::string json_payload = (snapshot.self_signed ? "{\"self_signed\":true,\"hash\":" : "{\"self_signed\":false,\"hash\":");
        if (snapshot.hash.has_value())
        {
            CertificateHash const &active_hash = snapshot.hash.value();
            json_payload.push_back('"');
            json_payload += encode_base64(active_hash.data(), active_hash.size());
            json_payload.push_back('"');
        }
        else
        {
            json_payload += "null";
        }
        json_payload.push_back('}');
        return json_payload;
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
