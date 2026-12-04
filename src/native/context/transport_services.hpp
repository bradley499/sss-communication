#pragma once

#include "context/native_mesh_core.hpp"
#include "core_types.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>

namespace sss::communication
{
    class Configuration;
    class NetworkReactor;
    class SharedMemoryManager;
    class SharedMemorySignalChannel;

    /**
     * @brief Lightweight non-owning bundle exposing core runtime services and monotonic time to mesh components.
     */
    class TransportServices
    {
    public:
        /**
         * @brief Construct a TransportServices view binding runtime subsystems.
         * @param configuration Immutable node configuration reference.
         * @param mesh_core Synchronized core framing and reassembly wrapper.
         * @param reactor Non-owning pointer to network reactor.
         * @param shared_memory_manager Owning unique pointer reference for shared memory arena.
         * @param clock_offset_milliseconds Optional atomic clock offset in milliseconds for monotonic time simulation.
         * @param machine_boot_identifier Local host machine boot identifier for shared memory signaling.
         * @param shared_memory_signal_channel Optional pointer to unique pointer holding shared memory signal channel.
         */
        explicit TransportServices(Configuration const &configuration, NativeMeshCore &mesh_core, NetworkReactor *const reactor, std::unique_ptr<SharedMemoryManager> const &shared_memory_manager, std::atomic<int64_t> const *const clock_offset_milliseconds = nullptr, NodeIdentifier const &machine_boot_identifier = {}, std::unique_ptr<SharedMemorySignalChannel> const *const shared_memory_signal_channel = nullptr) noexcept
            : m_configuration(configuration),
              m_mesh_core(mesh_core),
              m_reactor(reactor),
              m_shared_memory_manager(shared_memory_manager),
              m_clock_offset_milliseconds(clock_offset_milliseconds),
              m_machine_boot_identifier(machine_boot_identifier),
              m_shared_memory_signal_channel(shared_memory_signal_channel)
        {
        }

        /**
         * @brief Default destructor.
         */
        ~TransportServices() = default;

        TransportServices(TransportServices const &) = delete;
        TransportServices &operator=(TransportServices const &) = delete;
        TransportServices(TransportServices &&) = delete;
        TransportServices &operator=(TransportServices &&) = delete;

        /**
         * @brief Access immutable runtime configuration.
         * @returns Const reference to Configuration.
         */
        [[nodiscard]] Configuration const &configuration() const noexcept
        {
            return this->m_configuration;
        }

        /**
         * @brief Access mutable synchronized NativeMeshCore wrapper.
         * @returns Reference to NativeMeshCore.
         */
        [[nodiscard]] NativeMeshCore &mesh_core() noexcept
        {
            return this->m_mesh_core;
        }

        /**
         * @brief Access immutable synchronized NativeMeshCore wrapper.
         * @returns Const reference to NativeMeshCore.
         */
        [[nodiscard]] NativeMeshCore const &mesh_core() const noexcept
        {
            return this->m_mesh_core;
        }

        /**
         * @brief Access the network reactor instance.
         * @returns Mutable reference to NetworkReactor.
         */
        [[nodiscard]] NetworkReactor &reactor() noexcept
        {
            return *this->m_reactor;
        }

        /**
         * @brief Access nullable raw pointer to the network reactor instance.
         * @returns Pointer to NetworkReactor, or nullptr if unbound.
         */
        [[nodiscard]] NetworkReactor *reactor_pointer() const noexcept
        {
            return this->m_reactor;
        }

        /**
         * @brief Access the 16-byte local node identifier.
         * @returns Const reference to local binary node identifier.
         */
        [[nodiscard]] NodeIdentifier const &node_identifier_bytes() const noexcept
        {
            return this->m_mesh_core.local_node_identifier();
        }

        /**
         * @brief Access the local machine boot identifier.
         * @returns Const reference to machine boot identifier.
         */
        [[nodiscard]] NodeIdentifier const &machine_boot_identifier() const noexcept
        {
            return this->m_machine_boot_identifier;
        }

        /**
         * @brief Access the local shared memory arena manager if active.
         * @returns Pointer to SharedMemoryManager, or nullptr if disabled.
         */
        [[nodiscard]] SharedMemoryManager *shared_memory_manager() const noexcept
        {
            return this->m_shared_memory_manager.get();
        }

        /**
         * @brief Access the local shared memory AF_UNIX signal channel if active.
         * @returns Pointer to SharedMemorySignalChannel, or nullptr if disabled.
         */
        [[nodiscard]] SharedMemorySignalChannel *shared_memory_signal_channel() const noexcept
        {
            return ((this->m_shared_memory_signal_channel != nullptr) ? this->m_shared_memory_signal_channel->get() : nullptr);
        }

        /**
         * @brief Return current steady clock timestamp adjusted by optional test simulation offset.
         * @returns Current steady_clock timestamp.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point now() const noexcept
        {
            int64_t const offset_milliseconds = ((this->m_clock_offset_milliseconds != nullptr) ? this->m_clock_offset_milliseconds->load(std::memory_order_relaxed) : 0);
            return (std::chrono::steady_clock::now() + std::chrono::milliseconds(offset_milliseconds));
        }

    private:
        /**
         * @brief Immutable runtime configuration reference.
         */
        Configuration const &m_configuration;

        /**
         * @brief Reference to synchronized core wrapper.
         */
        NativeMeshCore &m_mesh_core;

        /**
         * @brief Non-owning pointer to network reactor.
         */
        NetworkReactor *m_reactor;

        /**
         * @brief Reference to unique pointer managing optional shared memory arena.
         */
        std::unique_ptr<SharedMemoryManager> const &m_shared_memory_manager;

        /**
         * @brief Optional atomic simulation clock offset in milliseconds.
         */
        std::atomic<int64_t> const *m_clock_offset_milliseconds;

        /**
         * @brief Local host machine boot identifier for shared memory socket scoping.
         */
        NodeIdentifier const &m_machine_boot_identifier;

        /**
         * @brief Optional pointer to unique pointer holding shared memory AF_UNIX signal channel.
         */
        std::unique_ptr<SharedMemorySignalChannel> const *m_shared_memory_signal_channel;
    };
} // namespace sss::communication
