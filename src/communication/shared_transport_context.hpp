#pragma once

#include <sss/communication/communication.hpp>

#include "communication/configuration.hpp"
#include "memory/memory_arena.hpp"
#include "memory/shared_memory_manager.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>

namespace sss::communication
{
    /**
     * @brief Shared transport context providing common infrastructure to modular communication subsystems.
     */
    class SharedTransportContext
    {
    public:
        /**
         * @brief Construct a shared transport context.
         * @param configuration Reference to active configuration.
         * @param arena Reference to primary memory arena.
         * @param node_identifier_bytes Const reference to local node identifier.
         * @param machine_boot_identifier Const reference to host machine boot identifier.
         * @param shared_memory_manager Const reference to shared memory manager unique pointer.
         * @param clock_provider Function returning current steady clock timestamp.
         */
        explicit SharedTransportContext(Configuration const &configuration, MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, NodeIdentifier const &machine_boot_identifier, std::unique_ptr<SharedMemoryManager> const &shared_memory_manager, std::function<std::chrono::steady_clock::time_point()> clock_provider);

        /**
         * @brief Destructor.
         */
        ~SharedTransportContext() = default;

        SharedTransportContext(SharedTransportContext const &) = delete;
        SharedTransportContext &operator=(SharedTransportContext const &) = delete;
        SharedTransportContext(SharedTransportContext &&) = delete;
        SharedTransportContext &operator=(SharedTransportContext &&) = delete;

        /**
         * @brief Get active configuration reference.
         * @returns Const reference to Configuration.
         */
        [[nodiscard]] Configuration const &configuration() const noexcept;

        /**
         * @brief Get primary memory arena reference.
         * @returns Reference to MemoryArena.
         */
        [[nodiscard]] MemoryArena &arena() noexcept;

        /**
         * @brief Get local node unique identifier bytes.
         * @returns Const reference to node identifier array.
         */
        [[nodiscard]] NodeIdentifier const &node_identifier_bytes() const noexcept;

        /**
         * @brief Get local machine boot identifier bytes.
         * @returns Const reference to machine boot identifier array.
         */
        [[nodiscard]] NodeIdentifier const &machine_boot_identifier() const noexcept;

        /**
         * @brief Get raw shared memory manager pointer.
         * @returns Pointer to SharedMemoryManager, or nullptr if disabled.
         */
        [[nodiscard]] SharedMemoryManager *shared_memory_manager() const noexcept;

        /**
         * @brief Query current monotonic clock timestamp.
         * @returns Monotonic time point.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point now() const;

    private:
        /**
         * @brief Reference to active configuration settings.
         */
        Configuration const &m_configuration;

        /**
         * @brief Reference to primary memory arena allocator.
         */
        MemoryArena &m_arena;

        /**
         * @brief Reference to local node binary identifier.
         */
        NodeIdentifier const &m_node_identifier_bytes;

        /**
         * @brief Reference to host machine kernel boot identifier.
         */
        NodeIdentifier const &m_machine_boot_identifier;

        /**
         * @brief Reference to shared memory IPC manager unique pointer.
         */
        std::unique_ptr<SharedMemoryManager> const &m_shared_memory_manager;

        /**
         * @brief Function returning current monotonic clock timestamp.
         */
        std::function<std::chrono::steady_clock::time_point()> m_clock_provider;
    };
} // namespace sss::communication
