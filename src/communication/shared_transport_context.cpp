#include "communication/shared_transport_context.hpp"

namespace sss::communication
{
    SharedTransportContext::SharedTransportContext(Configuration const &configuration, MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, NodeIdentifier const &machine_boot_identifier, std::unique_ptr<SharedMemoryManager> const &shared_memory_manager, std::function<std::chrono::steady_clock::time_point()> clock_provider)
        : m_configuration(configuration),
          m_arena(arena),
          m_node_identifier_bytes(node_identifier_bytes),
          m_machine_boot_identifier(machine_boot_identifier),
          m_shared_memory_manager(shared_memory_manager),
          m_clock_provider(std::move(clock_provider))
    {
    }

    Configuration const &SharedTransportContext::configuration() const noexcept
    {
        return this->m_configuration;
    }

    MemoryArena &SharedTransportContext::arena() noexcept
    {
        return this->m_arena;
    }

    NodeIdentifier const &SharedTransportContext::node_identifier_bytes() const noexcept
    {
        return this->m_node_identifier_bytes;
    }

    NodeIdentifier const &SharedTransportContext::machine_boot_identifier() const noexcept
    {
        return this->m_machine_boot_identifier;
    }

    SharedMemoryManager *SharedTransportContext::shared_memory_manager() const noexcept
    {
        return this->m_shared_memory_manager.get();
    }

    std::chrono::steady_clock::time_point SharedTransportContext::now() const
    {
        if (this->m_clock_provider)
            return this->m_clock_provider();
        return std::chrono::steady_clock::now();
    }
} // namespace sss::communication
