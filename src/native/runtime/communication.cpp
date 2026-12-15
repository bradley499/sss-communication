#include "runtime/communication_manager.hpp"
#include <sss/communication/communication.hpp>

namespace sss::communication
{
    Communication::Communication(std::filesystem::path const &configuration_file_path)
        : m_manager(std::make_unique<CommunicationManager>(configuration_file_path))
    {
    }

    Communication::~Communication()
    {
    }

    bool Communication::broadcast(std::string_view const subject, std::string_view const payload, ReliabilityMode const reliability_mode)
    {
        if (this->m_manager == nullptr)
            return false;
        return this->m_manager->broadcast(subject, reinterpret_cast<uint8_t const *>(payload.data()), payload.size(), reliability_mode);
    }

    bool Communication::broadcast(std::string_view const subject, std::vector<uint8_t> const &payload, ReliabilityMode const reliability_mode)
    {
        if (this->m_manager == nullptr)
            return false;
        return this->m_manager->broadcast(subject, payload.data(), payload.size(), reliability_mode);
    }

    bool Communication::broadcast(std::string_view const subject, void const *data, std::size_t const size, ReliabilityMode const reliability_mode)
    {
        if (this->m_manager == nullptr)
            return false;
        return this->m_manager->broadcast(subject, static_cast<uint8_t const *>(data), size, reliability_mode);
    }

    bool Communication::process(uint32_t const timeout_milliseconds)
    {
        if (this->m_manager == nullptr)
            return false;
        return this->m_manager->process(timeout_milliseconds);
    }

    std::optional<Message> Communication::pop_message()
    {
        if (this->m_manager == nullptr)
            return std::nullopt;
        return this->m_manager->pop_message();
    }

    NodeIdentifier Communication::node_identifier() const noexcept
    {
        if (this->m_manager == nullptr)
            return {};
        return this->m_manager->node_identifier_bytes();
    }

    CertificateHashSnapshot Communication::certificate_hash() const
    {
        if (this->m_manager == nullptr)
            return {};
        return this->m_manager->certificate_hash();
    }

    std::string Communication::certificate_hash_json() const
    {
        if (this->m_manager == nullptr)
            return std::string("{\"self_signed\":false,\"hash\":null}");
        return this->m_manager->certificate_hash_json();
    }

} // namespace sss::communication
