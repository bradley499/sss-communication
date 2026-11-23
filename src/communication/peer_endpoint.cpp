#include "communication/peer_endpoint.hpp"

#include "utility/network_address_resolver.hpp"

#include <stdexcept>
#include <utility>

namespace sss::communication
{
    PeerEndpoint::PeerEndpoint()
        : m_hostname(),
          m_port(0),
          m_limit(),
          m_resolved_ip_address()
    {
    }

    PeerEndpoint::PeerEndpoint(std::string peer_hostname, uint16_t const peer_port, PeerLimit peer_limit)
        : m_hostname(std::move(peer_hostname)),
          m_port(peer_port),
          m_limit(std::move(peer_limit)),
          m_resolved_ip_address()
    {
        if ((this->m_hostname.size() >= 2) && (this->m_hostname.front() == '[') && (this->m_hostname.back() == ']'))
            this->m_hostname = this->m_hostname.substr(1, (this->m_hostname.size() - 2));

        if ((this->m_port != 0) && this->m_hostname.empty())
            throw std::invalid_argument("Peer hostname cannot be empty when port is specified");
        if (!this->m_hostname.empty() && (this->m_hostname.find(':') == std::string::npos))
            this->m_resolved_ip_address = utility::resolve_hostname_to_ipv4(this->m_hostname);
    }

    PeerEndpoint::PeerEndpoint(std::string const &address)
        : m_hostname(),
          m_port(0),
          m_limit(),
          m_resolved_ip_address()
    {
        if (address.empty())
            return;

        std::string port_string;
        if (address.front() == '[')
        {
            std::size_t const closing_bracket = address.find(']');
            if (closing_bracket == std::string::npos)
                throw std::invalid_argument("Malformed IPv6 address missing closing bracket in address: " + address);

            this->m_hostname = address.substr(1, (closing_bracket - 1));
            if (this->m_hostname.empty())
                throw std::invalid_argument("Peer hostname cannot be empty in address: " + address);

            if ((closing_bracket + 1) < address.size())
            {
                if (address[(closing_bracket + 1)] != ':')
                    throw std::invalid_argument("Malformed address following closing bracket in address: " + address);
                port_string = address.substr(closing_bracket + 2);
                if (port_string.empty())
                    throw std::invalid_argument("Peer port cannot be empty in address: " + address);
            }
        }
        else
        {
            std::size_t const colon_position = address.find(':');
            if (colon_position != std::string::npos)
            {
                this->m_hostname = address.substr(0, colon_position);
                if (this->m_hostname.empty())
                    throw std::invalid_argument("Peer hostname cannot be empty in address: " + address);
                port_string = address.substr(colon_position + 1);
                if (port_string.empty())
                    throw std::invalid_argument("Peer port cannot be empty in address: " + address);
            }
            else
            {
                this->m_hostname = address;
            }
        }

        if (!port_string.empty())
        {
            for (char const character : port_string)
                if ((character < '0') || (character > '9'))
                    throw std::invalid_argument("Invalid peer port in address: " + address);

            std::size_t parsed_characters = 0;
            unsigned long parsed_port = 0;
            try
            {
                parsed_port = std::stoul(port_string, &parsed_characters, 10);
            }
            catch (std::exception const &)
            {
                throw std::invalid_argument("Invalid peer port in address: " + address);
            }

            if ((parsed_characters != port_string.size()) || (parsed_port == 0) || (parsed_port > 65535UL))
                throw std::invalid_argument("Peer port out of valid range [1, 65535] in address: " + address);

            this->m_port = static_cast<uint16_t>(parsed_port);
        }

        if (!this->m_hostname.empty() && (this->m_hostname.find(':') == std::string::npos))
            this->m_resolved_ip_address = utility::resolve_hostname_to_ipv4(this->m_hostname);
    }

    PeerEndpoint::PeerEndpoint(char const *address)
        : PeerEndpoint(((address != nullptr) ? std::string(address) : std::string()))
    {
        if (address == nullptr)
            throw std::invalid_argument("Peer address pointer cannot be null");
    }

    std::string const &PeerEndpoint::hostname() const noexcept
    {
        return this->m_hostname;
    }

    uint16_t PeerEndpoint::port() const noexcept
    {
        return this->m_port;
    }

    PeerLimit const &PeerEndpoint::limit() const noexcept
    {
        return this->m_limit;
    }

    std::string const &PeerEndpoint::resolved_ip_address() const noexcept
    {
        return this->m_resolved_ip_address;
    }

    std::string PeerEndpoint::canonical_address() const
    {
        if (this->m_hostname.empty() && (this->m_port == 0))
            return {};

        std::string const &target_ip_address = (this->m_resolved_ip_address.empty() ? this->m_hostname : this->m_resolved_ip_address);

        if ((target_ip_address.find(':') != std::string::npos) && ((target_ip_address.front() != '[') || (target_ip_address.back() != ']')))
            return ("[" + target_ip_address + "]:" + std::to_string(this->m_port));

        return (target_ip_address + ":" + std::to_string(this->m_port));
    }
} // namespace sss::communication
