#include "common/network_address_resolver.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/types.h>

#include <stdexcept>
#include <string>

namespace sss::utility
{
    std::string resolve_hostname_to_ipv4(std::string const &hostname)
    {
        if (hostname.empty())
            throw std::invalid_argument("Cannot resolve empty hostname");

        struct addrinfo address_hints{};
        address_hints.ai_family = AF_INET;
        address_hints.ai_socktype = SOCK_DGRAM;

        struct addrinfo *resolved_addresses = nullptr;
        int const result_code = getaddrinfo(hostname.c_str(), nullptr, &address_hints, &resolved_addresses);
        if (result_code != 0)
            throw std::invalid_argument("Failed to resolve hostname '" + hostname + "': " + gai_strerror(result_code));

        if ((resolved_addresses == nullptr) || (resolved_addresses->ai_addr == nullptr))
        {
            if (resolved_addresses != nullptr)
                freeaddrinfo(resolved_addresses);
            throw std::invalid_argument("Failed to acquire valid IPv4 socket address for hostname: " + hostname);
        }

        char ip_address_buffer[INET_ADDRSTRLEN] = {0};
        auto const *ipv4_socket_address = reinterpret_cast<struct sockaddr_in const *>(resolved_addresses->ai_addr);
        char const *conversion_result = inet_ntop(AF_INET, &(ipv4_socket_address->sin_addr), ip_address_buffer, sizeof(ip_address_buffer));

        freeaddrinfo(resolved_addresses);

        if (conversion_result == nullptr)
            throw std::invalid_argument("Failed to convert resolved address to string for hostname: " + hostname);

        return std::string(ip_address_buffer);
    }
    bool is_loopback_address(std::string_view const address) noexcept
    {
        if (address.empty() || (address == "127.0.0.1") || (address == "localhost") || (address == "::1") || (address == "[::1]") || (address == "0.0.0.0") || (address == "::") || (address == "[::]"))
            return true;

        if ((address.size() >= 2) && (address.front() == '[') && (address.back() == ']'))
        {
            std::string_view const unbracketed = address.substr(1, (address.size() - 2));
            return ((unbracketed == "::1") || (unbracketed == "::"));
        }

        return false;
    }

    std::string format_peer_address(std::string_view const host, uint16_t const port)
    {
        std::string const host_string(host);
        if ((host_string.find(':') != std::string::npos) && ((host_string.front() != '[') || (host_string.back() != ']')))
            return ("[" + host_string + "]:" + std::to_string(port));

        return (host_string + ":" + std::to_string(port));
    }
} // namespace sss::utility
