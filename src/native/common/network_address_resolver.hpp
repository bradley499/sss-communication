#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace sss::utility
{
    /**
     * @brief Resolve a hostname string to an IPv4 dotted-decimal string.
     * @param hostname Target hostname or IPv4 literal.
     * @returns Resolved IPv4 address string, or empty string if resolution fails.
     */
    [[nodiscard]] std::string resolve_hostname_to_ipv4(std::string const &hostname);

    /**
     * @brief Check whether an address string refers to a loopback or local wildcard address.
     * @param address Hostname, IP string, or bracketed IPv6 literal.
     * @returns True if the address represents loopback or unspecified local binding.
     */
    [[nodiscard]] bool is_loopback_address(std::string_view const address) noexcept;

    /**
     * @brief Format host address and TCP port number into standard RFC 3986 host:port notation.
     * @param host Hostname, IPv4 address, or IPv6 address.
     * @param port Port number.
     * @returns Formatted host:port string with brackets around unbracketed IPv6 addresses.
     */
    [[nodiscard]] std::string format_peer_address(std::string_view const host, uint16_t const port);
} // namespace sss::utility
