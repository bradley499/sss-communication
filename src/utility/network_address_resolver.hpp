#pragma once

#include <string>

namespace sss::utility
{
    /**
     * @brief Resolve a network hostname or IPv4 literal to a canonical IPv4 address string.
     * @param hostname The network hostname or IPv4 literal string to resolve.
     * @returns Canonical IPv4 address string in dotted-decimal format.
     * @throws std::invalid_argument If the hostname is empty, or if address resolution fails.
     */
    [[nodiscard]] std::string resolve_hostname_to_ipv4(std::string const &hostname);
} // namespace sss::utility
