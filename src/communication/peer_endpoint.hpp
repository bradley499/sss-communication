#pragma once

#include "communication/peer_limit.hpp"

#include <cstdint>
#include <string>

namespace sss::communication
{
    /**
     * @brief Peer network endpoint descriptor.
     */
    class PeerEndpoint
    {
    public:
        /**
         * @brief Default constructor.
         */
        explicit PeerEndpoint();

        /**
         * @brief Construct from hostname and port with optional limit.
         * @param peer_hostname Hostname or IP address of the peer.
         * @param peer_port Port number of the peer.
         * @param peer_limit Directional subject limits for the peer.
         */
        explicit PeerEndpoint(std::string peer_hostname, uint16_t const peer_port, PeerLimit peer_limit = {});

        /**
         * @brief Construct from address string formatted as "hostname:port".
         * @param address Formatted host and port string.
         */
        explicit PeerEndpoint(std::string const &address);

        /**
         * @brief Construct from C-string formatted as "hostname:port".
         * @param address Formatted host and port C-string.
         */
        explicit PeerEndpoint(char const *address);

        /**
         * @brief Destructor.
         */
        ~PeerEndpoint() = default;

        /**
         * @brief Copy constructor.
         */
        PeerEndpoint(PeerEndpoint const &) = default;

        /**
         * @brief Copy assignment operator.
         */
        PeerEndpoint &operator=(PeerEndpoint const &) = default;

        /**
         * @brief Move constructor.
         */
        PeerEndpoint(PeerEndpoint &&) noexcept = default;

        /**
         * @brief Move assignment operator.
         */
        PeerEndpoint &operator=(PeerEndpoint &&) noexcept = default;

        /**
         * @brief Retrieve the configured hostname or IP string.
         * @returns Configured hostname string.
         */
        [[nodiscard]] std::string const &hostname() const noexcept;

        /**
         * @brief Retrieve the port number of the peer.
         * @returns Network port number.
         */
        [[nodiscard]] uint16_t port() const noexcept;

        /**
         * @brief Retrieve the directional subject limits for the peer.
         * @returns Subject limits structure.
         */
        [[nodiscard]] PeerLimit const &limit() const noexcept;

        /**
         * @brief Retrieve the resolved canonical IPv4 address string.
         * @returns Canonical IPv4 address string.
         */
        [[nodiscard]] std::string const &resolved_ip_address() const noexcept;

        /**
         * @brief Retrieve the canonical endpoint address formatted as "ip:port".
         * @returns Formatted canonical IPv4 address and port string.
         */
        [[nodiscard]] std::string canonical_address() const;

    private:
        /**
         * @brief Hostname or IP address of the peer as configured.
         */
        std::string m_hostname;

        /**
         * @brief Port number of the peer.
         */
        uint16_t m_port;

        /**
         * @brief Directional subject limits for the peer.
         */
        PeerLimit m_limit;

        /**
         * @brief Resolved canonical IPv4 address string of the peer.
         */
        std::string m_resolved_ip_address;
    };
} // namespace sss::communication
