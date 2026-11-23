#pragma once

#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Strongly typed numeric endpoint identifier.
     *
     * Decouples messaging, routing, and reassembly layers from raw OS or network library pointers.
     */
    enum class EndpointIdentifier : uint32_t
    {
        /**
         * @brief Represents an unassigned or invalid endpoint handle.
         */
        INVALID = 0,

        /**
         * @brief Reserved identifier representing the local node self-endpoint.
         */
        LOCAL_NODE = 1
    };
} // namespace sss::communication
