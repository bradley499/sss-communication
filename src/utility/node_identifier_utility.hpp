#pragma once

#include <sss/communication/communication.hpp>

#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Check whether a binary node identifier contains only zeroes.
     * @param identifier Binary node identifier to inspect.
     * @returns True if all bytes are zero, false otherwise.
     */
    [[nodiscard]] inline bool is_node_identifier_empty(NodeIdentifier const &identifier) noexcept
    {
        for (uint8_t const byte_value : identifier)
            if (byte_value != 0)
                return false;
        return true;
    }
} // namespace sss::communication
