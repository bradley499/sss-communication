#pragma once

#include <sss/communication/communication.hpp>

#include <array>
#include <cstdint>

namespace sss::communication
{

    /**
     * @brief Generate a cryptographically secure random version 4 Universally Unique Identifier.
     * @returns A 16-byte NodeIdentifier with version 4 and variant 1 bits set.
     */
    [[nodiscard]] NodeIdentifier generate_random_universally_unique_identifier();

    /**
     * @brief Acquire host machine kernel boot identifier.
     * @returns A 16-byte NodeIdentifier representing the host kernel boot instance.
     */
    [[nodiscard]] NodeIdentifier get_machine_boot_identifier();
} // namespace sss::communication
