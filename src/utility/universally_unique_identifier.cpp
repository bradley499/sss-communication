#include "utility/universally_unique_identifier.hpp"

#include <openssl/rand.h>

#include <cctype>
#include <cstdio>
#include <fstream>
#include <optional>
#include <stdexcept>
#include <string>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Standard raw byte length of a UUID (16 bytes / 128 bits).
         */
        constexpr std::size_t UUID_BYTE_LENGTH = 16;

        /**
         * @brief Total number of hexadecimal characters in a formatted UUID (32 characters excluding hyphens).
         */
        constexpr std::size_t UUID_HEX_CHARACTER_COUNT = 32;

        /**
         * @brief Byte index containing the RFC 4122 version field.
         */
        constexpr std::size_t UUID_VERSION_BYTE_INDEX = 6;

        /**
         * @brief Bitmask preserving the lower nibble of the version byte.
         */
        constexpr uint8_t UUID_VERSION_MASK = 0x0F;

        /**
         * @brief Version 4 indicator bits (0100 0000 in upper nibble).
         */
        constexpr uint8_t UUID_VERSION_4_BITS = 0x40;

        /**
         * @brief Byte index containing the RFC 4122 variant field.
         */
        constexpr std::size_t UUID_VARIANT_BYTE_INDEX = 8;

        /**
         * @brief Bitmask preserving the lower 6 bits of the variant byte.
         */
        constexpr uint8_t UUID_VARIANT_MASK = 0x3F;

        /**
         * @brief Variant 1 (RFC 4122) indicator bits (1000 0000 in upper bits).
         */
        constexpr uint8_t UUID_VARIANT_1_BITS = 0x80;
    } // namespace

    NodeIdentifier generate_random_universally_unique_identifier()
    {
        NodeIdentifier random_bytes{};
        if (RAND_bytes(random_bytes.data(), static_cast<int>(random_bytes.size())) != 1)
        {
            std::ifstream urandom_stream("/dev/urandom", std::ios::binary);
            if (urandom_stream.is_open())
                urandom_stream.read(reinterpret_cast<char *>(random_bytes.data()), UUID_BYTE_LENGTH);
            if (!urandom_stream.good())
                throw std::runtime_error("Failed to acquire cryptographically secure random bytes");
        }

        // Set RFC 4122 version 4: bits 4 to 7 of byte 6 set to 0100 (0x40)
        random_bytes[UUID_VERSION_BYTE_INDEX] = static_cast<uint8_t>(((random_bytes[UUID_VERSION_BYTE_INDEX] & UUID_VERSION_MASK) | UUID_VERSION_4_BITS));
        // Set RFC 4122 variant 1: bits 6 to 7 of byte 8 set to 10 (0x80)
        random_bytes[UUID_VARIANT_BYTE_INDEX] = static_cast<uint8_t>(((random_bytes[UUID_VARIANT_BYTE_INDEX] & UUID_VARIANT_MASK) | UUID_VARIANT_1_BITS));

        return random_bytes;
    }

    NodeIdentifier get_machine_boot_identifier()
    {
        static NodeIdentifier const s_cached_boot_identifier = []() -> NodeIdentifier
        {
            auto try_parse_hex_file = [](std::string const &file_path) -> std::optional<NodeIdentifier>
            {
                std::ifstream input_stream(file_path);
                if (!input_stream.is_open())
                    return std::nullopt;

                std::string file_content;
                input_stream >> file_content;
                std::string hexadecimal_characters_only;
                for (char const character : file_content)
                    if (std::isxdigit(static_cast<unsigned char>(character)))
                        hexadecimal_characters_only.push_back(character);

                if (hexadecimal_characters_only.size() != UUID_HEX_CHARACTER_COUNT)
                    return std::nullopt;

                NodeIdentifier parsed_node_identifier{};
                for (std::size_t byte_index = 0; byte_index < UUID_BYTE_LENGTH; ++byte_index)
                {
                    unsigned int byte_value = 0;
                    std::sscanf(hexadecimal_characters_only.substr((byte_index * 2), 2).c_str(), "%02x", &byte_value);
                    parsed_node_identifier[byte_index] = static_cast<uint8_t>(byte_value);
                }
                return parsed_node_identifier;
            };

            auto boot_identifier = try_parse_hex_file("/proc/sys/kernel/random/boot_id");
            if (boot_identifier.has_value())
                return boot_identifier.value();

            auto machine_identifier = try_parse_hex_file("/etc/machine-id");
            if (machine_identifier.has_value())
                return machine_identifier.value();

            return generate_random_universally_unique_identifier();
        }();

        return s_cached_boot_identifier;
    }
} // namespace sss::communication
