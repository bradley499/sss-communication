#include "framing/variable_length_integer_codec.hpp"

namespace sss::communication::core::variable_length_integer_codec
{
    namespace
    {
        /**
         * @brief Bitmask indicating whether additional continuation bytes follow (MSB set: 0x80).
         */
        constexpr uint8_t VARINT_CONTINUATION_BIT = 0x80;

        /**
         * @brief Bitmask for payload data bits within each varint byte (7 bits: 0x7F).
         */
        constexpr uint8_t VARINT_DATA_MASK = 0x7F;

        /**
         * @brief Number of payload data bits encoded per varint byte (7 bits).
         */
        constexpr uint32_t VARINT_BITS_PER_BYTE = 7;

        /**
         * @brief Maximum number of bytes allowed for a 32-bit varint before detecting corrupt input.
         */
        constexpr std::size_t VARINT_MAXIMUM_32BIT_BYTES = 5;

        /**
         * @brief Maximum number of bytes allowed for a 64-bit varint before detecting corrupt input.
         */
        constexpr std::size_t VARINT_MAXIMUM_64BIT_BYTES = 10;

        /**
         * @brief Maximum numerical value representable in a 32-bit unsigned integer.
         */
        constexpr uint64_t MAXIMUM_UINT32_VALUE = 0xFFFFFFFFULL;
    } // namespace

    std::size_t encoded_size_uint32(uint32_t const value) noexcept
    {
        std::size_t byte_count = 0;
        uint32_t working_value = value;
        while (working_value >= VARINT_CONTINUATION_BIT)
        {
            ++byte_count;
            working_value >>= VARINT_BITS_PER_BYTE;
        }
        return (byte_count + 1);
    }

    std::size_t encode_uint32(uint8_t *target, uint32_t const value) noexcept
    {
        if (target == nullptr)
            return 0;
        uint8_t *write_pointer = target;
        uint32_t working_value = value;
        while (working_value >= VARINT_CONTINUATION_BIT)
        {
            *write_pointer++ = static_cast<uint8_t>(((working_value & VARINT_DATA_MASK) | VARINT_CONTINUATION_BIT));
            working_value >>= VARINT_BITS_PER_BYTE;
        }
        *write_pointer++ = static_cast<uint8_t>(working_value);
        return static_cast<std::size_t>((write_pointer - target));
    }

    VarintDecodeStatus decode_uint32(uint8_t const *source, std::size_t const length, uint32_t &value, std::size_t &bytes_consumed) noexcept
    {
        if ((source == nullptr) && (length > 0))
        {
            value = 0;
            bytes_consumed = 0;
            return VarintDecodeStatus::INVALID_ARGUMENT;
        }
        uint64_t decoded_sixty_four_bit_value = 0;
        VarintDecodeStatus const decode_status = decode_uint64(source, length, decoded_sixty_four_bit_value, bytes_consumed);
        if (decode_status == VarintDecodeStatus::SUCCESS)
        {
            if ((decoded_sixty_four_bit_value > MAXIMUM_UINT32_VALUE) || (bytes_consumed > VARINT_MAXIMUM_32BIT_BYTES))
                return VarintDecodeStatus::OVERFLOW_ERROR;
            value = static_cast<uint32_t>(decoded_sixty_four_bit_value);
            return VarintDecodeStatus::SUCCESS;
        }
        if ((decode_status == VarintDecodeStatus::INCOMPLETE) && (bytes_consumed >= VARINT_MAXIMUM_32BIT_BYTES))
            return VarintDecodeStatus::OVERFLOW_ERROR;
        return decode_status;
    }

    VarintDecodeStatus decode_uint64(uint8_t const *source, std::size_t const length, uint64_t &value, std::size_t &bytes_consumed) noexcept
    {
        if ((source == nullptr) && (length > 0))
        {
            value = 0;
            bytes_consumed = 0;
            return VarintDecodeStatus::INVALID_ARGUMENT;
        }
        value = 0;
        bytes_consumed = 0;
        uint32_t bit_shift_offset = 0;

        for (std::size_t byte_index = 0; byte_index < length; ++byte_index)
        {
            uint8_t const current_byte = source[byte_index];
            ++bytes_consumed;

            if (bytes_consumed > VARINT_MAXIMUM_64BIT_BYTES)
                return VarintDecodeStatus::OVERFLOW_ERROR;

            if (bytes_consumed == VARINT_MAXIMUM_64BIT_BYTES)
                if (((current_byte & VARINT_CONTINUATION_BIT) != 0) || ((current_byte & VARINT_DATA_MASK) > 1))
                    return VarintDecodeStatus::OVERFLOW_ERROR;

            value |= (static_cast<uint64_t>((current_byte & VARINT_DATA_MASK)) << bit_shift_offset);
            if ((current_byte & VARINT_CONTINUATION_BIT) == 0)
                return VarintDecodeStatus::SUCCESS;
            bit_shift_offset += VARINT_BITS_PER_BYTE;
        }

        return VarintDecodeStatus::INCOMPLETE;
    }
} // namespace sss::communication::core::variable_length_integer_codec
