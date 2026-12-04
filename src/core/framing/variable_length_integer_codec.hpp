#pragma once

#include <cstddef>
#include <cstdint>

namespace sss::communication::core
{
    /**
     * @brief Codec for Protocol Buffers variable-length integer framing.
     */
    namespace variable_length_integer_codec
    {
        /**
         * @brief Status code returned by variable-length integer decode functions.
         */
        enum class VarintDecodeStatus
        {
            /**
             * @brief Decode completed and produced a valid value.
             */
            SUCCESS,

            /**
             * @brief Input buffer ended before the varint terminator byte arrived.
             */
            INCOMPLETE,

            /**
             * @brief Varint exceeded the maximum byte limit or target integer range.
             */
            OVERFLOW_ERROR,

            /**
             * @brief Input buffer pointer was null for a non-zero length.
             */
            INVALID_ARGUMENT
        };

        /**
         * @brief Calculate the encoded byte length of a thirty-two bit unsigned integer.
         * @param value The value to encode.
         * @returns Number of bytes required.
         */
        [[nodiscard]] std::size_t encoded_size_uint32(uint32_t const value) noexcept;

        /**
         * @brief Encode a thirty-two bit unsigned integer into a byte buffer.
         * @param target Output byte buffer.
         * @param value Value to encode.
         * @returns Number of bytes written.
         */
        std::size_t encode_uint32(uint8_t *target, uint32_t const value) noexcept;

        /**
         * @brief Decode a thirty-two bit unsigned integer from a byte buffer.
         * @param source Input byte buffer.
         * @param length Available bytes in buffer.
         * @param value Output decoded value.
         * @param bytes_consumed Output number of bytes read.
         * @returns Decode status indicating success, incomplete input, overflow, or invalid argument.
         */
        [[nodiscard]] VarintDecodeStatus decode_uint32(uint8_t const *source, std::size_t const length, uint32_t &value, std::size_t &bytes_consumed) noexcept;

        /**
         * @brief Decode a sixty-four bit unsigned integer from a byte buffer.
         * @param source Input byte buffer.
         * @param length Available bytes in buffer.
         * @param value Output decoded value.
         * @param bytes_consumed Output number of bytes read.
         * @returns Decode status indicating success, incomplete input, overflow, or invalid argument.
         */
        [[nodiscard]] VarintDecodeStatus decode_uint64(uint8_t const *source, std::size_t const length, uint64_t &value, std::size_t &bytes_consumed) noexcept;
    } // namespace variable_length_integer_codec
} // namespace sss::communication::core
