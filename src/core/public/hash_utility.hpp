#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace sss::communication::core::hash_utility
{
    /**
     * @brief 64-bit FNV-1a offset basis constant.
     */
    inline constexpr uint64_t FNV1A_OFFSET_BASIS_64 = 14695981039346656037ULL;

    /**
     * @brief 64-bit FNV-1a prime multiplier constant.
     */
    inline constexpr uint64_t FNV1A_PRIME_64 = 1099511628211ULL;

    /**
     * @brief 64-bit golden ratio fractional constant for Fibonacci hash dispersion.
     */
    inline constexpr uint64_t GOLDEN_RATIO_CONSTANT_64 = 0x9e3779b97f4a7c15ULL;

    /**
     * @brief 32-bit golden ratio fractional constant for Fibonacci hash dispersion.
     */
    inline constexpr uint32_t GOLDEN_RATIO_CONSTANT_32 = 0x9e3779b9U;

    /**
     * @brief Bit shift count to the left for hash bit mixing.
     */
    inline constexpr std::size_t HASH_LEFT_SHIFT_BITS = 6U;

    /**
     * @brief Bit shift count to the right for hash bit mixing.
     */
    inline constexpr std::size_t HASH_RIGHT_SHIFT_BITS = 2U;

    /**
     * @brief Combine an existing hash seed with a new hash value using golden ratio dispersion.
     * @param hash_seed Reference to the accumulator hash seed to mutate.
     * @param value_hash Hash value of the element to combine into the seed.
     */
    inline void hash_combine(std::size_t &hash_seed, std::size_t const value_hash) noexcept
    {
        if constexpr (sizeof(std::size_t) >= sizeof(uint64_t))
            hash_seed ^= (((value_hash + GOLDEN_RATIO_CONSTANT_64) + (hash_seed << HASH_LEFT_SHIFT_BITS)) + (hash_seed >> HASH_RIGHT_SHIFT_BITS));
        else
            hash_seed ^= (((value_hash + static_cast<std::size_t>(GOLDEN_RATIO_CONSTANT_32)) + (hash_seed << HASH_LEFT_SHIFT_BITS)) + (hash_seed >> HASH_RIGHT_SHIFT_BITS));
    }

    /**
     * @brief Compute a deterministic 64-bit FNV-1a hash of a subject string.
     * @param text Input string view to hash.
     * @returns Deterministic non-zero 64-bit hash, or zero when the input is empty.
     */
    [[nodiscard]] inline uint64_t compute_fnv1a_64(std::string_view const text) noexcept
    {
        if (text.empty())
            return 0ULL;

        uint64_t hash_value = FNV1A_OFFSET_BASIS_64;
        for (char const character : text)
        {
            hash_value ^= static_cast<uint64_t>(static_cast<uint8_t>(character));
            hash_value *= FNV1A_PRIME_64;
        }

        return ((hash_value == 0ULL) ? 1ULL : hash_value);
    }
} // namespace sss::communication::core::hash_utility
