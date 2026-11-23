/**
 * @file unit_tests_hash_utility.cpp
 * @brief Unit tests for hash utility functions and golden ratio bit dispersion.
 */

#include <gtest/gtest.h>

#include "utility/hash_utility.hpp"

#include <cstddef>
#include <cstdint>
#include <unordered_set>

namespace sss::communication
{
    /**
     * @brief Test that golden ratio constants and shift bit amounts are correct.
     */
    TEST(HashUtilitySuite, ConstantsAreValid)
    {
        EXPECT_EQ(hash_utility::GOLDEN_RATIO_CONSTANT_64, 0x9e3779b97f4a7c15ULL);
        EXPECT_EQ(hash_utility::GOLDEN_RATIO_CONSTANT_32, 0x9e3779b9U);
        EXPECT_EQ(hash_utility::HASH_LEFT_SHIFT_BITS, 6u);
        EXPECT_EQ(hash_utility::HASH_RIGHT_SHIFT_BITS, 2u);
    }

    /**
     * @brief Test that hash combination produces deterministic results for identical inputs.
     */
    TEST(HashUtilitySuite, HashCombineIsDeterministic)
    {
        std::size_t seed_alpha = 0;
        std::size_t seed_beta = 0;

        hash_utility::hash_combine(seed_alpha, 42);
        hash_utility::hash_combine(seed_alpha, 1337);

        hash_utility::hash_combine(seed_beta, 42);
        hash_utility::hash_combine(seed_beta, 1337);

        EXPECT_NE(seed_alpha, 0u);
        EXPECT_EQ(seed_alpha, seed_beta);
    }

    /**
     * @brief Test that combining different values produces distinct hash seeds.
     */
    TEST(HashUtilitySuite, HashCombineProducesDistinctOutputs)
    {
        std::size_t seed_alpha = 0;
        std::size_t seed_beta = 0;

        hash_utility::hash_combine(seed_alpha, 100);
        hash_utility::hash_combine(seed_beta, 200);

        EXPECT_NE(seed_alpha, seed_beta);
    }

    /**
     * @brief Test that hash combination is sensitive to the order of elements.
     */
    TEST(HashUtilitySuite, HashCombineIsOrderSensitive)
    {
        std::size_t seed_forward = 0;
        std::size_t seed_reverse = 0;

        hash_utility::hash_combine(seed_forward, 10);
        hash_utility::hash_combine(seed_forward, 20);

        hash_utility::hash_combine(seed_reverse, 20);
        hash_utility::hash_combine(seed_reverse, 10);

        EXPECT_NE(seed_forward, seed_reverse);
    }

    /**
     * @brief Test that combining sequential values produces unique hashes without collisions.
     */
    TEST(HashUtilitySuite, HashCombineSequenceDistribution)
    {
        std::unordered_set<std::size_t> unique_hashes;
        std::size_t const iteration_count = 1000;

        for (std::size_t index = 0; index < iteration_count; ++index)
        {
            std::size_t hash_seed = 0;
            hash_utility::hash_combine(hash_seed, index);
            unique_hashes.insert(hash_seed);
        }

        EXPECT_EQ(unique_hashes.size(), iteration_count);
    }

    /**
     * @brief Test that FNV-1a hashing returns zero for empty strings and deterministic non-zero values for subjects.
     */
    TEST(HashUtilitySuite, ComputeFnv1a64SubjectHashingSemantics)
    {
        EXPECT_EQ(hash_utility::compute_fnv1a_64(""), 0ULL);

        uint64_t const telemetry_hash_first = hash_utility::compute_fnv1a_64("sensor/telemetry");
        uint64_t const telemetry_hash_second = hash_utility::compute_fnv1a_64("sensor/telemetry");
        uint64_t const status_hash = hash_utility::compute_fnv1a_64("sensor/status");

        EXPECT_NE(telemetry_hash_first, 0ULL);
        EXPECT_EQ(telemetry_hash_first, telemetry_hash_second);
        EXPECT_NE(telemetry_hash_first, status_hash);
    }
} // namespace sss::communication
