/**
 * @file unit_tests_core_primitives.cpp
 * @brief Standalone unit tests for sss::communication::core::primitives components.
 */

#include <gtest/gtest.h>

#include <sss/communication/communication.hpp>

#include "hash_utility.hpp"
#include "mesh_core.hpp"

#include <cstddef>
#include <cstdint>
#include <unordered_set>

namespace sss::communication::core
{
    /**
     * @brief Test that golden ratio constants and shift bit amounts are correct.
     */
    TEST(CorePrimitivesSuite, HashUtilityConstantsAreValid)
    {
        EXPECT_EQ(hash_utility::GOLDEN_RATIO_CONSTANT_64, 0x9e3779b97f4a7c15ULL);
        EXPECT_EQ(hash_utility::GOLDEN_RATIO_CONSTANT_32, 0x9e3779b9U);
        EXPECT_EQ(hash_utility::HASH_LEFT_SHIFT_BITS, 6u);
        EXPECT_EQ(hash_utility::HASH_RIGHT_SHIFT_BITS, 2u);
    }

    /**
     * @brief Test that hash combination produces deterministic results for identical inputs.
     */
    TEST(CorePrimitivesSuite, HashCombineIsDeterministic)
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
    TEST(CorePrimitivesSuite, HashCombineProducesDistinctOutputs)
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
    TEST(CorePrimitivesSuite, HashCombineIsOrderSensitive)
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
    TEST(CorePrimitivesSuite, HashCombineSequenceDistribution)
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
    TEST(CorePrimitivesSuite, ComputeFnv1a64SubjectHashingSemantics)
    {
        EXPECT_EQ(hash_utility::compute_fnv1a_64(""), 0ULL);

        uint64_t const telemetry_hash_first = hash_utility::compute_fnv1a_64("sensor/telemetry");
        uint64_t const telemetry_hash_second = hash_utility::compute_fnv1a_64("sensor/telemetry");
        uint64_t const status_hash = hash_utility::compute_fnv1a_64("sensor/status");

        EXPECT_NE(telemetry_hash_first, 0ULL);
        EXPECT_EQ(telemetry_hash_first, telemetry_hash_second);
        EXPECT_NE(telemetry_hash_first, status_hash);
    }

    /**
     * @brief Verify that is_node_identifier_empty detects zero and non-zero node identifiers across all byte positions.
     */
    TEST(CorePrimitivesSuite, IsNodeIdentifierEmptyVerification)
    {
        NodeIdentifier const empty_identifier{};
        EXPECT_TRUE(is_node_identifier_empty(empty_identifier));

        for (std::size_t byte_index = 0; byte_index < NODE_IDENTIFIER_BYTE_LENGTH; ++byte_index)
        {
            NodeIdentifier non_empty_identifier{};
            non_empty_identifier[byte_index] = static_cast<uint8_t>((byte_index + 1));
            EXPECT_FALSE(is_node_identifier_empty(non_empty_identifier));
        }
    }

    /**
     * @brief Verify EndpointIdentifier sentinel values and comparisons.
     */
    TEST(CorePrimitivesSuite, EndpointIdentifierOrderingAndDistinctness)
    {
        EXPECT_NE(EndpointIdentifier::INVALID, EndpointIdentifier::LOCAL_NODE);
        EXPECT_LT(static_cast<uint32_t>(EndpointIdentifier::INVALID), static_cast<uint32_t>(EndpointIdentifier::LOCAL_NODE));

        EndpointIdentifier const peer_endpoint{42};
        EXPECT_NE(peer_endpoint, EndpointIdentifier::INVALID);
        EXPECT_NE(peer_endpoint, EndpointIdentifier::LOCAL_NODE);
    }

    /**
     * @brief Verify TransportHandle sentinel value and factory helper.
     */
    TEST(CorePrimitivesSuite, TransportHandleValidationAndConstruction)
    {
        EXPECT_EQ(TransportHandle::INVALID, make_transport_handle(0ULL));
        EXPECT_EQ(static_cast<uint64_t>(TransportHandle::INVALID), 0ULL);

        TransportHandle const non_zero_handle = make_transport_handle(0x1234ULL);
        EXPECT_NE(non_zero_handle, TransportHandle::INVALID);
        EXPECT_EQ(static_cast<uint64_t>(non_zero_handle), 0x1234ULL);

        TransportHandle const zero_handle = make_transport_handle(0ULL);
        EXPECT_EQ(zero_handle, TransportHandle::INVALID);
    }
} // namespace sss::communication::core
