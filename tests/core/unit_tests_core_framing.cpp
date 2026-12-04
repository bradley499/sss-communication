/**
 * @file unit_tests_core_framing.cpp
 * @brief Standalone unit tests for sss::communication::core::framing components.
 */

#include <gtest/gtest.h>

#include <sss/communication/communication.hpp>

#include "arena/memory_arena.hpp"
#include "framing/inbound_stream_buffer.hpp"
#include "framing/stream_frame_decoder.hpp"
#include "framing/variable_length_integer_codec.hpp"
#include "framing/wire_codec.hpp"
#include "mesh_core.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Verify wire_codec chunk payload sizing and total chunk calculation helpers.
     */
    TEST(CoreFramingSuite, WireFrameEncoderChunkCalculationHelpers)
    {
        MemoryArena const large_slot_arena((4U * 4096U), 4096U, 0U);
        std::size_t const continuation_capacity = wire_codec::calculate_chunk_payload_size(large_slot_arena.slot_size_bytes(), ReliabilityMode::RELIABLE);
        std::size_t const initial_capacity_short_subject = wire_codec::calculate_initial_chunk_payload_size(large_slot_arena.slot_size_bytes(), "core/topic", ReliabilityMode::RELIABLE);
        std::string const long_subject(600U, 's');
        std::size_t const initial_capacity_long_subject = wire_codec::calculate_initial_chunk_payload_size(large_slot_arena.slot_size_bytes(), long_subject, ReliabilityMode::RELIABLE);
        EXPECT_GT(continuation_capacity, initial_capacity_long_subject);
        EXPECT_GT(initial_capacity_short_subject, 0U);
        EXPECT_LT(wire_codec::calculate_initial_chunk_payload_size(large_slot_arena.slot_size_bytes(), "core/topic", ReliabilityMode::UNRELIABLE), wire_codec::calculate_chunk_payload_size(large_slot_arena.slot_size_bytes(), ReliabilityMode::UNRELIABLE));

        EXPECT_EQ(wire_codec::calculate_total_chunks(large_slot_arena.slot_size_bytes(), "core/topic", 0U, ReliabilityMode::RELIABLE), 1U);

        MemoryArena const small_slot_arena((4U * 1024U), 1024U, 0U);
        uint32_t const multi_chunk_count = wire_codec::calculate_total_chunks(small_slot_arena.slot_size_bytes(), "core/roundtrip", 2500U, ReliabilityMode::RELIABLE);
        EXPECT_GE(multi_chunk_count, 3U);
    }

    /**
     * @brief Verify 64-bit varint tenth-byte overflow detection in variable_length_integer_codec.
     */
    TEST(CoreFramingSuite, VarintCodecTenthByteOverflowValidation)
    {
        std::array<uint8_t, 10> const maximum_uint64_varint = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01};
        uint64_t decoded_value = 0;
        std::size_t bytes_consumed = 0;
        EXPECT_EQ(variable_length_integer_codec::decode_uint64(maximum_uint64_varint.data(), maximum_uint64_varint.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::SUCCESS);
        EXPECT_EQ(decoded_value, UINT64_MAX);
        EXPECT_EQ(bytes_consumed, 10u);

        std::vector<uint8_t> continuation_corrupted(10, 0xFF);
        EXPECT_EQ(variable_length_integer_codec::decode_uint64(continuation_corrupted.data(), continuation_corrupted.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);

        std::vector<uint8_t> overflow_corrupted(10, 0xFF);
        overflow_corrupted[9] = 0x02;
        EXPECT_EQ(variable_length_integer_codec::decode_uint64(overflow_corrupted.data(), overflow_corrupted.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);
    }

    /**
     * @brief Verify 32-bit and 64-bit varint boundary round-trips, incomplete input handling, and argument guards.
     */
    TEST(CoreFramingSuite, VarintCodecUint32AndUint64BoundariesAndErrors)
    {
        std::vector<uint32_t> const test_values = {0U, 127U, 128U, 16383U, 16384U, std::numeric_limits<uint32_t>::max()};
        std::array<uint8_t, 10> encoded_buffer{};

        for (uint32_t const expected_value : test_values)
        {
            std::size_t const expected_size = variable_length_integer_codec::encoded_size_uint32(expected_value);
            std::size_t const written_size = variable_length_integer_codec::encode_uint32(encoded_buffer.data(), expected_value);
            EXPECT_EQ(written_size, expected_size);

            uint32_t decoded_uint32 = 0;
            std::size_t consumed_uint32 = 0;
            EXPECT_EQ(variable_length_integer_codec::decode_uint32(encoded_buffer.data(), written_size, decoded_uint32, consumed_uint32), variable_length_integer_codec::VarintDecodeStatus::SUCCESS);
            EXPECT_EQ(decoded_uint32, expected_value);
            EXPECT_EQ(consumed_uint32, written_size);

            uint64_t decoded_uint64 = 0;
            std::size_t consumed_uint64 = 0;
            EXPECT_EQ(variable_length_integer_codec::decode_uint64(encoded_buffer.data(), written_size, decoded_uint64, consumed_uint64), variable_length_integer_codec::VarintDecodeStatus::SUCCESS);
            EXPECT_EQ(decoded_uint64, static_cast<uint64_t>(expected_value));
            EXPECT_EQ(consumed_uint64, written_size);
        }

        std::array<uint8_t, 1> const incomplete_varint = {0x80};
        uint32_t decoded_partial = 0;
        std::size_t consumed_partial = 0;
        EXPECT_EQ(variable_length_integer_codec::decode_uint32(incomplete_varint.data(), incomplete_varint.size(), decoded_partial, consumed_partial), variable_length_integer_codec::VarintDecodeStatus::INCOMPLETE);
        EXPECT_EQ(variable_length_integer_codec::decode_uint32(nullptr, 1, decoded_partial, consumed_partial), variable_length_integer_codec::VarintDecodeStatus::INVALID_ARGUMENT);

        std::array<uint8_t, 5> const uint32_overflow_varint = {0xFF, 0xFF, 0xFF, 0xFF, 0x10};
        EXPECT_EQ(variable_length_integer_codec::decode_uint32(uint32_overflow_varint.data(), uint32_overflow_varint.size(), decoded_partial, consumed_partial), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);
    }

    /**
     * @brief Verify InboundStreamBuffer validates null source pointers before mutating state or checking capacity.
     */
    TEST(CoreFramingSuite, InboundStreamBufferNullSourceArgumentValidationAndStateIntegrity)
    {
        InboundStreamBuffer stream_buffer;
        std::vector<uint8_t> const initial_data = {1, 2, 3, 4, 5, 6, 7, 8};
        EXPECT_TRUE(stream_buffer.append(initial_data.data(), initial_data.size(), 100));
        EXPECT_EQ(stream_buffer.size(), 8u);

        stream_buffer.consume(4);
        EXPECT_EQ(stream_buffer.size(), 4u);

        EXPECT_FALSE(stream_buffer.append(nullptr, 10, 100));
        EXPECT_EQ(stream_buffer.size(), 4u);
        EXPECT_EQ(stream_buffer.data()[0], 5);

        EXPECT_FALSE(stream_buffer.append(nullptr, 200, 50));
        EXPECT_EQ(stream_buffer.size(), 4u);
        EXPECT_EQ(stream_buffer.data()[0], 5);
    }

    /**
     * @brief Verify InboundStreamBuffer append guards against maximum capacity overflow.
     */
    TEST(CoreFramingSuite, InboundStreamBufferIntegerOverflowProtection)
    {
        InboundStreamBuffer stream_buffer;
        uint8_t dummy_bytes[16] = {0};
        EXPECT_TRUE(stream_buffer.append(dummy_bytes, sizeof(dummy_bytes), 1024));
        EXPECT_EQ(stream_buffer.size(), 16u);

        EXPECT_FALSE(stream_buffer.append(dummy_bytes, 1020, 1024));
    }

    /**
     * @brief Verify InboundStreamBuffer move constructor resets cursor on moved-from instance.
     */
    TEST(CoreFramingSuite, InboundStreamBufferMoveConstructorResetsCursor)
    {
        InboundStreamBuffer initial_buffer;
        std::vector<uint8_t> sample_payload = {0x01, 0x02, 0x03, 0x04, 0x05};
        EXPECT_TRUE(initial_buffer.append(sample_payload.data(), sample_payload.size(), 1024));

        EXPECT_FALSE(initial_buffer.empty());
        EXPECT_EQ(initial_buffer.size(), 5u);

        initial_buffer.consume(2);
        EXPECT_EQ(initial_buffer.size(), 3u);

        InboundStreamBuffer moved_buffer(std::move(initial_buffer));

        EXPECT_EQ(moved_buffer.size(), 3u);
        EXPECT_NE(moved_buffer.data(), nullptr);
        EXPECT_EQ(moved_buffer.data()[0], 0x03);

        EXPECT_TRUE(initial_buffer.empty());
        EXPECT_EQ(initial_buffer.size(), 0u);
        EXPECT_EQ(initial_buffer.data(), nullptr);
    }

    /**
     * @brief Verify InboundStreamBuffer move assignment resets cursor on moved-from instance.
     */
    TEST(CoreFramingSuite, InboundStreamBufferMoveAssignmentResetsCursor)
    {
        InboundStreamBuffer first_buffer;
        std::vector<uint8_t> sample_payload = {0xAA, 0xBB, 0xCC, 0xDD};
        EXPECT_TRUE(first_buffer.append(sample_payload.data(), sample_payload.size(), 1024));
        first_buffer.consume(1);

        InboundStreamBuffer second_buffer;
        second_buffer = std::move(first_buffer);

        EXPECT_EQ(second_buffer.size(), 3u);
        EXPECT_NE(second_buffer.data(), nullptr);
        EXPECT_EQ(second_buffer.data()[0], 0xBB);

        EXPECT_TRUE(first_buffer.empty());
        EXPECT_EQ(first_buffer.size(), 0u);
        EXPECT_EQ(first_buffer.data(), nullptr);
    }

    /**
     * @brief Verify InboundStreamBuffer move operations leave moved-from instance completely empty.
     */
    TEST(CoreFramingSuite, InboundStreamBufferMoveOperationsClearSourceStorage)
    {
        InboundStreamBuffer source_buffer;
        std::vector<uint8_t> const sample_bytes = {0x01, 0x02, 0x03, 0x04, 0x05};
        EXPECT_TRUE(source_buffer.append(sample_bytes.data(), sample_bytes.size()));
        source_buffer.consume(2);
        ASSERT_EQ(source_buffer.size(), 3u);

        InboundStreamBuffer moved_constructed(std::move(source_buffer));
        EXPECT_TRUE(source_buffer.empty());
        EXPECT_EQ(source_buffer.size(), 0u);
        EXPECT_EQ(moved_constructed.size(), 3u);

        InboundStreamBuffer move_assigned;
        move_assigned = std::move(moved_constructed);
        EXPECT_TRUE(moved_constructed.empty());
        EXPECT_EQ(moved_constructed.size(), 0u);
        EXPECT_EQ(move_assigned.size(), 3u);
    }

    /**
     * @brief Verify StreamFrameDecoder handles null stream handle safely.
     */
    TEST(CoreFramingSuite, StreamFrameDecoderNullInstanceProtection)
    {
        StreamFrameDecoder decoder;
        EXPECT_FALSE(decoder.has_accumulated_bytes(TransportHandle::INVALID));
    }

    /**
     * @brief Verify StreamFrameDecoder rejects empty frame handlers cleanly.
     */
    TEST(CoreFramingSuite, StreamFrameDecoderNullHandlerProtection)
    {
        StreamFrameDecoder decoder;
        uint8_t const sample_bytes[] = {0x05, 0x01, 0x02, 0x03, 0x04, 0x05};

        EXPECT_FALSE(decoder.decode_payload(TransportHandle::INVALID, sample_bytes, sizeof(sample_bytes), 65536, nullptr, nullptr));
    }

    /**
     * @brief Verify StreamFrameDecoder rejects null inbound_data when payload_length is non-zero.
     */
    TEST(CoreFramingSuite, StreamFrameDecoderRejectsNullPointerOnNonZeroPayloadLength)
    {
        StreamFrameDecoder decoder;

        bool handler_called = false;
        auto handler = [&](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t)
        {
            handler_called = true;
            return true;
        };

        bool const result = decoder.decode_payload(TransportHandle::INVALID, nullptr, 100, 65536, handler);
        EXPECT_FALSE(result);
        EXPECT_FALSE(handler_called);

        bool const empty_result = decoder.decode_payload(TransportHandle::INVALID, nullptr, 0, 65536, handler);
        EXPECT_TRUE(empty_result);
    }

    /**
     * @brief Verify StreamFrameDecoder recycles split frame buffers cleanly across alternating stream handles.
     */
    TEST(CoreFramingSuite, StreamFrameDecoderRecyclesSplitFrameBuffersCleanly)
    {
        StreamFrameDecoder decoder;
        TransportHandle const stream_one{0x4101};
        TransportHandle const stream_two{0x4102};

        std::vector<std::vector<uint8_t>> decoded_payloads;
        auto frame_handler = [&decoded_payloads](uint8_t const *payload_pointer, std::size_t const payload_length, uint8_t const * /* raw_wire_pointer */, std::size_t const /* raw_wire_length */, std::size_t const /* prefix_bytes */)
        {
            decoded_payloads.emplace_back(payload_pointer, (payload_pointer + payload_length));
            return true;
        };

        for (uint8_t iteration = 0; iteration < 4; ++iteration)
        {
            std::vector<uint8_t> wire_frame(6, static_cast<uint8_t>((0x30 + iteration)));
            std::size_t const prefix_bytes = variable_length_integer_codec::encode_uint32(wire_frame.data(), 4);
            ASSERT_EQ(prefix_bytes, 1u);

            EXPECT_TRUE(decoder.decode_payload(stream_one, wire_frame.data(), 3, 1024, frame_handler));
            EXPECT_TRUE(decoder.has_accumulated_bytes(stream_one));
            EXPECT_EQ(decoder.active_stream_buffers_count(), 1u);

            EXPECT_TRUE(decoder.decode_payload(stream_one, (wire_frame.data() + 3), 2, 1024, frame_handler));
            EXPECT_FALSE(decoder.has_accumulated_bytes(stream_one));
            EXPECT_EQ(decoder.active_stream_buffers_count(), 0u);

            EXPECT_TRUE(decoder.decode_payload(stream_two, wire_frame.data(), 2, 1024, frame_handler));
            EXPECT_EQ(decoder.active_stream_buffers_count(), 1u);
            EXPECT_TRUE(decoder.decode_payload(stream_two, (wire_frame.data() + 2), 3, 1024, frame_handler));
            EXPECT_EQ(decoder.active_stream_buffers_count(), 0u);
        }

        // Verify TransportHandle::INVALID decodes complete datagram spans statelessly without buffering trailing partial bytes.
        std::vector<uint8_t> datagram_frame(6, 0x99U);
        ASSERT_EQ(variable_length_integer_codec::encode_uint32(datagram_frame.data(), 4U), 1U);
        EXPECT_TRUE(decoder.decode_payload(TransportHandle::INVALID, datagram_frame.data(), 3U, 1024U, frame_handler));
        EXPECT_EQ(decoder.active_stream_buffers_count(), 0U);
        EXPECT_TRUE(decoder.decode_payload(TransportHandle::INVALID, (datagram_frame.data() + 3U), 2U, 1024U, frame_handler));
        EXPECT_EQ(decoder.active_stream_buffers_count(), 0U);
        EXPECT_TRUE(decoder.decode_payload(TransportHandle::INVALID, datagram_frame.data(), 5U, 1024U, frame_handler));
        EXPECT_EQ(decoder.active_stream_buffers_count(), 0U);

        ASSERT_EQ(decoded_payloads.size(), 9u);
    }

    /**
     * @brief Verify WireCodec zero-copy nanopb encoding, decoding, malformed guards, and canonical protobuf v3 wire layout.
     */
    TEST(CoreFramingSuite, WireCodecNanopbRoundTripAndWireFormatVerification)
    {
        NodeIdentifier const source_identifier = {0x11U, 0x22U, 0x33U, 0x44U, 0x55U, 0x66U, 0x77U, 0x88U, 0x99U, 0xAAU, 0xBBU, 0xCCU, 0xDDU, 0xEEU, 0xFFU, 0x01U};

        // 1. Handshake round-trip and exact protobuf v3 wire byte layout verification
        std::size_t const handshake_size = wire_codec::measure_handshake_frame(source_identifier, static_cast<uint16_t>(9443U));
        ASSERT_GT(handshake_size, 0u);
        std::vector<uint8_t> handshake_bytes(handshake_size, 0U);
        ASSERT_EQ(wire_codec::encode_handshake_frame(handshake_bytes.data(), handshake_bytes.size(), source_identifier, static_cast<uint16_t>(9443U)), handshake_size);

        std::vector<uint8_t> const expected_handshake_wire = {0x12U, 0x10U, 0x11U, 0x22U, 0x33U, 0x44U, 0x55U, 0x66U, 0x77U, 0x88U, 0x99U, 0xAAU, 0xBBU, 0xCCU, 0xDDU, 0xEEU, 0xFFU, 0x01U, 0x1AU, 0x05U, 0x08U, 0x01U, 0x10U, 0xE3U, 0x49U};
        EXPECT_EQ(handshake_bytes, expected_handshake_wire);

        wire_codec::DecodedWireFrame decoded_handshake;
        ASSERT_TRUE(wire_codec::decode_mesh_frame(handshake_bytes.data(), handshake_bytes.size(), decoded_handshake));
        EXPECT_EQ(decoded_handshake.kind, wire_codec::WireFrameKind::HANDSHAKE);
        EXPECT_EQ(decoded_handshake.source_identifier_length, source_identifier.size());
        EXPECT_EQ(std::memcmp(decoded_handshake.source_identifier_pointer, source_identifier.data(), source_identifier.size()), 0);
        EXPECT_TRUE(decoded_handshake.handshake.is_supported_protocol_version);
        EXPECT_TRUE(decoded_handshake.handshake.has_listen_port);
        EXPECT_EQ(decoded_handshake.handshake.listen_port, 9443u);

        // 2. Data frame with and without subject/payload
        std::array<uint8_t, 5> const sample_payload = {0xDE, 0xAD, 0xBE, 0xEF, 0x42};
        std::size_t const data_size = wire_codec::measure_data_frame(ReliabilityMode::UNRELIABLE, source_identifier, 42ULL, 0U, 2U, 123456789LL, std::string_view("telemetry/imu"), sample_payload.data(), sample_payload.size());
        std::vector<uint8_t> data_bytes(data_size, 0U);
        ASSERT_EQ(wire_codec::encode_data_frame(data_bytes.data(), data_bytes.size(), ReliabilityMode::UNRELIABLE, source_identifier, 42ULL, 0U, 2U, 123456789LL, std::string_view("telemetry/imu"), sample_payload.data(), sample_payload.size()), data_size);

        ASSERT_GT(data_bytes.size(), 21U);
        EXPECT_EQ(data_bytes[0], 0x08U);
        EXPECT_EQ(data_bytes[1], 0x01U);
        EXPECT_EQ(data_bytes[2], 0x12U);
        EXPECT_EQ(data_bytes[3], 0x10U);
        EXPECT_EQ(std::memcmp((data_bytes.data() + 4U), source_identifier.data(), source_identifier.size()), 0);
        EXPECT_EQ(data_bytes[20], 0x22U);

        wire_codec::DecodedWireFrame decoded_data;
        ASSERT_TRUE(wire_codec::decode_mesh_frame(data_bytes.data(), data_bytes.size(), decoded_data));
        EXPECT_EQ(decoded_data.kind, wire_codec::WireFrameKind::DATA);
        EXPECT_EQ(decoded_data.reliability_mode, ReliabilityMode::UNRELIABLE);
        EXPECT_EQ(decoded_data.data.sequence_number, 42ULL);
        EXPECT_EQ(decoded_data.data.chunk_index, 0U);
        EXPECT_EQ(decoded_data.data.total_chunks, 2U);
        EXPECT_EQ(decoded_data.data.timestamp_milliseconds, 123456789LL);
        EXPECT_TRUE(decoded_data.data.has_subject);
        EXPECT_EQ(decoded_data.data.subject, "telemetry/imu");
        ASSERT_EQ(decoded_data.data.payload_length, sample_payload.size());
        EXPECT_EQ(std::memcmp(decoded_data.data.payload_pointer, sample_payload.data(), sample_payload.size()), 0);

        // Continuation chunk without subject and empty payload
        std::size_t const empty_data_size = wire_codec::measure_data_frame(ReliabilityMode::RELIABLE, source_identifier, 42ULL, 1U, 2U, 123456789LL, std::nullopt, nullptr, 0U);
        std::vector<uint8_t> empty_data_bytes(empty_data_size, 0U);
        ASSERT_EQ(wire_codec::encode_data_frame(empty_data_bytes.data(), empty_data_bytes.size(), ReliabilityMode::RELIABLE, source_identifier, 42ULL, 1U, 2U, 123456789LL, std::nullopt, nullptr, 0U), empty_data_size);
        wire_codec::DecodedWireFrame decoded_empty_data;
        ASSERT_TRUE(wire_codec::decode_mesh_frame(empty_data_bytes.data(), empty_data_bytes.size(), decoded_empty_data));
        EXPECT_EQ(decoded_empty_data.kind, wire_codec::WireFrameKind::DATA);
        EXPECT_FALSE(decoded_empty_data.data.has_subject);
        EXPECT_EQ(decoded_empty_data.data.payload_length, 0U);

        // 3. Buffer overflow and malformed input guards
        std::vector<uint8_t> small_buffer((handshake_size - 1U), 0U);
        EXPECT_EQ(wire_codec::encode_handshake_frame(small_buffer.data(), small_buffer.size(), source_identifier, static_cast<uint16_t>(9443U)), 0U);
        std::array<uint8_t, 3> const malformed_bytes = {0xFFU, 0xFFU, 0xFFU};
        wire_codec::DecodedWireFrame malformed_output;
        EXPECT_FALSE(wire_codec::decode_mesh_frame(nullptr, 10U, malformed_output));
        EXPECT_FALSE(wire_codec::decode_mesh_frame(malformed_bytes.data(), 0U, malformed_output));
        EXPECT_FALSE(wire_codec::decode_mesh_frame(malformed_bytes.data(), malformed_bytes.size(), malformed_output));
    }

    /**
     * @brief Verify fixed-budget StreamFrameDecoder preallocates stream buffers for cold-start split frames and rejects concurrent overflow.
     */
    TEST(CoreFramingSuite, StreamFrameDecoderPreallocatedFixedCapacityAndRejectsOverflow)
    {
        constexpr std::size_t FIXED_STREAM_SLOTS = 2U;
        constexpr std::size_t PREALLOCATED_BYTES = 256U;
        StreamFrameDecoder decoder(FIXED_STREAM_SLOTS, PREALLOCATED_BYTES, false);

        TransportHandle const stream_one{0x5001U};
        TransportHandle const stream_two{0x5002U};
        TransportHandle const stream_three{0x5003U};

        std::vector<std::vector<uint8_t>> decoded_payloads;
        std::size_t violation_count = 0U;
        auto frame_handler = [&decoded_payloads](uint8_t const *payload_pointer, std::size_t const payload_length, uint8_t const *, std::size_t, std::size_t) -> bool
        {
            decoded_payloads.emplace_back(payload_pointer, (payload_pointer + payload_length));
            return true;
        };
        auto violation_handler = [&violation_count]()
        {
            ++violation_count;
        };

        std::vector<uint8_t> wire_frame(12U, 0x5AU);
        std::size_t const prefix_bytes = variable_length_integer_codec::encode_uint32(wire_frame.data(), 10U);
        ASSERT_EQ(prefix_bytes, 1U);

        // Both preallocated stream slots stage cold-start partial frames concurrently without failing.
        ASSERT_TRUE(decoder.decode_payload(stream_one, wire_frame.data(), 4U, 1024U, frame_handler, violation_handler));
        ASSERT_TRUE(decoder.decode_payload(stream_two, wire_frame.data(), 5U, 1024U, frame_handler, violation_handler));
        EXPECT_EQ(decoder.active_stream_buffers_count(), FIXED_STREAM_SLOTS);
        EXPECT_EQ(violation_count, 0U);

        // A third concurrent split stream exceeds FIXED_STREAM_SLOTS in non-growing mode and is rejected cleanly.
        EXPECT_FALSE(decoder.decode_payload(stream_three, wire_frame.data(), 3U, 1024U, frame_handler, violation_handler));
        EXPECT_EQ(violation_count, 1U);

        // Complete streams one and two, freeing both preallocated buffers back into the recycle list.
        ASSERT_TRUE(decoder.decode_payload(stream_one, (wire_frame.data() + 4U), (wire_frame.size() - 5U), 1024U, frame_handler, violation_handler));
        ASSERT_TRUE(decoder.decode_payload(stream_two, (wire_frame.data() + 5U), (wire_frame.size() - 6U), 1024U, frame_handler, violation_handler));
        EXPECT_EQ(decoder.active_stream_buffers_count(), 0U);
        ASSERT_EQ(decoded_payloads.size(), 2U);

        // Now stream_three can reuse a recycled preallocated buffer, while a tail larger than PREALLOCATED_BYTES is rejected.
        ASSERT_TRUE(decoder.decode_payload(stream_three, wire_frame.data(), 3U, 1024U, frame_handler, violation_handler));
        ASSERT_TRUE(decoder.decode_payload(stream_three, (wire_frame.data() + 3U), (wire_frame.size() - 4U), 1024U, frame_handler, violation_handler));
        EXPECT_EQ(decoded_payloads.size(), 3U);

        std::vector<uint8_t> oversized_partial((PREALLOCATED_BYTES + 32U), 0x7BU);
        ASSERT_EQ(variable_length_integer_codec::encode_uint32(oversized_partial.data(), 1024U), 2U);
        EXPECT_FALSE(decoder.decode_payload(stream_one, oversized_partial.data(), oversized_partial.size(), 1024U, frame_handler, violation_handler));
        EXPECT_EQ(violation_count, 2U);
    }

    /**
     * @brief Verify StreamFrameDecoder clears stream buffers before violation callbacks and tolerates re-entrant buffer purges.
     */
    TEST(CoreFramingSuite, StreamFrameDecoderReEntrantPurgeAndPreCallbackCleanup)
    {
        StreamFrameDecoder decoder(4U, 256U, false);
        TransportHandle const session_handle{0x6000U};
        TransportHandle const stream_one{0x6001U};
        TransportHandle const stream_two{0x6002U};

        // 1. Accumulated stream buffer must already be cleared before violation_handler executes.
        std::array<uint8_t, 2> const partial_frame = {0x04U, 0x11U};

        auto accepting_handler = [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t) -> bool
        {
            return true;
        };
        ASSERT_TRUE(decoder.decode_payload(session_handle, partial_frame.data(), partial_frame.size(), 1024U, accepting_handler));
        EXPECT_TRUE(decoder.has_accumulated_bytes(session_handle));

        bool stream_buffer_cleared_before_violation = false;
        std::array<uint8_t, 4> const trailing_and_invalid_zero_length = {0x11U, 0x11U, 0x11U, 0x00U};
        auto check_empty_violation = [&decoder, session_handle, &stream_buffer_cleared_before_violation]()
        {
            stream_buffer_cleared_before_violation = (!decoder.has_accumulated_bytes(session_handle) && (decoder.active_stream_buffers_count() == 0U));
        };
        EXPECT_FALSE(decoder.decode_payload(session_handle, trailing_and_invalid_zero_length.data(), trailing_and_invalid_zero_length.size(), 1024U, accepting_handler, check_empty_violation));
        EXPECT_TRUE(stream_buffer_cleared_before_violation);

        // 2. Re-entrant purge_buffers_matching or erase_stream_buffer inside callbacks must preserve sibling stream buffers safely.
        std::vector<uint8_t> valid_frame_stream_one(10U, 0x22U);
        ASSERT_EQ(variable_length_integer_codec::encode_uint32(valid_frame_stream_one.data(), 9U), 1U);

        std::vector<uint8_t> valid_frame_stream_two(10U, 0x33U);
        ASSERT_EQ(variable_length_integer_codec::encode_uint32(valid_frame_stream_two.data(), 9U), 1U);

        ASSERT_TRUE(decoder.decode_payload(stream_one, valid_frame_stream_one.data(), 4U, 1024U, accepting_handler));
        ASSERT_TRUE(decoder.decode_payload(stream_two, valid_frame_stream_two.data(), 4U, 1024U, accepting_handler));
        EXPECT_EQ(decoder.active_stream_buffers_count(), 2U);

        std::size_t stream_one_frames_decoded = 0U;
        auto purging_frame_handler = [&decoder, stream_one, &stream_one_frames_decoded](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t) -> bool
        {
            ++stream_one_frames_decoded;
            decoder.purge_buffers_matching(
                [stream_one](TransportHandle const candidate_handle)
                {
                    return (candidate_handle == stream_one);
                });
            decoder.erase_stream_buffer(stream_one);
            return true;
        };

        std::vector<uint8_t> stream_one_completion_and_tail;
        stream_one_completion_and_tail.insert(stream_one_completion_and_tail.end(), (valid_frame_stream_one.begin() + 4), valid_frame_stream_one.end());
        stream_one_completion_and_tail.insert(stream_one_completion_and_tail.end(), valid_frame_stream_one.begin(), (valid_frame_stream_one.begin() + 3));

        EXPECT_TRUE(decoder.decode_payload(stream_one, stream_one_completion_and_tail.data(), stream_one_completion_and_tail.size(), 1024U, purging_frame_handler));
        EXPECT_EQ(stream_one_frames_decoded, 1U);
        EXPECT_TRUE(decoder.has_accumulated_bytes(stream_two));
        EXPECT_TRUE(decoder.has_accumulated_bytes(stream_one));

        // Finish stream_two and then trigger a re-entrant violation purge on stream_one.
        std::size_t stream_two_frames_decoded = 0U;
        auto stream_two_handler = [&stream_two_frames_decoded](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t) -> bool
        {
            ++stream_two_frames_decoded;
            return true;
        };
        EXPECT_TRUE(decoder.decode_payload(stream_two, (valid_frame_stream_two.data() + 4), (valid_frame_stream_two.size() - 4U), 1024U, stream_two_handler));
        EXPECT_EQ(stream_two_frames_decoded, 1U);
        EXPECT_FALSE(decoder.has_accumulated_bytes(stream_two));

        bool violation_invoked = false;
        auto reentrant_violation_handler = [&decoder, stream_one, &violation_invoked]()
        {
            violation_invoked = true;
            decoder.erase_stream_buffer(stream_one);
        };
        EXPECT_FALSE(decoder.decode_payload(stream_one, valid_frame_stream_one.data(), valid_frame_stream_one.size(), 4U, accepting_handler, reentrant_violation_handler));
        EXPECT_TRUE(violation_invoked);
        EXPECT_EQ(decoder.active_stream_buffers_count(), 0U);
    }

} // namespace sss::communication::core
