#include <gtest/gtest.h>

#include "mesh_core.hpp"
#include "mesh_core_test_access.hpp"

#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

namespace
{
    using namespace sss::communication;
    using namespace sss::communication::core;

    /**
     * @brief Deterministic 16-byte peer node identifier assigned to the sender core in tests.
     */
    constexpr NodeIdentifier SENDER_NODE_IDENTIFIER = {0x11U, 0x22U, 0x33U, 0x44U, 0x55U, 0x66U, 0x77U, 0x88U, 0x99U, 0xAAU, 0xBBU, 0xCCU, 0xDDU, 0xEEU, 0xFFU, 0x01U};

    /**
     * @brief Deterministic 16-byte peer node identifier assigned to the receiver core in tests.
     */
    constexpr NodeIdentifier RECEIVER_NODE_IDENTIFIER = {0xA1U, 0xB2U, 0xC3U, 0xD4U, 0xE5U, 0xF6U, 0x07U, 0x18U, 0x29U, 0x3AU, 0x4BU, 0x5CU, 0x6DU, 0x7EU, 0x8FU, 0x90U};

    /**
     * @brief Deterministic 16-byte machine boot identifier used to verify handshake propagation.
     */
    constexpr NodeIdentifier TEST_BOOT_IDENTIFIER = {0xDEU, 0xADU, 0xBEU, 0xEFU, 0x01U, 0x02U, 0x03U, 0x04U, 0x05U, 0x06U, 0x07U, 0x08U, 0xCAU, 0xFEU, 0xBAU, 0xBEU};

    /**
     * @brief Retained copy of one zero-copy assembled message emitted through MeshCoreInboundObserver.
     */
    struct CapturedLeasedMessage
    {
        /**
         * @brief Copied topic subject string.
         */
        std::string subject{};

        /**
         * @brief Originating node binary identifier.
         */
        NodeIdentifier source_node_identifier{};

        /**
         * @brief Origin creation timestamp in milliseconds.
         */
        int64_t timestamp_milliseconds{0};

        /**
         * @brief Read-only payload pointer backed by storage_pin.
         */
        uint8_t const *payload_pointer{nullptr};

        /**
         * @brief Assembled payload length in bytes.
         */
        std::size_t payload_size{0U};

        /**
         * @brief Lease token emitted by MeshCore.
         */
        uint64_t buffer_token{INVALID_BUFFER_TOKEN};

        /**
         * @brief Reliability mode on completion.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Sequence number on completion.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Shared backing storage pin keeping payload memory valid independently of MeshCore lifetime.
         */
        std::shared_ptr<void> backing_storage_pin{};
    };

    /**
     * @brief Test observer capturing decoded handshakes, extension frames, backpressure pauses, and leased payloads.
     */
    class RecordingMeshCoreObserver : public MeshCoreInboundObserver
    {
    public:
        /**
         * @brief Flag controlling whether handshake is currently marked complete for subsequent frames.
         */
        bool handshake_completed{false};

        /**
         * @brief Flag controlling whether incoming assembled messages can be accepted immediately.
         */
        bool delivery_capacity_available{true};

        /**
         * @brief Count of protocol violation notifications observed.
         */
        std::size_t violation_count{0U};

        /**
         * @brief Count of backpressure pause requests observed.
         */
        std::size_t backpressure_pause_count{0U};

        /**
         * @brief Captured decoded handshake frames.
         */
        std::vector<DecodedHandshakeFrame> handshakes{};

        /**
         * @brief Captured zero-copy assembled messages.
         */
        std::vector<CapturedLeasedMessage> assembled_messages{};

        /**
         * @brief Record a protocol violation.
         */
        void on_protocol_violation() override
        {
            ++this->violation_count;
        }

        /**
         * @brief Report whether the test peer handshake has completed.
         * @returns True when handshake_completed is enabled.
         */
        [[nodiscard]] bool is_handshake_completed() const override
        {
            return this->handshake_completed;
        }

        /**
         * @brief Capture decoded handshake metadata and mark handshake complete.
         * @param handshake_frame Decoded handshake frame structure.
         * @returns Always true for test observer continuity.
         */
        [[nodiscard]] bool on_handshake_frame(DecodedHandshakeFrame const &handshake_frame) override
        {
            this->handshakes.push_back(handshake_frame);
            this->handshake_completed = true;
            return true;
        }

        /**
         * @brief Report that no per-session drops exist in unit test harness.
         * @returns Always false.
         */
        [[nodiscard]] bool is_sequence_dropped_on_session(NodeIdentifier const &, uint64_t) const override
        {
            return false;
        }

        /**
         * @brief Allow every incoming subject in test observer.
         * @returns IncomingSubjectFilterAction::ALLOW.
         */
        [[nodiscard]] IncomingSubjectFilterAction evaluate_incoming_subject_filter(NodeIdentifier const &, uint64_t, std::optional<std::string_view>, uint32_t) override
        {
            return IncomingSubjectFilterAction::ALLOW;
        }

        /**
         * @brief Report strict passing disabled in standalone core observer tests.
         * @returns Always false.
         */
        [[nodiscard]] bool is_strict_passing_active() const override
        {
            return false;
        }

        /**
         * @brief Allow all subjects for relay queries.
         * @returns Always true.
         */
        [[nodiscard]] bool is_strict_subject_allowed_on_any_peer(NodeIdentifier const &, std::string_view, EndpointIdentifier) const override
        {
            return true;
        }

        /**
         * @brief Decline downstream relaying in single-receiver unit test observer.
         * @returns Always false.
         */
        [[nodiscard]] bool on_relay_data_frame(DecodedDataFrame const &, EndpointIdentifier, TransportHandle, bool, std::string_view) override
        {
            return false;
        }

        /**
         * @brief Record a backpressure pause notification.
         */
        void on_backpressure_pause_requested(TransportHandle) override
        {
            ++this->backpressure_pause_count;
        }

        /**
         * @brief Report configured inbound delivery capacity.
         * @returns Value of delivery_capacity_available.
         */
        [[nodiscard]] bool has_inbound_delivery_capacity() const override
        {
            return this->delivery_capacity_available;
        }

        /**
         * @brief Capture an assembled zero-copy leased message buffer.
         * @param assembled_message Delivered leased buffer metadata and backing pin.
         * @param sequence_number Logical sequence number of completed message.
         * @param reliability_mode Reliability mode of completed message.
         */
        void on_message_assembled(AssembledMessageBuffer &&assembled_message) override
        {
            CapturedLeasedMessage captured;
            captured.subject = std::string(assembled_message.subject);
            captured.source_node_identifier = assembled_message.source_node_identifier;
            captured.timestamp_milliseconds = assembled_message.timestamp_milliseconds;
            captured.payload_pointer = assembled_message.payload_buffer.data;
            captured.payload_size = assembled_message.payload_size;
            captured.buffer_token = assembled_message.payload_buffer.token;
            captured.reliability_mode = assembled_message.reliability_mode;
            captured.sequence_number = assembled_message.sequence_number;
            captured.backing_storage_pin = std::move(assembled_message.payload_buffer.storage_pin);
            this->assembled_messages.push_back(std::move(captured));
        }
    };

    /**
     * @brief Observer configured for queued pull-based completion without eager callback dispatch.
     */
    class PullQueueMeshCoreObserver final : public MeshCoreInboundObserver
    {
    public:
        /**
         * @brief Report zero push capacity so completed messages queue into MeshCore::pop_completed_message.
         * @returns Always false.
         */
        [[nodiscard]] bool has_inbound_delivery_capacity() const noexcept override
        {
            return false;
        }
    };

    /**
     * @brief Generate deterministic patterned test payload bytes.
     * @param payload_size Number of bytes to populate.
     * @param seed_value Seed offset distinguishing different messages.
     * @returns Vector of deterministic test bytes.
     */
    [[nodiscard]] std::vector<uint8_t> make_test_payload(std::size_t const payload_size, uint8_t const seed_value)
    {
        constexpr uint32_t PATTERN_STEP = 97U;
        constexpr uint32_t BYTE_MODULUS = 251U;
        std::vector<uint8_t> bytes(payload_size, 0U);
        for (std::size_t byte_index = 0U; byte_index < payload_size; ++byte_index)
            bytes[byte_index] = static_cast<uint8_t>((((byte_index * PATTERN_STEP) + seed_value) % BYTE_MODULUS));
        return bytes;
    }

    /**
     * @brief Build a small bounded MeshCoreConfiguration tailored for fast unit tests.
     * @returns Populated MeshCoreConfiguration with 4 fixed slots of 4 KiB each.
     */
    [[nodiscard]] MeshCoreConfiguration make_compact_test_configuration() noexcept
    {
        MeshCoreConfiguration configuration;
        configuration.arena_size_bytes = (4U * 4096U);
        configuration.arena_slot_size_bytes = 4096U;
        configuration.arena_maximum_heap_overflow_bytes = (1024U * 1024U);
        configuration.maximum_message_size_bytes = (512U * 1024U);
        configuration.maximum_frame_payload_bytes = 16384U;
        configuration.drop_cache_capacity = 128U;
        configuration.deduplication_cache_capacity = 256U;
        configuration.unreliable_reassembly_timeout_milliseconds = 200U;
        configuration.reliable_reassembly_timeout_milliseconds = 500U;
        configuration.reassembly_context_pool_capacity = 32U;
        configuration.wire_headroom_bytes = 0U;
        configuration.leased_message_buffer_capacity = 16U;
        configuration.maximum_active_reassembly_contexts = 8U;
        return configuration;
    }

    /**
     * @brief Encode an entire message into wire frames using MeshCore's chunking and framing APIs.
     * @param sender_core Configured sender MeshCore instance.
     * @param subject Topic subject string view.
     * @param payload Payload byte vector.
     * @param reliability_mode Reliability mode.
     * @param timestamp_milliseconds Origin creation timestamp in milliseconds.
     * @returns Vector of length-prefixed wire frames ready for transmission.
     */
    [[nodiscard]] std::vector<std::vector<uint8_t>> encode_message_frames(MeshCore &sender_core, std::string_view const subject, std::vector<uint8_t> const &payload, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds)
    {
        std::optional<OutboundChunkPlan> const plan = sender_core.calculate_outbound_plan(subject, payload.size(), reliability_mode);
        if (!plan.has_value())
            return {};

        uint64_t const sequence_number = sender_core.allocate_sequence_number();
        std::vector<std::vector<uint8_t>> frames;
        frames.reserve(plan->total_chunks);
        std::vector<uint8_t> scratch_wire((MeshCoreTestAccess::arena_statistics(sender_core).slot_size_bytes + 1024U), 0U);

        std::size_t offset = 0U;
        for (uint32_t chunk_index = 0U; chunk_index < plan->total_chunks; ++chunk_index)
        {
            std::size_t const capacity = ((chunk_index == 0U) ? static_cast<std::size_t>(plan->chunk_zero_capacity) : static_cast<std::size_t>(plan->continuation_capacity));
            std::size_t const remaining = ((payload.size() > offset) ? (payload.size() - offset) : 0U);
            std::size_t const slice_length = std::min(capacity, remaining);
            uint8_t const *const slice_pointer = (((slice_length > 0U) && !payload.empty()) ? (payload.data() + offset) : nullptr);
            std::string_view const chunk_subject = ((chunk_index == 0U) ? subject : std::string_view{});

            std::size_t const written = sender_core.encode_data_chunk_into(chunk_subject, sequence_number, chunk_index, plan->total_chunks, reliability_mode, timestamp_milliseconds, slice_pointer, slice_length, scratch_wire.data(), scratch_wire.size());
            if (written == 0U)
                return {};

            frames.emplace_back(scratch_wire.data(), (scratch_wire.data() + written));
            offset += slice_length;
        }

        return frames;
    }
} // namespace

TEST(MeshCoreSuite, HandshakeFrameRoundTrip)
{
    MeshCoreConfiguration const configuration = make_compact_test_configuration();
    MeshCore sender_core(configuration);
    MeshCore receiver_core(configuration);

    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);
    receiver_core.set_local_node_identifier(RECEIVER_NODE_IDENTIFIER);

    ASSERT_TRUE(MeshCoreTestAccess::has_local_node_identifier(sender_core));
    EXPECT_EQ(sender_core.local_node_identifier(), SENDER_NODE_IDENTIFIER);

    constexpr uint16_t ADVERTISED_PORT = 9443U;
    std::vector<uint8_t> handshake_wire(512U, 0U);
    std::size_t const handshake_length = sender_core.encode_handshake_into(handshake_wire.data(), handshake_wire.size(), ADVERTISED_PORT);
    ASSERT_GT(handshake_length, 0U);

    RecordingMeshCoreObserver observer;
    TransportHandle const stream_handle = make_transport_handle(101ULL);
    auto const now = std::chrono::steady_clock::now();

    ASSERT_TRUE(receiver_core.ingest_stream_bytes(stream_handle, handshake_wire.data(), handshake_length, EndpointIdentifier::INVALID, now, observer));
    ASSERT_EQ(observer.handshakes.size(), 1U);
    EXPECT_EQ(observer.handshakes[0].source_identifier, SENDER_NODE_IDENTIFIER);
    EXPECT_TRUE(observer.handshakes[0].is_supported_protocol_version);
    EXPECT_TRUE(observer.handshakes[0].has_listen_port);
    EXPECT_EQ(observer.handshakes[0].listen_port, static_cast<uint32_t>(ADVERTISED_PORT));
    EXPECT_EQ(observer.violation_count, 0U);
}

TEST(MeshCoreSuite, MultiChunkDataRoundTripBufferTokenReleaseAndArenaRecycling)
{
    MeshCoreConfiguration const configuration = make_compact_test_configuration();
    MeshCore sender_core(configuration);
    MeshCore receiver_core(configuration);
    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);
    receiver_core.set_local_node_identifier(RECEIVER_NODE_IDENTIFIER);

    // Payload fits in a single arena slab slot (4096 bytes) after spanning two chunks.
    constexpr std::size_t PAYLOAD_BYTES = 3800U;
    constexpr int64_t ORIGIN_TIMESTAMP = 1700001112223LL;
    std::vector<uint8_t> const expected_payload = make_test_payload(PAYLOAD_BYTES, 7U);
    std::vector<std::vector<uint8_t>> const wire_frames = encode_message_frames(sender_core, "sensor.telemetry", expected_payload, ReliabilityMode::RELIABLE, ORIGIN_TIMESTAMP);
    ASSERT_GE(wire_frames.size(), 2U);

    RecordingMeshCoreObserver observer;
    observer.handshake_completed = true;
    TransportHandle const stream_handle = make_transport_handle(201ULL);
    auto const now = std::chrono::steady_clock::now();

    std::size_t const initial_free_slots = MeshCoreTestAccess::arena_statistics(receiver_core).available_slots;

    for (std::vector<uint8_t> const &frame : wire_frames)
        ASSERT_TRUE(receiver_core.ingest_stream_bytes(stream_handle, frame.data(), frame.size(), EndpointIdentifier::INVALID, now, observer));

    ASSERT_EQ(observer.assembled_messages.size(), 1U);
    CapturedLeasedMessage const &delivered = observer.assembled_messages[0];
    EXPECT_EQ(delivered.subject, "sensor.telemetry");
    EXPECT_EQ(delivered.source_node_identifier, SENDER_NODE_IDENTIFIER);
    EXPECT_EQ(delivered.timestamp_milliseconds, ORIGIN_TIMESTAMP);
    EXPECT_EQ(delivered.payload_size, PAYLOAD_BYTES);
    ASSERT_NE(delivered.payload_pointer, nullptr);
    EXPECT_NE(delivered.buffer_token, INVALID_BUFFER_TOKEN);
    EXPECT_NE(delivered.backing_storage_pin, nullptr);
    EXPECT_EQ(std::memcmp(delivered.payload_pointer, expected_payload.data(), PAYLOAD_BYTES), 0);

    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(receiver_core), 1U);
    EXPECT_EQ(MeshCoreTestAccess::arena_statistics(receiver_core).available_slots, (initial_free_slots - 1U));

    EXPECT_FALSE(receiver_core.release_buffer(INVALID_BUFFER_TOKEN));
    EXPECT_TRUE(receiver_core.release_buffer(delivered.buffer_token));
    EXPECT_FALSE(receiver_core.release_buffer(delivered.buffer_token));
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(receiver_core), 0U);
    EXPECT_EQ(MeshCoreTestAccess::arena_statistics(receiver_core).available_slots, initial_free_slots);
}

TEST(MeshCoreSuite, PayloadSurvivesMeshCoreDestructionForBothSlabAndHeapOverflow)
{
    MeshCoreConfiguration const configuration = make_compact_test_configuration();
    MeshCore sender_core(configuration);
    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);

    auto receiver_core = std::make_unique<MeshCore>(configuration);
    receiver_core->set_local_node_identifier(RECEIVER_NODE_IDENTIFIER);

    constexpr std::size_t SLAB_PAYLOAD_BYTES = 1024U;
    constexpr std::size_t OVERFLOW_PAYLOAD_BYTES = 12000U;
    std::vector<uint8_t> const expected_slab = make_test_payload(SLAB_PAYLOAD_BYTES, 13U);
    std::vector<uint8_t> const expected_overflow = make_test_payload(OVERFLOW_PAYLOAD_BYTES, 41U);

    std::vector<std::vector<uint8_t>> const slab_frames = encode_message_frames(sender_core, "topic.slab", expected_slab, ReliabilityMode::RELIABLE, 100LL);
    std::vector<std::vector<uint8_t>> const overflow_frames = encode_message_frames(sender_core, "topic.overflow", expected_overflow, ReliabilityMode::RELIABLE, 200LL);
    ASSERT_FALSE(slab_frames.empty());
    ASSERT_GE(overflow_frames.size(), 3U);

    RecordingMeshCoreObserver observer;
    observer.handshake_completed = true;
    TransportHandle const stream_handle = make_transport_handle(301ULL);
    auto const now = std::chrono::steady_clock::now();

    for (std::vector<uint8_t> const &frame : slab_frames)
        ASSERT_TRUE(receiver_core->ingest_stream_bytes(stream_handle, frame.data(), frame.size(), EndpointIdentifier::INVALID, now, observer));

    for (std::vector<uint8_t> const &frame : overflow_frames)
        ASSERT_TRUE(receiver_core->ingest_stream_bytes(stream_handle, frame.data(), frame.size(), EndpointIdentifier::INVALID, now, observer));

    ASSERT_EQ(observer.assembled_messages.size(), 2U);
    EXPECT_GT(MeshCoreTestAccess::arena_statistics(*receiver_core).current_heap_overflow_bytes, 0U);

    // Destroy MeshCore while backing_storage_pin handles remain held by observer.assembled_messages.
    receiver_core.reset();

    EXPECT_EQ(std::memcmp(observer.assembled_messages[0].payload_pointer, expected_slab.data(), SLAB_PAYLOAD_BYTES), 0);
    EXPECT_EQ(std::memcmp(observer.assembled_messages[1].payload_pointer, expected_overflow.data(), OVERFLOW_PAYLOAD_BYTES), 0);

    observer.assembled_messages.clear();
}

TEST(MeshCoreSuite, BackpressureDeferredAssemblyPullAndStreamEviction)
{
    MeshCoreConfiguration receiver_configuration = make_compact_test_configuration();
    receiver_configuration.arena_maximum_heap_overflow_bytes = 0U;
    MeshCore sender_core(make_compact_test_configuration());
    MeshCore receiver_core(receiver_configuration);
    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);

    std::vector<uint8_t> const expected_payload = make_test_payload(512U, 99U);
    std::vector<std::vector<uint8_t>> const frames = encode_message_frames(sender_core, "topic.deferred", expected_payload, ReliabilityMode::RELIABLE, 555LL);
    ASSERT_EQ(frames.size(), 1U);

    RecordingMeshCoreObserver observer;
    observer.handshake_completed = true;
    observer.delivery_capacity_available = false;

    TransportHandle const stream_handle = make_transport_handle(401ULL);
    auto const start_time = std::chrono::steady_clock::now();

    ASSERT_TRUE(receiver_core.ingest_stream_bytes(stream_handle, frames[0].data(), frames[0].size(), EndpointIdentifier::INVALID, start_time, observer));
    EXPECT_EQ(observer.assembled_messages.size(), 0U);
    EXPECT_TRUE(receiver_core.has_pending_assemblies());
    EXPECT_GE(observer.backpressure_pause_count, 1U);

    // Saturate fixed arena slots so reliable pop_completed_message leaves the entry queued for retry.
    std::vector<LeasedBuffer> saturation_leases;
    while (MeshCoreTestAccess::arena_statistics(receiver_core).available_slots > 0U)
    {
        LeasedBuffer lease = receiver_core.acquire_buffer(4096U);
        if (lease.data == nullptr)
            break;
        saturation_leases.push_back(std::move(lease));
    }

    AssembledMessageBuffer popped_buffer;
    std::string popped_subject;
    EXPECT_FALSE(receiver_core.pop_completed_message(popped_buffer, popped_subject));
    EXPECT_TRUE(receiver_core.has_pending_assemblies());

    for (LeasedBuffer const &lease : saturation_leases)
        EXPECT_TRUE(receiver_core.release_buffer(lease.token));
    saturation_leases.clear();

    // Subsequent pop succeeds with intact payload, metadata, and releasable token.
    ASSERT_TRUE(receiver_core.pop_completed_message(popped_buffer, popped_subject));
    EXPECT_FALSE(receiver_core.has_pending_assemblies());
    EXPECT_EQ(popped_subject, "topic.deferred");
    EXPECT_EQ(popped_buffer.subject, "topic.deferred");
    EXPECT_EQ(popped_buffer.stream_handle, stream_handle);
    EXPECT_EQ(popped_buffer.reliability_mode, ReliabilityMode::RELIABLE);
    EXPECT_GT(popped_buffer.sequence_number, 0ULL);
    EXPECT_EQ(popped_buffer.payload_size, expected_payload.size());
    EXPECT_EQ(std::memcmp(popped_buffer.payload_buffer.data, expected_payload.data(), expected_payload.size()), 0);
    EXPECT_TRUE(receiver_core.release_buffer(popped_buffer.payload_buffer.token));

    // Verify incomplete reliable sequence expiration reports the timed-out stream handle.
    std::vector<uint8_t> const large_payload = make_test_payload(6000U, 3U);
    std::vector<std::vector<uint8_t>> const incomplete_frames = encode_message_frames(sender_core, "topic.timeout", large_payload, ReliabilityMode::RELIABLE, 777LL);
    ASSERT_GE(incomplete_frames.size(), 2U);

    observer.delivery_capacity_available = true;
    TransportHandle const stale_stream = make_transport_handle(402ULL);
    ASSERT_TRUE(receiver_core.ingest_stream_bytes(stale_stream, incomplete_frames[0].data(), incomplete_frames[0].size(), EndpointIdentifier::INVALID, start_time, observer));

    std::vector<TransportHandle> expired_streams;
    receiver_core.evict_expired((start_time + std::chrono::milliseconds(600)), &expired_streams);
    ASSERT_EQ(expired_streams.size(), 1U);
    EXPECT_EQ(expired_streams[0], stale_stream);
}

TEST(MeshCoreSuite, PullQueueRoundTripResetAndTimeoutEviction)
{
    MeshCoreConfiguration const configuration = make_compact_test_configuration();
    MeshCore sender_core(configuration);
    MeshCore receiver_core(configuration);
    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);

    std::vector<uint8_t> const expected_payload = make_test_payload(5000U, 21U);
    std::vector<std::vector<uint8_t>> const frames = encode_message_frames(sender_core, "buffered.topic", expected_payload, ReliabilityMode::UNRELIABLE, 9999LL);
    ASSERT_GE(frames.size(), 2U);

    PullQueueMeshCoreObserver pull_observer;
    auto const base_time = std::chrono::steady_clock::time_point(std::chrono::milliseconds(1000));
    for (std::size_t chunk_index = 0U; chunk_index < (frames.size() - 1U); ++chunk_index)
    {
        ASSERT_TRUE(receiver_core.ingest_stream_bytes(TransportHandle::INVALID, frames[chunk_index].data(), frames[chunk_index].size(), EndpointIdentifier::INVALID, base_time, pull_observer));
        EXPECT_FALSE(receiver_core.has_pending_assemblies());
    }

    // Earlier monotonic timestamp must not evict active unreliable reassembly.
    receiver_core.evict_expired(std::chrono::steady_clock::time_point(std::chrono::milliseconds(500)));

    ASSERT_TRUE(receiver_core.ingest_stream_bytes(TransportHandle::INVALID, frames.back().data(), frames.back().size(), EndpointIdentifier::INVALID, base_time, pull_observer));
    ASSERT_TRUE(receiver_core.has_pending_assemblies());

    std::vector<uint8_t> output_buffer(8192U, 0U);
    CompletedMessageMetadata metadata;
    ASSERT_TRUE(receiver_core.pop_completed_message(output_buffer.data(), output_buffer.size(), metadata));
    EXPECT_EQ(std::string(reinterpret_cast<char const *>(output_buffer.data()), metadata.subject_length), "buffered.topic");
    EXPECT_EQ(metadata.payload_size, expected_payload.size());
    EXPECT_EQ(metadata.timestamp_milliseconds, 9999LL);
    EXPECT_EQ(metadata.source_node_identifier, SENDER_NODE_IDENTIFIER);
    EXPECT_EQ(metadata.reliability_mode, ReliabilityMode::UNRELIABLE);
    EXPECT_EQ(metadata.stream_handle, TransportHandle::INVALID);
    EXPECT_EQ(std::memcmp((output_buffer.data() + metadata.subject_length), expected_payload.data(), metadata.payload_size), 0);
    EXPECT_FALSE(receiver_core.has_pending_assemblies());

    // Timeout eviction drops staged incomplete context when age reaches threshold.
    std::vector<uint8_t> const second_payload = make_test_payload(5000U, 55U);
    std::vector<std::vector<uint8_t>> const second_frames = encode_message_frames(sender_core, "buffered.expire", second_payload, ReliabilityMode::UNRELIABLE, 10000LL);
    ASSERT_GE(second_frames.size(), 2U);
    ASSERT_TRUE(receiver_core.ingest_stream_bytes(TransportHandle::INVALID, second_frames[0].data(), second_frames[0].size(), EndpointIdentifier::INVALID, base_time, pull_observer));
    auto const expired_time = (base_time + std::chrono::milliseconds(250));
    receiver_core.evict_expired(expired_time);
    ASSERT_TRUE(receiver_core.ingest_stream_bytes(TransportHandle::INVALID, second_frames.back().data(), second_frames.back().size(), EndpointIdentifier::INVALID, expired_time, pull_observer));
    EXPECT_FALSE(receiver_core.has_pending_assemblies());

    receiver_core.reset();
    EXPECT_EQ(MeshCoreTestAccess::arena_statistics(receiver_core).available_slots, MeshCoreTestAccess::arena_statistics(receiver_core).total_slots);
}

TEST(MeshCoreSuite, LeasedWireFrameEncodingRelayWrappingAndRoundTrip)
{
    constexpr std::size_t WIRE_HEADROOM = 16U;
    MeshCoreConfiguration sender_configuration = make_compact_test_configuration();
    sender_configuration.wire_headroom_bytes = WIRE_HEADROOM;
    sender_configuration.arena_size_bytes = (6U * 4096U);

    MeshCore sender_core(sender_configuration);
    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);

    MeshCore receiver_core(make_compact_test_configuration());
    receiver_core.set_local_node_identifier(RECEIVER_NODE_IDENTIFIER);

    // Measure, lease, and encode handshake wire frame preserving leading headroom.
    std::size_t handshake_varint_length = 0U;
    std::size_t const handshake_wire_length = sender_core.encode_handshake_into(nullptr, 0U, 28100U, &handshake_varint_length);
    ASSERT_GT(handshake_wire_length, 0U);
    ASSERT_GT(handshake_varint_length, 0U);

    LeasedBuffer handshake_lease = sender_core.acquire_buffer((WIRE_HEADROOM + handshake_wire_length));
    ASSERT_NE(handshake_lease.data, nullptr);
    EXPECT_NE(handshake_lease.token, INVALID_BUFFER_TOKEN);
    std::size_t const encoded_handshake_length = sender_core.encode_handshake_into((handshake_lease.data + WIRE_HEADROOM), (handshake_lease.capacity - WIRE_HEADROOM), 28100U, &handshake_varint_length);
    EXPECT_EQ(encoded_handshake_length, handshake_wire_length);

    RecordingMeshCoreObserver observer;
    TransportHandle const stream_handle = make_transport_handle(901ULL);
    auto const start_time = std::chrono::steady_clock::now();

    ASSERT_TRUE(receiver_core.ingest_stream_bytes(stream_handle, (handshake_lease.data + WIRE_HEADROOM), handshake_wire_length, EndpointIdentifier::INVALID, start_time, observer));
    ASSERT_EQ(observer.handshakes.size(), 1U);
    EXPECT_EQ(observer.handshakes[0].listen_port, 28100U);
    EXPECT_TRUE(sender_core.release_buffer(handshake_lease.token));

    // Encode multi-chunk data frames into leased arena buffers with byte-by-byte fragmented delivery and relay copy.
    observer.handshake_completed = true;
    std::string const maximum_subject(MAXIMUM_SUBJECT_LENGTH, 't');
    std::vector<uint8_t> const original_payload = make_test_payload(5200U, 17U);
    std::optional<OutboundChunkPlan> const plan = sender_core.calculate_outbound_plan(maximum_subject, original_payload.size(), ReliabilityMode::RELIABLE);
    ASSERT_TRUE(plan.has_value());
    ASSERT_GE(plan->total_chunks, 2U);

    std::vector<LeasedBuffer> data_leases;
    std::vector<std::size_t> data_wire_lengths;
    std::size_t payload_offset = 0U;
    for (uint32_t chunk_index = 0U; chunk_index < plan->total_chunks; ++chunk_index)
    {
        uint32_t const capacity = ((chunk_index == 0U) ? plan->chunk_zero_capacity : plan->continuation_capacity);
        std::size_t const remaining = (original_payload.size() - payload_offset);
        std::size_t const slice_length = std::min<std::size_t>(remaining, static_cast<std::size_t>(capacity));
        std::string_view const chunk_subject = ((chunk_index == 0U) ? std::string_view(maximum_subject) : std::string_view{});
        std::size_t const measured_bytes = sender_core.encode_data_chunk_into(chunk_subject, 42ULL, chunk_index, plan->total_chunks, ReliabilityMode::RELIABLE, 123456LL, (original_payload.data() + payload_offset), slice_length, nullptr, 0U);
        ASSERT_GT(measured_bytes, 0U);

        LeasedBuffer lease = sender_core.acquire_buffer((WIRE_HEADROOM + measured_bytes));
        ASSERT_NE(lease.data, nullptr);
        std::size_t const written_bytes = sender_core.encode_data_chunk_into(chunk_subject, 42ULL, chunk_index, plan->total_chunks, ReliabilityMode::RELIABLE, 123456LL, (original_payload.data() + payload_offset), slice_length, (lease.data + WIRE_HEADROOM), (lease.capacity - WIRE_HEADROOM));
        EXPECT_EQ(written_bytes, measured_bytes);
        data_leases.push_back(std::move(lease));
        data_wire_lengths.push_back(written_bytes);
        payload_offset += slice_length;
    }

    // Relay Chunk zero into a separate leased buffer and verify identical wire bytes + headroom.
    LeasedBuffer relay_lease = sender_core.acquire_buffer((WIRE_HEADROOM + data_wire_lengths[0]));
    ASSERT_NE(relay_lease.data, nullptr);
    std::memcpy((relay_lease.data + WIRE_HEADROOM), (data_leases[0].data + WIRE_HEADROOM), data_wire_lengths[0]);
    EXPECT_EQ(std::memcmp((relay_lease.data + WIRE_HEADROOM), (data_leases[0].data + WIRE_HEADROOM), data_wire_lengths[0]), 0);
    EXPECT_TRUE(sender_core.release_buffer(relay_lease.token));

    std::vector<uint8_t> concatenated_wire;
    for (std::size_t index = 0U; index < data_leases.size(); ++index)
    {
        concatenated_wire.insert(concatenated_wire.end(), (data_leases[index].data + WIRE_HEADROOM), ((data_leases[index].data + WIRE_HEADROOM) + data_wire_lengths[index]));
        EXPECT_TRUE(sender_core.release_buffer(data_leases[index].token));
    }

    std::size_t cursor = 0U;
    std::size_t step_bytes = 1U;
    while (cursor < concatenated_wire.size())
    {
        std::size_t const slice_length = std::min(step_bytes, (concatenated_wire.size() - cursor));
        ASSERT_TRUE(receiver_core.ingest_stream_bytes(stream_handle, (concatenated_wire.data() + cursor), slice_length, EndpointIdentifier::INVALID, start_time, observer));
        cursor += slice_length;
        step_bytes = ((step_bytes == 1U) ? 13U : ((step_bytes == 13U) ? 37U : 1U));
    }

    ASSERT_EQ(observer.assembled_messages.size(), 1U);
    EXPECT_EQ(observer.assembled_messages[0].subject, maximum_subject);
    EXPECT_EQ(observer.assembled_messages[0].payload_size, original_payload.size());
    EXPECT_EQ(observer.assembled_messages[0].timestamp_milliseconds, 123456LL);
    EXPECT_EQ(std::memcmp(observer.assembled_messages[0].payload_pointer, original_payload.data(), original_payload.size()), 0);
    EXPECT_TRUE(receiver_core.release_buffer(observer.assembled_messages[0].buffer_token));

    // Verify raw buffer leasing and deterministic direct chunk injection.
    LeasedBuffer raw_lease = sender_core.acquire_buffer(256U);
    ASSERT_NE(raw_lease.data, nullptr);
    EXPECT_GE(raw_lease.capacity, 256U);
    EXPECT_TRUE(sender_core.release_buffer(raw_lease.token));
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(sender_core), 0U);

    bool direct_accepted = false;
    std::string direct_subject;
    std::vector<uint8_t> const direct_payload = make_test_payload(300U, 9U);
    EXPECT_FALSE(MeshCoreTestAccess::process_chunk_direct(receiver_core, SENDER_NODE_IDENTIFIER, 88ULL, 0U, 2U, direct_payload.data(), 150U, std::string_view("direct/topic"), ReliabilityMode::RELIABLE, 500LL, stream_handle, direct_accepted, start_time, direct_subject).has_value());
    EXPECT_TRUE(direct_accepted);
    EXPECT_TRUE(MeshCoreTestAccess::has_active_reassembly_context(receiver_core, SENDER_NODE_IDENTIFIER, 88ULL));
    EXPECT_EQ(MeshCoreTestAccess::active_reassembly_context_count(receiver_core), 1U);

    std::optional<AssembledMessageBuffer> direct_completed = MeshCoreTestAccess::process_chunk_direct(receiver_core, SENDER_NODE_IDENTIFIER, 88ULL, 1U, 2U, (direct_payload.data() + 150U), 150U, std::nullopt, ReliabilityMode::RELIABLE, 500LL, stream_handle, direct_accepted, start_time, direct_subject);
    ASSERT_TRUE(direct_completed.has_value());
    EXPECT_EQ(direct_subject, "direct/topic");
    EXPECT_EQ(direct_completed->subject, "direct/topic");
    EXPECT_EQ(direct_completed->payload_size, 300U);
    EXPECT_EQ(std::memcmp(direct_completed->payload_buffer.data, direct_payload.data(), direct_payload.size()), 0);
    EXPECT_TRUE(receiver_core.release_buffer(direct_completed->payload_buffer.token));
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(receiver_core), 0U);
}

TEST(MeshCoreSuite, LeasedBufferGuardsAndExhaustionCheck)
{
    MeshCoreConfiguration tight_configuration = make_compact_test_configuration();
    tight_configuration.arena_size_bytes = (2U * 4096U);
    tight_configuration.arena_slot_size_bytes = 4096U;
    tight_configuration.arena_maximum_heap_overflow_bytes = 0U;

    MeshCore bounded_core(tight_configuration);
    bounded_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);

    // Input validation guards return zero cleanly without touching arena slots.
    std::vector<uint8_t> const valid_payload = make_test_payload(128U, 3U);
    EXPECT_EQ(bounded_core.encode_data_chunk_into("", 1ULL, 0U, 1U, ReliabilityMode::RELIABLE, 0LL, valid_payload.data(), valid_payload.size(), nullptr, 0U), 0U);
    EXPECT_EQ(bounded_core.encode_data_chunk_into("valid/topic", 1ULL, 0U, 1U, ReliabilityMode::RELIABLE, 0LL, nullptr, 64U, nullptr, 0U), 0U);
    EXPECT_EQ(bounded_core.encode_data_chunk_into("valid/topic", 0ULL, 0U, 1U, ReliabilityMode::RELIABLE, 0LL, valid_payload.data(), valid_payload.size(), nullptr, 0U), 0U);
    EXPECT_EQ(MeshCoreTestAccess::arena_statistics(bounded_core).available_slots, 2U);
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(bounded_core), 0U);

    // Zero-byte request acquires a default single arena slot and releases cleanly.
    LeasedBuffer default_slot_lease = bounded_core.acquire_buffer(0U);
    ASSERT_NE(default_slot_lease.data, nullptr);
    EXPECT_TRUE(bounded_core.release_buffer(default_slot_lease.token));
    EXPECT_EQ(MeshCoreTestAccess::arena_statistics(bounded_core).available_slots, 2U);
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(bounded_core), 0U);

    // Request exceeding fixed arena slot size under zero overflow fails cleanly without exhausting slots.
    EXPECT_EQ(bounded_core.acquire_buffer(8192U).data, nullptr);
    EXPECT_EQ(MeshCoreTestAccess::arena_statistics(bounded_core).available_slots, 2U);
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(bounded_core), 0U);
}

TEST(MeshCoreSuite, LongSubjectReusableSliceAndZeroOverflowLeaseCap)
{
    constexpr std::size_t WIRE_HEADROOM = 16U;
    MeshCoreConfiguration strict_configuration = make_compact_test_configuration();
    strict_configuration.arena_size_bytes = (8U * 2048U);
    strict_configuration.arena_slot_size_bytes = 2048U;
    strict_configuration.arena_maximum_heap_overflow_bytes = 0U;
    strict_configuration.leased_message_buffer_capacity = 2U;
    strict_configuration.wire_headroom_bytes = WIRE_HEADROOM;

    MeshCore sender_core(strict_configuration);
    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);

    MeshCoreConfiguration receiver_configuration = make_compact_test_configuration();
    receiver_configuration.arena_size_bytes = (16U * 4096U);
    receiver_configuration.arena_slot_size_bytes = 4096U;
    receiver_configuration.arena_maximum_heap_overflow_bytes = 0U;
    MeshCore receiver_core(receiver_configuration);
    receiver_core.set_local_node_identifier(RECEIVER_NODE_IDENTIFIER);

    // Pre-reserve scratch lease vector and verify long subject (> SSO) multi-chunk round-trip reuses vector capacity.
    std::string const long_subject(200U, 's');
    std::vector<uint8_t> const payload = make_test_payload(2500U, 11U);
    std::optional<OutboundChunkPlan> const plan = sender_core.calculate_outbound_plan(long_subject, payload.size(), ReliabilityMode::RELIABLE);
    ASSERT_TRUE(plan.has_value());
    ASSERT_EQ(plan->total_chunks, 2U);

    std::vector<LeasedBuffer> scratch_leases;
    std::vector<std::size_t> scratch_wire_lengths;
    scratch_leases.reserve(8U);
    std::size_t const initial_capacity = scratch_leases.capacity();

    std::size_t payload_offset = 0U;
    for (uint32_t chunk_index = 0U; chunk_index < plan->total_chunks; ++chunk_index)
    {
        uint32_t const capacity = ((chunk_index == 0U) ? plan->chunk_zero_capacity : plan->continuation_capacity);
        std::size_t const slice_length = std::min<std::size_t>((payload.size() - payload_offset), static_cast<std::size_t>(capacity));
        std::string_view const chunk_subject = ((chunk_index == 0U) ? std::string_view(long_subject) : std::string_view{});
        std::size_t const measured_bytes = sender_core.encode_data_chunk_into(chunk_subject, 88ULL, chunk_index, plan->total_chunks, ReliabilityMode::RELIABLE, 500LL, (payload.data() + payload_offset), slice_length, nullptr, 0U);
        ASSERT_GT(measured_bytes, 0U);
        LeasedBuffer lease = sender_core.acquire_buffer((WIRE_HEADROOM + measured_bytes));
        ASSERT_NE(lease.data, nullptr);
        ASSERT_EQ(sender_core.encode_data_chunk_into(chunk_subject, 88ULL, chunk_index, plan->total_chunks, ReliabilityMode::RELIABLE, 500LL, (payload.data() + payload_offset), slice_length, (lease.data + WIRE_HEADROOM), (lease.capacity - WIRE_HEADROOM)), measured_bytes);
        scratch_leases.push_back(std::move(lease));
        scratch_wire_lengths.push_back(measured_bytes);
        payload_offset += slice_length;
    }

    EXPECT_EQ(scratch_leases.capacity(), initial_capacity);
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(sender_core), 2U);

    // Zero-overflow mode rejects acquiring a 3rd simultaneous lease when leased_message_buffer_capacity is full.
    EXPECT_EQ(sender_core.acquire_buffer(256U).data, nullptr);
    EXPECT_EQ(MeshCoreTestAccess::active_leased_message_buffers(sender_core), 2U);

    // Deliver Chunk 0 first and verify get_active_sequence_subject() returns the exact long subject view before completion.
    RecordingMeshCoreObserver observer;
    observer.handshake_completed = true;
    TransportHandle const stream_handle = make_transport_handle(901U);

    ASSERT_TRUE(receiver_core.ingest_stream_bytes(stream_handle, (scratch_leases[0].data + WIRE_HEADROOM), scratch_wire_lengths[0], EndpointIdentifier{7U}, std::chrono::steady_clock::now(), observer));
    std::optional<std::string_view> const active_subject = receiver_core.get_active_sequence_subject(SENDER_NODE_IDENTIFIER, 88ULL);
    ASSERT_TRUE(active_subject.has_value());
    EXPECT_EQ(active_subject.value(), long_subject);

    for (std::size_t frame_index = 1U; frame_index < scratch_leases.size(); ++frame_index)
        ASSERT_TRUE(receiver_core.ingest_stream_bytes(stream_handle, (scratch_leases[frame_index].data + WIRE_HEADROOM), scratch_wire_lengths[frame_index], EndpointIdentifier{7U}, std::chrono::steady_clock::now(), observer));

    ASSERT_EQ(observer.assembled_messages.size(), 1U);
    EXPECT_EQ(observer.assembled_messages[0].subject, long_subject);
    EXPECT_EQ(observer.assembled_messages[0].payload_size, payload.size());
    EXPECT_EQ(std::memcmp(observer.assembled_messages[0].payload_pointer, payload.data(), payload.size()), 0);

    for (LeasedBuffer const &lease : scratch_leases)
        EXPECT_TRUE(sender_core.release_buffer(lease.token));
    for (CapturedLeasedMessage const &message : observer.assembled_messages)
        if (message.buffer_token != INVALID_BUFFER_TOKEN)
            EXPECT_TRUE(receiver_core.release_buffer(message.buffer_token));
}

TEST(MeshCoreSuite, PullQueueFixedBudgetColdStartSplitAndMultiChunkExceedingInlineCap)
{
    MeshCoreConfiguration configuration = make_compact_test_configuration();
    configuration.arena_size_bytes = (16U * 2048U);
    configuration.arena_slot_size_bytes = 2048U;
    configuration.arena_maximum_heap_overflow_bytes = 0U;
    configuration.maximum_message_size_bytes = 160000U;
    configuration.maximum_frame_payload_bytes = 2560U;
    configuration.reassembly_small_chunk_slot_count = 16U;
    configuration.reassembly_large_chunk_slot_count = 128U;
    configuration.reassembly_context_pool_capacity = 4U;
    configuration.stream_decoder_buffer_capacity = 4U;
    configuration.maximum_active_reassembly_contexts = 4U;

    MeshCore sender_core(configuration);
    sender_core.set_local_node_identifier(SENDER_NODE_IDENTIFIER);
    MeshCore receiver_core(configuration);
    receiver_core.set_local_node_identifier(RECEIVER_NODE_IDENTIFIER);

    // 105,000 bytes over 2048-byte slots spans ~70 reliable chunks (> 64 inline capacity).
    constexpr std::size_t MULTI_CHUNK_PAYLOAD_BYTES = 105000U;
    std::string const subject = "fixed.budget.large_reliable";
    std::vector<uint8_t> const expected_payload = make_test_payload(MULTI_CHUNK_PAYLOAD_BYTES, 73U);
    std::vector<std::vector<uint8_t>> const frames = encode_message_frames(sender_core, subject, expected_payload, ReliabilityMode::RELIABLE, 88888LL);
    ASSERT_GT(frames.size(), MESH_CORE_MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY);

    PullQueueMeshCoreObserver pull_observer;
    TransportHandle const cold_stream = make_transport_handle(55ULL);
    auto const delivery_time = std::chrono::steady_clock::time_point(std::chrono::milliseconds(4000));

    // Cold-start split delivery of chunk 0 across two calls without prior warm-up.
    std::size_t const split_offset = (frames[0].size() / 2U);
    ASSERT_TRUE(receiver_core.ingest_stream_bytes(cold_stream, frames[0].data(), split_offset, EndpointIdentifier::INVALID, delivery_time, pull_observer));
    EXPECT_FALSE(receiver_core.has_pending_assemblies());
    ASSERT_TRUE(receiver_core.ingest_stream_bytes(cold_stream, (frames[0].data() + split_offset), (frames[0].size() - split_offset), EndpointIdentifier::INVALID, delivery_time, pull_observer));

    for (std::size_t frame_index = 1U; frame_index < frames.size(); ++frame_index)
        ASSERT_TRUE(receiver_core.ingest_stream_bytes(cold_stream, frames[frame_index].data(), frames[frame_index].size(), EndpointIdentifier::INVALID, delivery_time, pull_observer));

    ASSERT_TRUE(receiver_core.has_pending_assemblies());

    std::vector<uint8_t> output_buffer((MULTI_CHUNK_PAYLOAD_BYTES + MAXIMUM_SUBJECT_LENGTH), 0U);
    CompletedMessageMetadata metadata;
    ASSERT_TRUE(receiver_core.pop_completed_message(output_buffer.data(), output_buffer.size(), metadata));
    EXPECT_EQ(std::string(reinterpret_cast<char const *>(output_buffer.data()), metadata.subject_length), subject);
    EXPECT_EQ(metadata.payload_size, expected_payload.size());
    EXPECT_EQ(metadata.timestamp_milliseconds, 88888LL);
    EXPECT_EQ(std::memcmp((output_buffer.data() + metadata.subject_length), expected_payload.data(), metadata.payload_size), 0);
}
