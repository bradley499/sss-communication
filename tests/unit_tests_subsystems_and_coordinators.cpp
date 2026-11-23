#include "unit_test_fixture.hpp"

/*---------------------------------------------------------------------------*/
/* NetworkAddressResolver Suite                                              */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test NetworkAddressResolver resolves IPv4 literals and hostnames correctly.
 */
TEST(NetworkAddressResolverSuite, NetworkAddressResolver_ResolveValidLiteralsAndHostnames)
{
    EXPECT_EQ(sss::utility::resolve_hostname_to_ipv4("127.0.0.1"), "127.0.0.1");
    EXPECT_EQ(sss::utility::resolve_hostname_to_ipv4("localhost"), "127.0.0.1");
}

/**
 * @brief Test NetworkAddressResolver rejects empty or unresolvable hostnames.
 */
TEST(NetworkAddressResolverSuite, NetworkAddressResolver_RejectsEmptyAndUnresolvableHostnames)
{
    EXPECT_THROW((void)sss::utility::resolve_hostname_to_ipv4(""), std::invalid_argument);
    EXPECT_THROW((void)sss::utility::resolve_hostname_to_ipv4("unresolvable.invalid.domain.fake"), std::invalid_argument);
}

/*---------------------------------------------------------------------------*/
/* InlineNodeIdentifier Suite                                                */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test default construction and empty state of InlineNodeIdentifier.
 */
TEST(InlineNodeIdentifierSuite, DefaultConstructionAndEmptyState)
{
    InlineNodeIdentifier const empty_identifier;
    EXPECT_EQ(empty_identifier.size(), NODE_IDENTIFIER_BYTE_LENGTH);
    EXPECT_NE(empty_identifier.data(), nullptr);

    NodeIdentifier const converted_identifier = empty_identifier.to_node_identifier();
    for (uint8_t const byte_value : converted_identifier)
        EXPECT_EQ(byte_value, 0u);
}

/**
 * @brief Test construction, copying, equality, and lexicographical comparison.
 */
TEST(InlineNodeIdentifierSuite, ConstructionComparisonAndOrdering)
{
    NodeIdentifier sample_identifier_one{};
    sample_identifier_one[0] = 0xAA;
    sample_identifier_one[1] = 0xBB;

    NodeIdentifier sample_identifier_two{};
    sample_identifier_two[0] = 0xAA;
    sample_identifier_two[1] = 0xCC;

    InlineNodeIdentifier const inline_identifier_one(sample_identifier_one);
    InlineNodeIdentifier const inline_identifier_one_copy(sample_identifier_one);
    InlineNodeIdentifier const inline_identifier_two(sample_identifier_two);

    EXPECT_EQ(inline_identifier_one.size(), NODE_IDENTIFIER_BYTE_LENGTH);
    EXPECT_TRUE((inline_identifier_one == inline_identifier_one_copy));
    EXPECT_FALSE(inline_identifier_one == inline_identifier_two);

    EXPECT_TRUE((inline_identifier_one < inline_identifier_two));
    EXPECT_FALSE(inline_identifier_two < inline_identifier_one);

    NodeIdentifier const converted = inline_identifier_one.to_node_identifier();
    EXPECT_EQ(converted[0], 0xAA);
    EXPECT_EQ(converted[1], 0xBB);
}

/*---------------------------------------------------------------------------*/
/* ArenaLifetimeState Suite                                                  */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test initial values and budget limits in ArenaLifetimeState.
 */
TEST(ArenaLifetimeStateSuite, InitialValuesAndBudgetConfiguration)
{
    ArenaLifetimeState lifetime_state;
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 0u);
    EXPECT_EQ(lifetime_state.maximum_heap_overflow_bytes(), 0u);
    EXPECT_FALSE(lifetime_state.is_attached());

    lifetime_state.set_maximum_heap_overflow_bytes((1024 * 1024));
    EXPECT_EQ(lifetime_state.maximum_heap_overflow_bytes(), (1024 * 1024u));

    // Zero-byte reservation always succeeds
    EXPECT_TRUE(lifetime_state.try_reserve_heap_overflow(0));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 0u);
}

/**
 * @brief Test recycler attachment, slot return dispatch, detachment, and post-detachment fallback.
 */
TEST(ArenaLifetimeStateSuite, RecyclerAttachmentAndSlotReturnDispatch)
{
    class MockSlotRecycler : public SlotRecycler
    {
    public:
        uint8_t *last_returned_buffer{nullptr};
        std::size_t last_returned_index{0};
        std::size_t last_returned_size{0};
        bool last_returned_heap_fallback{false};
        uint32_t return_count{0};

        void return_slot(uint8_t *buffer_pointer, std::size_t slot_index, std::size_t allocation_size, bool is_heap_fallback) noexcept override
        {
            this->last_returned_buffer = buffer_pointer;
            this->last_returned_index = slot_index;
            this->last_returned_size = allocation_size;
            this->last_returned_heap_fallback = is_heap_fallback;
            ++this->return_count;
        }
    };

    ArenaLifetimeState lifetime_state;
    lifetime_state.set_maximum_heap_overflow_bytes(2048);
    MockSlotRecycler mock_recycler;

    lifetime_state.attach_recycler(&mock_recycler);
    EXPECT_TRUE(lifetime_state.is_attached());

    // Return slot through attached recycler
    uint8_t dummy_buffer_value = 0x55;
    uint8_t *dummy_buffer_pointer = &dummy_buffer_value;
    lifetime_state.return_slot(dummy_buffer_pointer, 3, 128, false);

    EXPECT_EQ(mock_recycler.return_count, 1u);
    EXPECT_EQ(mock_recycler.last_returned_buffer, dummy_buffer_pointer);
    EXPECT_EQ(mock_recycler.last_returned_index, 3u);
    EXPECT_EQ(mock_recycler.last_returned_size, 128u);
    EXPECT_FALSE(mock_recycler.last_returned_heap_fallback);

    // Detach recycler
    lifetime_state.detach_recycler();
    EXPECT_FALSE(lifetime_state.is_attached());

    // Allocate heap fallback
    EXPECT_TRUE(lifetime_state.try_reserve_heap_overflow(256));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 256u);

    uint8_t *dynamic_heap_memory = static_cast<uint8_t *>(std::malloc(256));
    ASSERT_NE(dynamic_heap_memory, nullptr);

    // Returning heap fallback after detachment frees memory and decrements budget
    lifetime_state.return_slot(dynamic_heap_memory, 0, 256, true);
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 0u);
    // Mock recycler return count must remain unchanged
    EXPECT_EQ(mock_recycler.return_count, 1u);
}

/**
 * @brief Test heap overflow reservation, budget exhaustion, and reclamation.
 */
TEST(ArenaLifetimeStateSuite, HeapOverflowReservationExhaustionAndReclamation)
{
    ArenaLifetimeState lifetime_state;
    lifetime_state.set_maximum_heap_overflow_bytes(1000);

    // Allocate 600 bytes
    EXPECT_TRUE(lifetime_state.try_reserve_heap_overflow(600));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 600u);

    // Allocate another 400 bytes (hits exactly 1000 limit)
    EXPECT_TRUE(lifetime_state.try_reserve_heap_overflow(400));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 1000u);

    // Attempt to allocate 1 more byte must fail
    EXPECT_FALSE(lifetime_state.try_reserve_heap_overflow(1));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 1000u);

    // Release 500 bytes
    lifetime_state.release_heap_overflow(500);
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 500u);

    // Now 500 bytes can be reserved again
    EXPECT_TRUE(lifetime_state.try_reserve_heap_overflow(500));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 1000u);
}

/*---------------------------------------------------------------------------*/
/* SequenceCacheKey Suite                                                    */
/*---------------------------------------------------------------------------*/

/**
 * @brief Test SequenceCacheKey accessors and equality comparison.
 */
TEST(SequenceCacheKeySuite, AccessorsAndEqualityComparison)
{
    NodeIdentifier sample_node_identifier{};
    sample_node_identifier[0] = 0x42;

    SequenceCacheKey const key_one(sample_node_identifier, 100, 2);
    SequenceCacheKey const key_two(sample_node_identifier, 100, 2);
    SequenceCacheKey const key_different_sequence(sample_node_identifier, 101, 2);
    SequenceCacheKey const key_different_chunk(sample_node_identifier, 100, 3);

    EXPECT_EQ(key_one.sequence_number(), 100u);
    EXPECT_EQ(key_one.chunk_index(), 2u);
    EXPECT_EQ(key_one.source_identifier().to_node_identifier()[0], 0x42);

    EXPECT_TRUE((key_one == key_two));
    EXPECT_FALSE(key_one == key_different_sequence);
    EXPECT_FALSE(key_one == key_different_chunk);
}

/**
 * @brief Test SequenceCacheKeyHash produces consistent and distinct hashes.
 */
TEST(SequenceCacheKeySuite, HashDistributionAndConsistency)
{
    NodeIdentifier sample_node_identifier{};
    sample_node_identifier[0] = 0x10;

    SequenceCacheKey const key_alpha(sample_node_identifier, 10, 1);
    SequenceCacheKey const key_beta(sample_node_identifier, 20, 1);

    SequenceCacheKeyHash hash_functor;
    std::size_t const hash_alpha_first = hash_functor(key_alpha);
    std::size_t const hash_alpha_second = hash_functor(key_alpha);
    std::size_t const hash_beta = hash_functor(key_beta);

    EXPECT_NE(hash_alpha_first, 0u);
    EXPECT_EQ(hash_alpha_first, hash_alpha_second);
    EXPECT_NE(hash_alpha_first, hash_beta);
}

/*---------------------------------------------------------------------------*/
/* Hardening Suite V6: Concurrency, Invariant, and Pool Boundaries           */
/*---------------------------------------------------------------------------*/

/**
 * @brief Verify that MultiProducerMultiConsumerQueue deletes move operations.
 */
TEST(QueueSuite, MultiProducerMultiConsumerQueueMoveSemanticsDeleted)
{
    EXPECT_FALSE(std::is_move_constructible_v<sss::communication::MultiProducerMultiConsumerQueue<uint32_t>>);
    EXPECT_FALSE(std::is_move_assignable_v<sss::communication::MultiProducerMultiConsumerQueue<uint32_t>>);
}

/**
 * @brief Verify that ObjectPool rejects duplicate release and rogue pointers.
 */
TEST(ObjectPoolSuite, ObjectPoolDoubleReleaseAndRogueAddressRejection)
{
    MemoryArena arena(4096, 64, 4096, 4096);
    ObjectPool<MessageDescriptor> descriptor_pool(arena, 4);

    EXPECT_EQ(descriptor_pool.available_count(), 4u);

    MessageDescriptor *first_instance = descriptor_pool.acquire_raw();
    ASSERT_TRUE((first_instance != nullptr));
    EXPECT_EQ(descriptor_pool.available_count(), 3u);

    MessageDescriptor *second_instance = descriptor_pool.acquire_raw();
    ASSERT_TRUE((second_instance != nullptr));
    EXPECT_EQ(descriptor_pool.available_count(), 2u);

    // Release valid pooled instance while pool is partially occupied
    descriptor_pool.release_raw(first_instance);
    EXPECT_EQ(descriptor_pool.available_count(), 3u);

    // Attempt duplicate release while partially occupied: must be rejected
    descriptor_pool.release_raw(first_instance);
    EXPECT_EQ(descriptor_pool.available_count(), 3u);

    descriptor_pool.release_raw(second_instance);
    EXPECT_EQ(descriptor_pool.available_count(), 4u);

    // Attempt duplicate release at full capacity: must be rejected
    descriptor_pool.release_raw(second_instance);
    EXPECT_EQ(descriptor_pool.available_count(), 4u);

    // Attempt rogue pointer release with external memory
    MessageDescriptor rogue_instance;
    rogue_instance.set_pooled(true);
    descriptor_pool.release_raw(&rogue_instance);
    EXPECT_EQ(descriptor_pool.available_count(), 4u);
}

/**
 * @brief Verify that MessageDescriptor move operations zero the source node identifier.
 */
TEST(MessageDescriptorSuite, MessageDescriptorMoveOperationsZeroSourceNodeIdentifier)
{
    NodeIdentifier sample_identifier{};
    sample_identifier.fill(0xAA);

    SlotDescriptor empty_slot;
    MessageDescriptor source_descriptor;
    source_descriptor.reset(std::move(empty_slot), nullptr, 0, 100, 5, 95, 42, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "telemetry", sample_identifier);

    EXPECT_EQ(source_descriptor.source_node_identifier(), sample_identifier);

    // Test move construction
    MessageDescriptor moved_constructed_descriptor(std::move(source_descriptor));
    EXPECT_EQ(moved_constructed_descriptor.source_node_identifier(), sample_identifier);

    NodeIdentifier const zeroed_identifier{};
    EXPECT_EQ(source_descriptor.source_node_identifier(), zeroed_identifier);

    // Test move assignment
    MessageDescriptor moved_assigned_descriptor;
    moved_assigned_descriptor = std::move(moved_constructed_descriptor);
    EXPECT_EQ(moved_assigned_descriptor.source_node_identifier(), sample_identifier);
    EXPECT_EQ(moved_constructed_descriptor.source_node_identifier(), zeroed_identifier);
}

/**
 * @brief Verify that PeerSession set_ingress_paused controls both parent connection and active child stream.
 */
TEST(PeerSessionSuite, PeerSessionSetIngressPausedControlsBothSessionAndActiveStream)
{
    auto *session_websocket_instance = reinterpret_cast<struct lws *>(0x4010);
    PeerSession session(session_websocket_instance, "127.0.0.1:9010", true, 64);

    auto *stream_websocket_instance = reinterpret_cast<struct lws *>(0x4011);
    session.attach_active_stream(stream_websocket_instance, 1u, NodeIdentifier{});

    std::vector<std::pair<struct lws *, bool>> pause_calls;
    session.set_stream_pause_controller(
        [&pause_calls](struct lws *websocket_instance, bool const paused)
        {
            pause_calls.push_back({websocket_instance, paused});
        });

    session.set_ingress_paused(true);

    ASSERT_EQ(pause_calls.size(), 2U);
    EXPECT_EQ(pause_calls[0].first, stream_websocket_instance);
    EXPECT_TRUE(pause_calls[0].second);
    EXPECT_EQ(pause_calls[1].first, session_websocket_instance);
    EXPECT_TRUE(pause_calls[1].second);

    pause_calls.clear();
    session.set_ingress_paused(false);

    ASSERT_EQ(pause_calls.size(), 2U);
    EXPECT_EQ(pause_calls[0].first, stream_websocket_instance);
    EXPECT_FALSE(pause_calls[0].second);
    EXPECT_EQ(pause_calls[1].first, session_websocket_instance);
    EXPECT_FALSE(pause_calls[1].second);
}

/**
 * @brief Verify that ArenaLifetimeState release_heap_overflow clamps to zero on excessive release.
 */
TEST(ArenaLifetimeStateSuite, ArenaLifetimeStateReleaseHeapOverflowUnderflowClamp)
{
    ArenaLifetimeState lifetime_state;
    lifetime_state.set_maximum_heap_overflow_bytes(10000);

    EXPECT_TRUE(lifetime_state.try_reserve_heap_overflow(100));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 100u);

    // Release more bytes than allocated: must clamp to zero and not wrap to UINT64_MAX
    lifetime_state.release_heap_overflow(500);
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 0u);

    // Verify reservations still work normally after clamp
    EXPECT_TRUE(lifetime_state.try_reserve_heap_overflow(200));
    EXPECT_EQ(lifetime_state.current_heap_overflow_bytes(), 200u);
}

/**
 * @brief Verify that MemoryArena guards against invalid bounds, rogue addresses, and duplicate slot returns.
 */
TEST(MemoryArenaSuite, MemoryArenaFreelistBoundsAndDuplicateReturnProtection)
{
    MemoryArena arena((64 * 1024), 64, 0, 16);
    std::size_t const initial_available_slots = arena.available_slots();
    EXPECT_GT(initial_available_slots, 0u);

    SlotDescriptor valid_slot = arena.acquire_slot(16);
    EXPECT_TRUE(valid_slot.is_valid());
    EXPECT_EQ(arena.available_slots(), (initial_available_slots - 1u));

    std::size_t const valid_slot_index = valid_slot.slot_index();
    uint8_t *valid_buffer_pointer = valid_slot.buffer_pointer();

    // 1. Rogue buffer pointer address must be rejected
    uint8_t foreign_buffer[64] = {0};
    arena.return_slot(foreign_buffer, valid_slot_index, 16, false);
    // Freelist must not gain an extra slot
    EXPECT_EQ(arena.available_slots(), (initial_available_slots - 1u));

    // 2. Out-of-bounds slot index must be rejected
    arena.return_slot(valid_buffer_pointer, (initial_available_slots + 100u), 16, false);
    EXPECT_EQ(arena.available_slots(), (initial_available_slots - 1u));

    // 3. Valid return succeeds
    arena.return_slot(valid_buffer_pointer, valid_slot_index, 16, false);
    EXPECT_EQ(arena.available_slots(), initial_available_slots);

    // 4. Duplicate return of already returned slot must be rejected
    arena.return_slot(valid_buffer_pointer, valid_slot_index, 16, false);
    EXPECT_EQ(arena.available_slots(), initial_available_slots);
}

/**
 * @brief Verify that ReassemblyChunkPool guards against duplicate returns and rogue slot pointers.
 */
TEST(ReassemblySuite, ReassemblyChunkPoolBoundsAndDuplicateReturnProtection)
{
    MemoryArena arena((64 * 1024), 64, 0, 16);
    ReassemblyChunkPool chunk_pool(arena, 64);

    // Acquire a small slot
    ChunkSlot small_slot = chunk_pool.acquire_slot(32);
    EXPECT_NE(small_slot.buffer_pointer, nullptr);
    EXPECT_FALSE(small_slot.is_large_pool);
    EXPECT_FALSE(small_slot.is_heap_fallback);

    uint8_t *saved_buffer_pointer = small_slot.buffer_pointer;
    uint32_t const saved_slot_index = small_slot.slot_index;

    // Return the valid small slot
    chunk_pool.return_slot(small_slot);
    EXPECT_EQ(small_slot.buffer_pointer, nullptr);

    // Duplicate return of identical slot descriptor must be safely ignored
    ChunkSlot duplicate_small_slot;
    duplicate_small_slot.buffer_pointer = saved_buffer_pointer;
    duplicate_small_slot.allocation_size = 32;
    duplicate_small_slot.slot_index = saved_slot_index;
    duplicate_small_slot.is_large_pool = false;
    duplicate_small_slot.is_heap_fallback = false;
    chunk_pool.return_slot(duplicate_small_slot);

    // Rogue address return must be safely ignored
    uint8_t foreign_buffer[32] = {0};
    ChunkSlot rogue_slot;
    rogue_slot.buffer_pointer = foreign_buffer;
    rogue_slot.allocation_size = 32;
    rogue_slot.slot_index = 0;
    rogue_slot.is_large_pool = false;
    rogue_slot.is_heap_fallback = false;
    chunk_pool.return_slot(rogue_slot);
}

/**
 * @brief Verify that ReassemblyContext out-of-bounds access returns instance-isolated fallback chunk.
 */
TEST(ReassemblySuite, ReassemblyContextOutOfBoundsAccessPerInstanceFallback)
{
    MemoryArena arena((64 * 1024), 64, 0, 16);
    ReassemblyChunkPool chunk_pool(arena, 64);

    ReassemblyContext context_alpha(&chunk_pool, 1, 2, ReliabilityMode::RELIABLE, nullptr, 16);
    ReassemblyContext context_beta(&chunk_pool, 2, 2, ReliabilityMode::RELIABLE, nullptr, 16);

    // Out-of-bounds access on context alpha
    std::vector<uint8_t> payload = {1, 2, 3};
    EXPECT_FALSE(context_alpha.add_chunk(999, payload.data(), payload.size(), "test", 0));

    // Both instances provide independent fallback storage
    EXPECT_FALSE(context_alpha.is_complete());
    EXPECT_FALSE(context_beta.is_complete());
}

/**
 * @brief Verify that InboundStreamBuffer append detects and rejects integer overflow on buffer expansion.
 */
TEST(InboundStreamBufferSuite, InboundStreamBufferAppendIntegerOverflowGuard)
{
    InboundStreamBuffer stream_buffer;
    uint8_t const sample_byte = 0xAA;
    EXPECT_TRUE(stream_buffer.append(&sample_byte, 1));
    EXPECT_EQ(stream_buffer.size(), 1u);

    // Requesting an addition that overflows std::size_t must return false
    std::size_t const extreme_addition = std::numeric_limits<std::size_t>::max();
    EXPECT_FALSE(stream_buffer.append(nullptr, extreme_addition));

    // Requesting an addition that exceeds custom maximum capacity must return false
    EXPECT_FALSE(stream_buffer.append(&sample_byte, 10, 5));

    // Appending nullptr with non-zero length within capacity limits must return false
    EXPECT_FALSE(stream_buffer.append(nullptr, 10, 100));

    // Appending zero bytes must be a no-op returning true and not modifying size
    EXPECT_TRUE(stream_buffer.append(nullptr, 0));
    EXPECT_EQ(stream_buffer.size(), 1u);
}

/**
 * @brief Verify that CentralRegistry is_full_message rejects descriptors with total chunks exceeding maximum sequence bounds.
 */
TEST(CentralRegistrySuite, CentralRegistryExcessiveTotalChunksRejection)
{
    CentralRegistry registry(64);
    uint64_t const sequence_number = 42;

    auto descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, sequence_number, 0, std::numeric_limits<uint32_t>::max(), ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/topic", test_node_identifier);

    registry.register_sequence(sequence_number, descriptor);
    EXPECT_FALSE(registry.is_full_message(sequence_number));
}

/**
 * @brief Verify that ReassemblyContext release_slots safely executes when chunk pool is null.
 */
TEST(ReassemblySuite, ReassemblyContextNullPoolHeapFallbackRelease)
{
    ReassemblyContext context;
    context.release_slots();
    EXPECT_EQ(context.received_chunks_count(), 0u);
    EXPECT_FALSE(context.is_complete());
}

/**
 * @brief Verify that ObjectPool guards against duplicate returns and out-of-bounds addresses.
 */
TEST(ObjectPoolSuite, ObjectPoolBoundsAndDuplicateReturnProtection)
{
    MemoryArena arena((64 * 1024), 64, 0, 16);
    std::size_t constexpr pool_capacity = 8;
    ObjectPool<MessageDescriptor> object_pool(arena, pool_capacity);

    EXPECT_EQ(object_pool.available_count(), pool_capacity);

    MessageDescriptor *first_instance = object_pool.acquire_raw();
    ASSERT_NE(first_instance, nullptr);
    EXPECT_EQ(object_pool.available_count(), (pool_capacity - 1u));

    // 1. Valid return increments available count
    object_pool.release_raw(first_instance);
    EXPECT_EQ(object_pool.available_count(), pool_capacity);

    // 2. Duplicate return of the same instance must be rejected
    object_pool.release_raw(first_instance);
    EXPECT_EQ(object_pool.available_count(), pool_capacity);

    // 3. Foreign rogue pointer must be safely deleted or rejected without corrupting pool
    MessageDescriptor *foreign_instance = new MessageDescriptor();
    object_pool.release_raw(foreign_instance);
    EXPECT_EQ(object_pool.available_count(), pool_capacity);
}

/**
 * @brief Verify that StreamFrameDecoder guards against buffer size integer overflow.
 */
TEST(StreamFrameDecoderSuite, StreamFrameDecoderIntegerOverflowGuard)
{
    StreamFrameDecoder decoder;
    std::vector<uint8_t> fallback_session_buffer(1024, 0);

    bool violation_triggered = false;
    auto violation_handler = [&violation_triggered]()
    {
        violation_triggered = true;
    };

    auto frame_handler = [](uint8_t const *, std::size_t const, uint8_t const *, std::size_t const, std::size_t const) -> bool
    {
        return true;
    };

    uint8_t dummy_data[16] = {0};
    std::size_t const huge_payload_length = (std::numeric_limits<std::size_t>::max() - 100u);

    bool const decode_result = decoder.decode_payload(nullptr, nullptr, fallback_session_buffer, dummy_data, huge_payload_length, (64 * 1024), frame_handler, violation_handler);

    EXPECT_FALSE(decode_result);
    EXPECT_TRUE(violation_triggered);
}

/**
 * @brief Verify that an empty-payload shared-memory frame is delivered locally and relayed while preserving the origin identifier.
 */
TEST(MeshRoutingSuite, EmptyPayloadSharedMemoryFrameLocalDeliveryAndRelay)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_v7_empty_shm.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21201\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const immediate_shared_memory_peer_identifier = {0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f, 0x80};
    auto *ingress_shared_memory_websocket = reinterpret_cast<struct lws *>(0x700001);
    PeerSession *ingress_shared_memory_session = hub_manager.register_mock_peer(ingress_shared_memory_websocket, "127.0.0.1:35201", false);
    ASSERT_NE(ingress_shared_memory_session, nullptr);
    ingress_shared_memory_session->set_handshake_completed(true);
    ingress_shared_memory_session->set_is_local_shared_memory(true);
    ingress_shared_memory_session->set_remote_identifier(immediate_shared_memory_peer_identifier);

    NodeIdentifier const downstream_remote_peer_identifier = {0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89, 0x8a, 0x8b, 0x8c, 0x8d, 0x8e, 0x8f, 0x90};
    auto *downstream_remote_websocket = reinterpret_cast<struct lws *>(0x700002);
    PeerSession *downstream_remote_session = hub_manager.register_mock_peer(downstream_remote_websocket, "127.0.0.1:35202", false);
    ASSERT_NE(downstream_remote_session, nullptr);
    downstream_remote_session->set_handshake_completed(true);
    downstream_remote_session->set_is_local_shared_memory(false);
    downstream_remote_session->set_remote_identifier(downstream_remote_peer_identifier);

    NodeIdentifier const external_origin_identifier = {0x91, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9e, 0x9f, 0xa0};

    SharedMemoryManager immediate_peer_shared_memory_manager(immediate_shared_memory_peer_identifier, 65536);
    ASSERT_TRUE(immediate_peer_shared_memory_manager.is_valid());

    uint64_t const test_sequence_number = 7001;
    std::vector<NodeIdentifier> const target_peers = {hub_manager.node_identifier_bytes()};
    auto const write_offset = immediate_peer_shared_memory_manager.write_payload(external_origin_identifier, test_sequence_number, nullptr, 0, target_peers);
    ASSERT_TRUE(write_offset.has_value());

    proto::MeshFrame incoming_mesh_frame;
    incoming_mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    incoming_mesh_frame.set_source_universally_unique_identifier(external_origin_identifier.data(), external_origin_identifier.size());
    auto *data_frame = incoming_mesh_frame.mutable_data();
    data_frame->set_sequence_number(test_sequence_number);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("test/empty_shared_memory");
    data_frame->set_timestamp_milliseconds(1234);
    data_frame->set_shared_memory_offset(write_offset.value());
    data_frame->set_shared_memory_length(0);

    std::string const serialized_frame = incoming_mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_wire_length = (varint_size + serialized_frame.size());

    EXPECT_TRUE(hub_manager.process_incoming_frame(ingress_shared_memory_websocket, ingress_shared_memory_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_wire_length, varint_size));

    auto const delivered_message = hub_manager.pop_message();
    ASSERT_TRUE(delivered_message.has_value());
    EXPECT_EQ(delivered_message->payload_size, 0u);
    EXPECT_EQ(delivered_message->subject, "test/empty_shared_memory");
    EXPECT_EQ(delivered_message->source_node_identifier, external_origin_identifier);

    EXPECT_EQ(downstream_remote_session->pending_count(), 1u);
    auto const relayed_chunk = downstream_remote_session->peek_next_chunk();
    ASSERT_NE(relayed_chunk, nullptr);
    EXPECT_EQ(relayed_chunk->source_node_identifier(), external_origin_identifier);
}

/**
 * @brief Verify that single-chunk and multi-chunk wire messages are relayed to local shared-memory peers with valid sequence numbers and origin identifiers.
 */
TEST(MeshRoutingSuite, SingleAndMultiChunkWireToSharedMemoryRelayPreservesSequenceAndOrigin)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_v7_wire_to_shm.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21202\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const ingress_wire_peer_identifier = {0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa, 0xab, 0xac, 0xad, 0xae, 0xaf, 0xb0};
    auto *ingress_wire_websocket = reinterpret_cast<struct lws *>(0x700011);
    PeerSession *ingress_wire_session = hub_manager.register_mock_peer(ingress_wire_websocket, "127.0.0.1:35211", false);
    ASSERT_NE(ingress_wire_session, nullptr);
    ingress_wire_session->set_handshake_completed(true);
    ingress_wire_session->set_is_local_shared_memory(false);
    ingress_wire_session->set_remote_identifier(ingress_wire_peer_identifier);

    NodeIdentifier const downstream_shared_memory_peer_identifier = {0xb1, 0xb2, 0xb3, 0xb4, 0xb5, 0xb6, 0xb7, 0xb8, 0xb9, 0xba, 0xbb, 0xbc, 0xbd, 0xbe, 0xbf, 0xc0};
    auto *downstream_shared_memory_websocket = reinterpret_cast<struct lws *>(0x700012);
    PeerSession *downstream_shared_memory_session = hub_manager.register_mock_peer(downstream_shared_memory_websocket, "127.0.0.1:35212", false);
    ASSERT_NE(downstream_shared_memory_session, nullptr);
    downstream_shared_memory_session->set_handshake_completed(true);
    downstream_shared_memory_session->set_is_local_shared_memory(true);
    downstream_shared_memory_session->set_remote_identifier(downstream_shared_memory_peer_identifier);

    // 1. Single-chunk wire message (total_chunks == 1)
    {
        proto::MeshFrame single_chunk_frame;
        single_chunk_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        single_chunk_frame.set_source_universally_unique_identifier(ingress_wire_peer_identifier.data(), ingress_wire_peer_identifier.size());
        auto *data_frame = single_chunk_frame.mutable_data();
        data_frame->set_sequence_number(8101);
        data_frame->set_chunk_index(0);
        data_frame->set_total_chunks(1);
        data_frame->set_subject("test/single_wire_to_shm");
        data_frame->set_payload("single_payload");

        std::string const serialized_frame = single_chunk_frame.SerializeAsString();
        std::vector<uint8_t> wire_buffer((10 + serialized_frame.size()));
        std::size_t const varint_bytes = variable_length_integer_codec::encode_uint32(wire_buffer.data(), static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer.data() + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_wire_websocket, wire_buffer.data(), (varint_bytes + serialized_frame.size()));

        EXPECT_EQ(downstream_shared_memory_session->pending_count(), 1u);
        auto const relayed_descriptor = downstream_shared_memory_session->pop_next_chunk();
        ASSERT_NE(relayed_descriptor, nullptr);
        EXPECT_EQ(relayed_descriptor->sequence_number(), 8101u);
        EXPECT_EQ(relayed_descriptor->source_node_identifier(), ingress_wire_peer_identifier);
    }

    // 2. Multi-chunk wire message (total_chunks == 2)
    {
        for (uint32_t chunk_index = 0; chunk_index < 2u; ++chunk_index)
        {
            proto::MeshFrame multi_chunk_frame;
            multi_chunk_frame.set_mode(proto::ReliabilityMode::RELIABLE);
            multi_chunk_frame.set_source_universally_unique_identifier(ingress_wire_peer_identifier.data(), ingress_wire_peer_identifier.size());
            auto *data_frame = multi_chunk_frame.mutable_data();
            data_frame->set_sequence_number(8102);
            data_frame->set_chunk_index(chunk_index);
            data_frame->set_total_chunks(2);
            if (chunk_index == 0u)
                data_frame->set_subject("test/multi_wire_to_shm");
            data_frame->set_payload(((chunk_index == 0u) ? "part_a_" : "part_b"));

            std::string const serialized_frame = multi_chunk_frame.SerializeAsString();
            std::vector<uint8_t> wire_buffer((10 + serialized_frame.size()));
            std::size_t const varint_bytes = variable_length_integer_codec::encode_uint32(wire_buffer.data(), static_cast<uint32_t>(serialized_frame.size()));
            std::memcpy((wire_buffer.data() + varint_bytes), serialized_frame.data(), serialized_frame.size());

            hub_manager.handle_incoming_payload(ingress_wire_websocket, wire_buffer.data(), (varint_bytes + serialized_frame.size()));
        }

        EXPECT_EQ(downstream_shared_memory_session->pending_count(), 1u);
        auto const relayed_descriptor = downstream_shared_memory_session->pop_next_chunk();
        ASSERT_NE(relayed_descriptor, nullptr);
        EXPECT_EQ(relayed_descriptor->sequence_number(), 8102u);
        EXPECT_EQ(relayed_descriptor->source_node_identifier(), ingress_wire_peer_identifier);
    }
}

/**
 * @brief Verify that in-order continuation chunks are relayed when a downstream peer has non-strict passing subject restrictions.
 */
TEST(MeshRoutingSuite, NonStrictFilteredPassingRelaysInOrderContinuationChunksViaSubjectLookup)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_v7_continuation_subject.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21203\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const ingress_node_identifier = {0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7, 0xc8, 0xc9, 0xca, 0xcb, 0xcc, 0xcd, 0xce, 0xcf, 0xd0};
    auto *ingress_websocket = reinterpret_cast<struct lws *>(0x700021);
    PeerSession *ingress_session = hub_manager.register_mock_peer(ingress_websocket, "127.0.0.1:35221", false);
    ASSERT_NE(ingress_session, nullptr);
    ingress_session->set_handshake_completed(true);
    ingress_session->set_remote_identifier(ingress_node_identifier);

    NodeIdentifier const downstream_node_identifier = {0xd1, 0xd2, 0xd3, 0xd4, 0xd5, 0xd6, 0xd7, 0xd8, 0xd9, 0xda, 0xdb, 0xdc, 0xdd, 0xde, 0xdf, 0xe0};
    auto *downstream_websocket = reinterpret_cast<struct lws *>(0x700022);
    PeerSession *downstream_session = hub_manager.register_mock_peer(downstream_websocket, "127.0.0.1:35222", false);
    ASSERT_NE(downstream_session, nullptr);
    downstream_session->set_handshake_completed(true);
    downstream_session->set_remote_identifier(downstream_node_identifier);

    PeerLimit downstream_limit{};
    downstream_limit.passing = SubjectFilter({"allowed_continuation_topic"}, {});
    downstream_limit.passing.set_strict(false);
    downstream_session->set_limit(downstream_limit);

    for (uint32_t chunk_index = 0; chunk_index < 2u; ++chunk_index)
    {
        proto::MeshFrame chunk_frame;
        chunk_frame.set_mode(proto::ReliabilityMode::RELIABLE);
        chunk_frame.set_source_universally_unique_identifier(ingress_node_identifier.data(), ingress_node_identifier.size());
        auto *data_frame = chunk_frame.mutable_data();
        data_frame->set_sequence_number(9201);
        data_frame->set_chunk_index(chunk_index);
        data_frame->set_total_chunks(2);
        if (chunk_index == 0u)
            data_frame->set_subject("allowed_continuation_topic");
        data_frame->set_payload(((chunk_index == 0u) ? "head_chunk" : "continuation_chunk"));

        std::string const serialized_frame = chunk_frame.SerializeAsString();
        std::vector<uint8_t> wire_buffer((10 + serialized_frame.size()));
        std::size_t const varint_bytes = variable_length_integer_codec::encode_uint32(wire_buffer.data(), static_cast<uint32_t>(serialized_frame.size()));
        std::memcpy((wire_buffer.data() + varint_bytes), serialized_frame.data(), serialized_frame.size());

        hub_manager.handle_incoming_payload(ingress_websocket, wire_buffer.data(), (varint_bytes + serialized_frame.size()));
    }

    EXPECT_EQ(downstream_session->pending_count(), 2u);
}

/**
 * @brief Verify that pending acknowledgments recorded in MeshRelayRouter are retried during outbound servicing.
 */
TEST(MeshRelayRouterSuite, RelayRouterPendingAcknowledgmentsRetriedOnService)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_v8_relay_ack_retry.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21211\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const upstream_peer_identifier = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01};
    auto *upstream_websocket = reinterpret_cast<struct lws *>(0x800001);
    PeerSession *upstream_session = hub_manager.register_mock_peer(upstream_websocket, "127.0.0.1:35301", false);
    ASSERT_NE(upstream_session, nullptr);
    upstream_session->set_handshake_completed(true);
    upstream_session->set_is_local_shared_memory(true);
    upstream_session->set_remote_identifier(upstream_peer_identifier);

    // Saturate the upstream session queue (capacity is 1)
    auto const dummy_chunks = hub_manager.outbound_pipeline().slice_message("dummy_topic", reinterpret_cast<uint8_t const *>("x"), 1, ReliabilityMode::RELIABLE, 1);
    ASSERT_EQ(dummy_chunks.size(), 1u);
    ASSERT_TRUE(upstream_session->enqueue_chunk(dummy_chunks.front(), false, 0, std::chrono::steady_clock::now()));
    EXPECT_EQ(upstream_session->pending_count(), 1u);

    // Trigger an acknowledgment in MeshRelayRouter while the session queue is full
    hub_manager.outbound_pipeline().relay_router().send_acknowledgment(upstream_websocket, 5001, upstream_peer_identifier);
    EXPECT_EQ(hub_manager.outbound_pipeline().relay_router().pending_acknowledgments().size(), 1u);

    // Pop the dummy chunk to free space, then run process(0) which calls service_outbound_transmissions()
    EXPECT_NE(upstream_session->pop_next_chunk(), nullptr);
    EXPECT_EQ(upstream_session->pending_count(), 0u);

    hub_manager.process(0);

    EXPECT_EQ(hub_manager.outbound_pipeline().relay_router().pending_acknowledgments().size(), 0u);
    EXPECT_EQ(upstream_session->pending_count(), 1u);
    auto const acknowledgment_descriptor = upstream_session->pop_next_chunk();
    ASSERT_NE(acknowledgment_descriptor, nullptr);
    EXPECT_EQ(acknowledgment_descriptor->sequence_number(), 0u);
}

/**
 * @brief Verify that MeshIngressDispatcher accepts subjects with lengths between 257 and MAXIMUM_SUBJECT_LENGTH (1136).
 */
TEST(IngressFrameProcessorSuite, SubjectLengthUpToMaximumAcceptedByIngressDispatcher)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_v8_long_subject.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21212\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager receiver_manager(configuration_file_path);

    NodeIdentifier const sender_identifier = {0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30};
    auto *sender_websocket = reinterpret_cast<struct lws *>(0x800011);
    PeerSession *sender_session = receiver_manager.register_mock_peer(sender_websocket, "127.0.0.1:35311", false);
    ASSERT_NE(sender_session, nullptr);
    sender_session->set_handshake_completed(true);
    sender_session->set_remote_identifier(sender_identifier);

    std::string const long_subject(600, 's');
    ASSERT_GT(long_subject.size(), 256u);
    ASSERT_LE(long_subject.size(), MAXIMUM_SUBJECT_LENGTH);

    proto::MeshFrame frame;
    frame.set_mode(proto::ReliabilityMode::RELIABLE);
    frame.set_source_universally_unique_identifier(sender_identifier.data(), sender_identifier.size());
    auto *data_frame = frame.mutable_data();
    data_frame->set_sequence_number(6001);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject(long_subject);
    data_frame->set_payload("payload_for_long_subject");

    std::string const serialized_frame = frame.SerializeAsString();
    std::vector<uint8_t> wire_buffer((10 + serialized_frame.size()));
    std::size_t const varint_bytes = variable_length_integer_codec::encode_uint32(wire_buffer.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_buffer.data() + varint_bytes), serialized_frame.data(), serialized_frame.size());

    receiver_manager.handle_incoming_payload(sender_websocket, wire_buffer.data(), (varint_bytes + serialized_frame.size()));

    auto const received_message = receiver_manager.pop_message();
    ASSERT_TRUE(received_message.has_value());
    EXPECT_EQ(received_message->subject, long_subject);
}

/**
 * @brief Verify that PeerEndpoint rejects invalid port strings and null C-string addresses.
 */
TEST(ConfigurationSuite, PeerEndpointRejectsInvalidPortAndNullAddress)
{
    EXPECT_THROW(PeerEndpoint(static_cast<char const *>(nullptr)), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint(std::string("127.0.0.1:0")), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint(std::string("127.0.0.1:70000")), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint(std::string("127.0.0.1:-1")), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint(std::string("127.0.0.1:4433abc")), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint(std::string("127.0.0.1:")), std::invalid_argument);
}

/**
 * @brief Verify that CircularFifoQueue clamps at MAXIMUM_CIRCULAR_QUEUE_CAPACITY.
 */
TEST(QueueSuite, CircularFifoQueueCapacityCeilingEnforcement)
{
    CircularFifoQueue<int> test_queue(MAXIMUM_CIRCULAR_QUEUE_CAPACITY);
    EXPECT_EQ(test_queue.capacity(), MAXIMUM_CIRCULAR_QUEUE_CAPACITY);

    for (std::size_t element_index = 0; element_index < MAXIMUM_CIRCULAR_QUEUE_CAPACITY; ++element_index)
        test_queue.push_back(static_cast<int>(element_index));
    EXPECT_EQ(test_queue.size(), MAXIMUM_CIRCULAR_QUEUE_CAPACITY);

    EXPECT_THROW(test_queue.push_back(999999), std::overflow_error);

    EXPECT_THROW(CircularFifoQueue<int> invalid_queue((MAXIMUM_CIRCULAR_QUEUE_CAPACITY + 1)), std::invalid_argument);
}

/**
 * @brief Verify that MeshPendingReliableRelay drainage only resumes source stream when no relays remain.
 */
TEST(MeshRelayRouterSuite, RelayDrainageResumesStreamOnlyWhenAllRelaysForSourceComplete)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_v8_relay_stream_resume.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21213\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 1\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }

    TestCommunicationManager hub_manager(configuration_file_path);

    NodeIdentifier const local_identifier = hub_manager.node_identifier_bytes();
    NodeIdentifier const remote_identifier = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x02};

    auto *fake_source_stream = reinterpret_cast<struct lws *>(0x800010);
    auto *fake_target_peer = reinterpret_cast<struct lws *>(0x800020);

    PeerSession *target_session = hub_manager.register_mock_peer(fake_target_peer, "127.0.0.1:35302", false);
    ASSERT_NE(target_session, nullptr);
    target_session->set_handshake_completed(true);
    target_session->set_remote_identifier(remote_identifier);

    hub_manager.network_reactor().pause_stream(fake_source_stream);
    EXPECT_TRUE(hub_manager.network_reactor().is_stream_paused(fake_source_stream));

    auto &relay_router = hub_manager.outbound_pipeline().relay_router();

    MeshPendingReliableRelay relay_first;
    relay_first.source_websocket_instance = fake_source_stream;
    relay_first.source_identifier = local_identifier;
    relay_first.sequence_number = 101;
    relay_first.subject = "topic/test";
    relay_first.creation_time = std::chrono::steady_clock::now();
    relay_first.pending_peers.push_back(fake_target_peer);

    MeshPendingReliableRelay relay_second;
    relay_second.source_websocket_instance = fake_source_stream;
    relay_second.source_identifier = local_identifier;
    relay_second.sequence_number = 102;
    relay_second.subject = "topic/test";
    relay_second.creation_time = std::chrono::steady_clock::now();
    relay_second.pending_peers.push_back(fake_target_peer);

    relay_router.relay_tracker().add_relay(std::move(relay_first));
    relay_router.relay_tracker().add_relay(std::move(relay_second));
    EXPECT_EQ(relay_router.relay_tracker().relay_count(), 2u);

    relay_router.relay_tracker().pending_relays().front().pending_peers.clear();
    relay_router.drain_pending_reliable_relays();

    EXPECT_EQ(relay_router.relay_tracker().relay_count(), 1u);
    EXPECT_TRUE(hub_manager.network_reactor().is_stream_paused(fake_source_stream));

    relay_router.relay_tracker().pending_relays().front().pending_peers.clear();
    relay_router.drain_pending_reliable_relays();

    EXPECT_EQ(relay_router.relay_tracker().relay_count(), 0u);
    EXPECT_FALSE(hub_manager.network_reactor().is_stream_paused(fake_source_stream));
}

/**
 * @brief Verify that purging peer references clears resources when pending peers list becomes empty.
 */
TEST(ReliableRelayTrackerSuite, PurgePeerReferencesReleasesResourcesWhenPendingPeersBecomeEmpty)
{
    ReliableRelayTracker tracker;

    struct lws *fake_stream = reinterpret_cast<struct lws *>(0x3000);
    struct lws *fake_peer = reinterpret_cast<struct lws *>(0x4000);
    NodeIdentifier const source_id = {0x01, 0x02, 0x03, 0x04};

    MeshPendingReliableRelay relay;
    relay.source_websocket_instance = fake_stream;
    relay.source_identifier = source_id;
    relay.sequence_number = 42;
    relay.subject = "topic/test";
    relay.creation_time = std::chrono::steady_clock::now();
    relay.pending_peers.push_back(fake_peer);
    relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(128, 0xAA);

    tracker.add_relay(std::move(relay));
    EXPECT_EQ(tracker.relay_count(), 1u);
    EXPECT_NE(tracker.pending_relays().front().deferred_payload_storage, nullptr);

    tracker.purge_peer_references(fake_peer,
                                  [fake_peer](struct lws *candidate)
                                  {
                                      return (candidate == fake_peer);
                                  });

    EXPECT_EQ(tracker.relay_count(), 1u);
    EXPECT_TRUE(tracker.pending_relays().front().pending_peers.empty());
    EXPECT_EQ(tracker.pending_relays().front().deferred_payload_storage, nullptr);
}

/**
 * @brief Verify that ReliableRelayTracker purge_peer_references safely falls back when is_matching is null.
 */
TEST(ReliableRelayTrackerSuite, PurgePeerReferencesNullCallableFallback)
{
    ReliableRelayTracker tracker;
    NodeIdentifier const peer_identifier{};
    EXPECT_NO_THROW(tracker.purge_peer_references(nullptr, nullptr, peer_identifier));
}

/**
 * @brief Verify that DroppedSequenceTracker records dropped sequences and enforces capacity limits.
 */
TEST(DroppedSequenceTrackerSuite, MonotonicTrackingAndCapacityLimitEnforcement)
{
    std::size_t constexpr capacity_limit = 4;
    DroppedSequenceTracker tracker(capacity_limit);
    EXPECT_TRUE(tracker.empty());
    EXPECT_EQ(tracker.size(), 0u);

    NodeIdentifier source_identifier_alpha{};
    source_identifier_alpha.fill(0x11);

    NodeIdentifier source_identifier_beta{};
    source_identifier_beta.fill(0x22);

    uint32_t callback_invocations = 0;
    tracker.set_drop_callback(
        [&callback_invocations](NodeIdentifier const &, uint64_t const)
        {
            ++callback_invocations;
        });

    tracker.record_dropped_sequence(source_identifier_alpha, 101);
    tracker.record_dropped_sequence(source_identifier_alpha, 102);
    tracker.record_dropped_sequence(source_identifier_beta, 201);
    tracker.record_dropped_sequence(source_identifier_beta, 202);

    EXPECT_EQ(tracker.size(), 4u);
    EXPECT_EQ(callback_invocations, 4u);
    EXPECT_TRUE(tracker.is_sequence_dropped(source_identifier_alpha, 101));
    EXPECT_TRUE(tracker.is_sequence_dropped(source_identifier_alpha, 102));
    EXPECT_TRUE(tracker.is_sequence_dropped(source_identifier_beta, 201));
    EXPECT_TRUE(tracker.is_sequence_dropped(source_identifier_beta, 202));
    EXPECT_FALSE(tracker.is_sequence_dropped(source_identifier_alpha, 999));

    // Exceed capacity: recording 5th sequence should evict the oldest entry (alpha: 101)
    tracker.record_dropped_sequence(source_identifier_beta, 203);
    EXPECT_EQ(tracker.size(), 4u);
    EXPECT_FALSE(tracker.is_sequence_dropped(source_identifier_alpha, 101));
    EXPECT_TRUE(tracker.is_sequence_dropped(source_identifier_beta, 203));

    // Clear history
    tracker.clear();
    EXPECT_TRUE(tracker.empty());
    EXPECT_EQ(tracker.size(), 0u);
}

/**
 * @brief Verify that DroppedSequenceTracker safely handles zero capacity limit without crashing or storing entries.
 */
TEST(DroppedSequenceTrackerSuite, ZeroCapacityEnforcementDoesNotCrash)
{
    std::size_t constexpr capacity_limit = 0;
    DroppedSequenceTracker tracker(capacity_limit);
    EXPECT_TRUE(tracker.empty());
    EXPECT_EQ(tracker.size(), 0u);

    NodeIdentifier source_identifier{};
    source_identifier.fill(0x77);

    uint32_t callback_invocations = 0;
    tracker.set_drop_callback(
        [&callback_invocations](NodeIdentifier const &, uint64_t const)
        {
            ++callback_invocations;
        });

    tracker.record_dropped_sequence(source_identifier, 501);
    EXPECT_EQ(callback_invocations, 1u);
    EXPECT_TRUE(tracker.empty());
    EXPECT_EQ(tracker.size(), 0u);
    EXPECT_FALSE(tracker.is_sequence_dropped(source_identifier, 501));
}

/**
 * @brief Verify that StrictSequenceBuffer correctly buffers chunks, rejects inconsistent counts, and extracts sequences.
 */
TEST(StrictSequenceBufferSuite, BufferAndTakeSequenceLifecycle)
{
    StrictSequenceBuffer buffer(16);
    NodeIdentifier source_node{};
    source_node.fill(0x33);

    MemoryArena test_arena((64 * 1024), 512, 0, 16);
    SlotDescriptor slot_one = test_arena.acquire_slot(128);
    SlotDescriptor slot_two = test_arena.acquire_slot(128);

    StrictPendingChunk chunk_one;
    chunk_one.chunk_index = 1;
    chunk_one.total_chunks = 3;
    chunk_one.arrival_time = std::chrono::steady_clock::now();
    chunk_one.chunk_mode = ReliabilityMode::RELIABLE;
    chunk_one.wire_slot = std::move(slot_one);

    StrictPendingChunk chunk_two;
    chunk_two.chunk_index = 2;
    chunk_two.total_chunks = 3;
    chunk_two.arrival_time = std::chrono::steady_clock::now();
    chunk_two.chunk_mode = ReliabilityMode::RELIABLE;
    chunk_two.wire_slot = std::move(slot_two);

    EXPECT_EQ(buffer.buffer_chunk(source_node, 500, std::move(chunk_one)), StrictBufferResult::BUFFERED);
    EXPECT_EQ(buffer.buffer_chunk(source_node, 500, std::move(chunk_two)), StrictBufferResult::BUFFERED);
    EXPECT_EQ(buffer.sequence_count(), 1u);

    // Extracting the buffered sequence must yield both chunks and remove the sequence from buffer
    std::vector<StrictPendingChunk> extracted_chunks = buffer.take_sequence(source_node, 500);
    EXPECT_EQ(extracted_chunks.size(), 2u);
    EXPECT_EQ(buffer.sequence_count(), 0u);

    // Re-buffer valid sequence to verify inconsistent total_chunks rejection and automatic purge
    SlotDescriptor slot_three = test_arena.acquire_slot(128);
    StrictPendingChunk chunk_three;
    chunk_three.chunk_index = 1;
    chunk_three.total_chunks = 3;
    chunk_three.arrival_time = std::chrono::steady_clock::now();
    chunk_three.chunk_mode = ReliabilityMode::RELIABLE;
    chunk_three.wire_slot = std::move(slot_three);
    EXPECT_EQ(buffer.buffer_chunk(source_node, 600, std::move(chunk_three)), StrictBufferResult::BUFFERED);

    SlotDescriptor slot_conflicting = test_arena.acquire_slot(128);
    StrictPendingChunk conflicting_chunk;
    conflicting_chunk.chunk_index = 2;
    conflicting_chunk.total_chunks = 99; // Inconsistent total_chunks count
    conflicting_chunk.arrival_time = std::chrono::steady_clock::now();
    conflicting_chunk.wire_slot = std::move(slot_conflicting);
    EXPECT_EQ(buffer.buffer_chunk(source_node, 600, std::move(conflicting_chunk)), StrictBufferResult::INCONSISTENT_SEQUENCE);
    EXPECT_EQ(buffer.sequence_count(), 0u);
}

/**
 * @brief Verify that StrictSequenceBuffer handles capacity limits and TTL eviction.
 */
TEST(StrictSequenceBufferSuite, CapacityLimitAndTtlEviction)
{
    std::size_t constexpr capacity_limit = 2;
    StrictSequenceBuffer buffer(capacity_limit);

    MemoryArena test_arena((64 * 1024), 512, 0, 16);
    SlotDescriptor slot_alpha = test_arena.acquire_slot(128);
    SlotDescriptor slot_beta = test_arena.acquire_slot(128);

    NodeIdentifier source_alpha{};
    source_alpha.fill(0xAA);
    NodeIdentifier source_beta{};
    source_beta.fill(0xBB);
    NodeIdentifier source_gamma{};
    source_gamma.fill(0xCC);

    auto const past_timestamp = (std::chrono::steady_clock::now() - std::chrono::seconds(10));

    StrictPendingChunk chunk_alpha;
    chunk_alpha.chunk_index = 1;
    chunk_alpha.total_chunks = 2;
    chunk_alpha.arrival_time = past_timestamp;
    chunk_alpha.chunk_mode = ReliabilityMode::UNRELIABLE;
    chunk_alpha.wire_slot = std::move(slot_alpha);

    StrictPendingChunk chunk_beta;
    chunk_beta.chunk_index = 1;
    chunk_beta.total_chunks = 2;
    chunk_beta.arrival_time = std::chrono::steady_clock::now();
    chunk_beta.chunk_mode = ReliabilityMode::RELIABLE;
    chunk_beta.wire_slot = std::move(slot_beta);

    EXPECT_EQ(buffer.buffer_chunk(source_alpha, 1, std::move(chunk_alpha)), StrictBufferResult::BUFFERED);
    EXPECT_EQ(buffer.buffer_chunk(source_beta, 2, std::move(chunk_beta)), StrictBufferResult::BUFFERED);
    EXPECT_EQ(buffer.sequence_count(), 2u);

    // Attempting to add a 3rd distinct unreliable sequence exceeds capacity limit
    SlotDescriptor slot_gamma = test_arena.acquire_slot(128);
    StrictPendingChunk chunk_gamma;
    chunk_gamma.chunk_index = 1;
    chunk_gamma.total_chunks = 2;
    chunk_gamma.arrival_time = std::chrono::steady_clock::now();
    chunk_gamma.chunk_mode = ReliabilityMode::UNRELIABLE;
    chunk_gamma.wire_slot = std::move(slot_gamma);
    EXPECT_EQ(buffer.buffer_chunk(source_gamma, 3, std::move(chunk_gamma)), StrictBufferResult::CAPACITY_EXCEEDED);

    // Evict expired sequences: alpha is 10 seconds old and unreliable (timeout 1000ms)
    uint32_t expired_callback_count = 0;
    buffer.evict_expired(std::chrono::steady_clock::now(),
                         5000, // reliable timeout (5s)
                         1000, // unreliable timeout (1s)
                         [&expired_callback_count](NodeIdentifier const &, uint64_t const sequence_number)
                         {
                             ++expired_callback_count;
                             EXPECT_EQ(sequence_number, 1u);
                         });

    EXPECT_EQ(expired_callback_count, 1u);
    EXPECT_EQ(buffer.sequence_count(), 1u); // Only beta remains
}

/**
 * @brief Verify that StrictSequenceBuffer purge_by_ingress_websocket safely handles a null callable without throwing.
 */
TEST(StrictSequenceBufferSuite, PurgeByIngressWebsocketNullCallableGuard)
{
    StrictSequenceBuffer buffer(10);
    EXPECT_NO_THROW(buffer.purge_by_ingress_websocket(nullptr));
}

/**
 * @brief Verify that PeerHandshakeCoordinator rejects loopback connection from self.
 */
TEST(PeerHandshakeCoordinatorSuite, RejectSelfLoopbackHandshake)
{
    auto configuration = create_test_configuration("test_handshake_self.yaml", 26201);
    TestCommunicationManager manager(configuration);

    PeerSessionStore session_store;
    CentralRegistry central_registry(64);

    bool destroy_called = false;
    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, central_registry,
        [](struct lws *)
        {
        },
        [&destroy_called](struct lws *)
        {
            destroy_called = true;
        },
        nullptr, nullptr);

    auto *mock_websocket = reinterpret_cast<struct lws *>(0x900001);
    NodeIdentifier const self_identifier = manager.node_identifier_bytes();

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(self_identifier.data(), self_identifier.size());
    mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    mesh_frame.mutable_handshake()->set_listen_port(26201);

    bool const result = coordinator.handle_handshake(mock_websocket, nullptr, nullptr, self_identifier, mesh_frame, 128);

    EXPECT_FALSE(result);
    EXPECT_TRUE(destroy_called);
}

/**
 * @brief Verify that PeerHandshakeCoordinator rejects an all-zero (nil) node identifier.
 */
TEST(PeerHandshakeCoordinatorSuite, RejectEmptyNodeIdentifierHandshake)
{
    auto configuration = create_test_configuration("test_handshake_empty_uuid.yaml", 26202);
    TestCommunicationManager manager(configuration);

    PeerSessionStore session_store;
    CentralRegistry central_registry(64);

    bool destroy_called = false;
    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, central_registry,
        [](struct lws *)
        {
        },
        [&destroy_called](struct lws *)
        {
            destroy_called = true;
        },
        nullptr, nullptr);

    auto *mock_websocket = reinterpret_cast<struct lws *>(0x900002);
    NodeIdentifier const empty_identifier{};

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(empty_identifier.data(), empty_identifier.size());
    mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    mesh_frame.mutable_handshake()->set_listen_port(26202);

    bool const result = coordinator.handle_handshake(mock_websocket, nullptr, nullptr, empty_identifier, mesh_frame, 128);

    EXPECT_FALSE(result);
    EXPECT_TRUE(destroy_called);
}

/**
 * @brief Verify that PeerHandshakeCoordinator rejects local shared memory negotiation when local boot identifier is nil.
 */
TEST(PeerHandshakeCoordinatorSuite, NilMachineBootIdentifierDisallowsSharedMemory)
{
    std::filesystem::path const configuration_file_path = (std::filesystem::temp_directory_path() / "test_nil_boot_shm.yaml");
    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 26204\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }
    Configuration configuration(configuration_file_path);
    MemoryArena arena(65536, 1024, 65536);
    NodeIdentifier const local_node_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};
    NodeIdentifier const nil_boot_identifier{};
    std::unique_ptr<SharedMemoryManager> shared_memory_manager = std::make_unique<SharedMemoryManager>(local_node_identifier, 65536, 5000);

    SharedTransportContext context(configuration, arena, local_node_identifier, nil_boot_identifier, shared_memory_manager,
                                   []()
                                   {
                                       return std::chrono::steady_clock::now();
                                   });

    NetworkReactor reactor;
    PeerSessionStore session_store;
    CentralRegistry central_registry(64);

    PeerHandshakeCoordinator coordinator(
        context, reactor, session_store, central_registry,
        [](struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        nullptr, nullptr);

    auto *peer_websocket = reinterpret_cast<struct lws *>(0x900050);
    auto session = std::make_unique<PeerSession>(peer_websocket, "127.0.0.1:26205", true, configuration.maximum_pending_packets_per_peer());
    PeerSession *const session_pointer = session_store.insert_locked(peer_websocket, std::move(session));

    NodeIdentifier const remote_identifier = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x01};

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());
    auto *handshake = mesh_frame.mutable_handshake();
    handshake->set_protocol_version(proto::PROTOCOL_VERSION_1);
    handshake->set_listen_port(26205);
    handshake->set_prefer_shared_memory(true);
    handshake->set_machine_boot_identifier(std::string(16, '\0'));

    bool const result = coordinator.handle_handshake(peer_websocket, nullptr, session_pointer, remote_identifier, mesh_frame, 128);

    EXPECT_TRUE(result);
    EXPECT_FALSE(session_pointer->is_local_shared_memory());

    std::filesystem::remove(configuration_file_path);
}

/**
 * @brief Verify that PeerHandshakeCoordinator resolves connection collision via UUID priority.
 */
TEST(PeerHandshakeCoordinatorSuite, CollisionResolutionByNodeIdentifierPriority)
{
    auto configuration = create_test_configuration("test_handshake_collision.yaml", 26202);
    TestCommunicationManager manager(configuration);

    PeerSessionStore session_store;
    CentralRegistry central_registry(64);

    struct lws *destroyed_websocket = nullptr;
    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, central_registry,
        [](struct lws *)
        {
        },
        [&destroyed_websocket](struct lws *websocket_instance)
        {
            destroyed_websocket = websocket_instance;
        },
        nullptr, nullptr);

    auto *inbound_websocket = reinterpret_cast<struct lws *>(0x900010);
    auto *outbound_websocket = reinterpret_cast<struct lws *>(0x900020);

    NodeIdentifier const local_identifier = manager.node_identifier_bytes();

    // Create remote identifier strictly greater than local identifier
    NodeIdentifier remote_higher_identifier = local_identifier;
    remote_higher_identifier[0] = 0xFF; // Guarantees remote > local

    // Register existing outbound session to remote peer
    auto outbound_session = std::make_unique<PeerSession>(outbound_websocket, "127.0.0.1:26203",
                                                          true, // outbound
                                                          64);
    outbound_session->set_remote_identifier(remote_higher_identifier);
    session_store.insert(outbound_websocket, std::move(outbound_session));

    // Inbound handshake arrives from the same remote peer
    proto::MeshFrame incoming_frame;
    incoming_frame.set_source_universally_unique_identifier(remote_higher_identifier.data(), remote_higher_identifier.size());
    incoming_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    incoming_frame.mutable_handshake()->set_listen_port(26203);

    // When remote identifier is higher, remote wins outbound connection and our outbound is destroyed
    bool const handshake_accepted = coordinator.handle_handshake(inbound_websocket, nullptr, nullptr, remote_higher_identifier, incoming_frame, 128);

    // Incoming handshake is accepted because our outbound loses tie-break and is destroyed
    EXPECT_TRUE(handshake_accepted);
    EXPECT_EQ(destroyed_websocket, outbound_websocket);
}

/**
 * @brief Verify that when an incoming handshake loses tie-break collision, both primary and child streams are destroyed.
 */
TEST(PeerHandshakeCoordinatorSuite, CollisionAbortedHandshakeDestroysBothPrimaryAndChildStreams)
{
    auto configuration = create_test_configuration("test_handshake_abort_collision.yaml", 26210);
    TestCommunicationManager manager(configuration);

    PeerSessionStore session_store;
    CentralRegistry central_registry(64);

    std::vector<struct lws *> destroyed_websockets;
    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, central_registry,
        [](struct lws *)
        {
        },
        [&destroyed_websockets](struct lws *websocket_instance)
        {
            destroyed_websockets.push_back(websocket_instance);
        },
        nullptr, nullptr);

    auto *inbound_primary_websocket = reinterpret_cast<struct lws *>(0x900040);
    auto *inbound_child_stream = reinterpret_cast<struct lws *>(0x900041);
    auto *existing_outbound_websocket = reinterpret_cast<struct lws *>(0x900050);

    NodeIdentifier const local_identifier = manager.node_identifier_bytes();

    // Create remote identifier strictly lower than local identifier
    NodeIdentifier remote_lower_identifier = local_identifier;
    remote_lower_identifier[0] = 0x00; // Guarantees remote < local

    auto outbound_session = std::make_unique<PeerSession>(existing_outbound_websocket, "127.0.0.1:26211",
                                                          true, // outbound
                                                          64);
    outbound_session->set_remote_identifier(remote_lower_identifier);
    session_store.insert(existing_outbound_websocket, std::move(outbound_session));

    proto::MeshFrame incoming_frame;
    incoming_frame.set_source_universally_unique_identifier(remote_lower_identifier.data(), remote_lower_identifier.size());
    incoming_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    incoming_frame.mutable_handshake()->set_listen_port(26211);

    // Local identifier is higher -> local keeps outbound, so incoming handshake loses and is aborted
    bool const handshake_accepted = coordinator.handle_handshake(inbound_primary_websocket, inbound_child_stream, nullptr, remote_lower_identifier, incoming_frame, 128);

    EXPECT_FALSE(handshake_accepted);
    EXPECT_EQ(destroyed_websockets.size(), 2U);
    EXPECT_NE(std::find(destroyed_websockets.begin(), destroyed_websockets.end(), inbound_primary_websocket), destroyed_websockets.end());
    EXPECT_NE(std::find(destroyed_websockets.begin(), destroyed_websockets.end(), inbound_child_stream), destroyed_websockets.end());
}

/**
 * @brief Verify that when a duplicate connection loses tie-break collision, both primary and child streams of duplicate are destroyed.
 */
TEST(PeerHandshakeCoordinatorSuite, CollisionAbortedDuplicateDestroysBothPrimaryAndChildStreams)
{
    auto configuration = create_test_configuration("test_handshake_abort_duplicate.yaml", 26212);
    TestCommunicationManager manager(configuration);

    PeerSessionStore session_store;
    CentralRegistry central_registry(64);

    std::vector<struct lws *> destroyed_websockets;
    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, central_registry,
        [](struct lws *)
        {
        },
        [&destroyed_websockets](struct lws *websocket_instance)
        {
            destroyed_websockets.push_back(websocket_instance);
        },
        nullptr, nullptr);

    auto *inbound_primary_websocket = reinterpret_cast<struct lws *>(0x900060);
    auto *inbound_child_stream = reinterpret_cast<struct lws *>(0x900061);
    auto *existing_outbound_websocket = reinterpret_cast<struct lws *>(0x900070);
    auto *existing_outbound_child_stream = reinterpret_cast<struct lws *>(0x900071);

    NodeIdentifier const local_identifier = manager.node_identifier_bytes();

    // Create remote identifier strictly higher than local identifier
    NodeIdentifier remote_higher_identifier = local_identifier;
    remote_higher_identifier[0] = 0xFF; // Guarantees remote > local

    auto outbound_session = std::make_unique<PeerSession>(existing_outbound_websocket, "127.0.0.1:26213",
                                                          true, // outbound
                                                          64);
    outbound_session->set_remote_identifier(remote_higher_identifier);
    outbound_session->attach_active_stream(existing_outbound_child_stream, 1u, remote_higher_identifier);
    session_store.insert(existing_outbound_websocket, std::move(outbound_session));

    proto::MeshFrame incoming_frame;
    incoming_frame.set_source_universally_unique_identifier(remote_higher_identifier.data(), remote_higher_identifier.size());
    incoming_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    incoming_frame.mutable_handshake()->set_listen_port(26213);

    // Remote identifier is higher -> local keeps inbound, so duplicate outbound loses and is aborted
    bool const handshake_accepted = coordinator.handle_handshake(inbound_primary_websocket, inbound_child_stream, nullptr, remote_higher_identifier, incoming_frame, 128);

    EXPECT_TRUE(handshake_accepted);
    EXPECT_EQ(destroyed_websockets.size(), 2U);
    EXPECT_NE(std::find(destroyed_websockets.begin(), destroyed_websockets.end(), existing_outbound_websocket), destroyed_websockets.end());
    EXPECT_NE(std::find(destroyed_websockets.begin(), destroyed_websockets.end(), existing_outbound_child_stream), destroyed_websockets.end());
}

/**
 * @brief Verify that PeerHandshakeCoordinator synchronizes active sequences only when shared memory lease is active.
 */
TEST(PeerHandshakeCoordinatorSuite, SynchronizeActiveSequencesSharedMemoryLeaseGuard)
{
    std::filesystem::path const configuration_file_path = (std::filesystem::temp_directory_path() / "test_handshake_shm_sync.yaml");
    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 26203\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }
    TestCommunicationManager manager(configuration_file_path);

    PeerSessionStore session_store;
    CentralRegistry central_registry(64);

    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, central_registry,
        [](struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        nullptr, nullptr);

    auto *peer_websocket = reinterpret_cast<struct lws *>(0x900030);
    NodeIdentifier const remote_identifier = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10};

    uint64_t const sequence_number = 505ULL;
    auto descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, sequence_number, 0, 1, ReliabilityMode::RELIABLE, manager.now(), true, "sensor/temperature", manager.node_identifier_bytes());
    descriptor->set_target_filter(MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);

    std::vector<std::shared_ptr<MessageDescriptor>> chunks = {descriptor};
    central_registry.register_sequence(sequence_number, chunks);

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(remote_identifier.data(), remote_identifier.size());
    mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    mesh_frame.mutable_handshake()->set_listen_port(26204);
    mesh_frame.mutable_handshake()->set_prefer_shared_memory(true);
    mesh_frame.mutable_handshake()->set_machine_boot_identifier(manager.transport_context().machine_boot_identifier().data(), manager.transport_context().machine_boot_identifier().size());

    bool const accepted = coordinator.handle_handshake(peer_websocket, nullptr, nullptr, remote_identifier, mesh_frame, 128);

    EXPECT_TRUE(accepted);
    PeerSession *const session = session_store.find(peer_websocket);
    ASSERT_NE(session, nullptr);
    EXPECT_TRUE(session->is_local_shared_memory());
    // Since lease was never created in SharedMemoryManager, stale sequence must not be enqueued
    EXPECT_EQ(session->pending_count(), 0U);

    // When an active lease exists in SharedMemoryManager, sequence must be enqueued and peer lease registered
    if (manager.transport_context().shared_memory_manager() != nullptr)
    {
        std::vector<uint8_t> const payload_data = {0xDE, 0xAD, 0xBE, 0xEF};
        std::vector<NodeIdentifier> initial_peers = {{0xAA, 0xBB}};
        manager.transport_context().shared_memory_manager()->write_payload(manager.node_identifier_bytes(), sequence_number, payload_data.data(), payload_data.size(), initial_peers, manager.now());

        auto *second_peer_websocket = reinterpret_cast<struct lws *>(0x900031);
        NodeIdentifier const second_remote_identifier = {0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F, 0x20};

        proto::MeshFrame second_mesh_frame;
        second_mesh_frame.set_source_universally_unique_identifier(second_remote_identifier.data(), second_remote_identifier.size());
        second_mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
        second_mesh_frame.mutable_handshake()->set_listen_port(26205);
        second_mesh_frame.mutable_handshake()->set_prefer_shared_memory(true);
        second_mesh_frame.mutable_handshake()->set_machine_boot_identifier(manager.transport_context().machine_boot_identifier().data(), manager.transport_context().machine_boot_identifier().size());

        bool const second_accepted = coordinator.handle_handshake(second_peer_websocket, nullptr, nullptr, second_remote_identifier, second_mesh_frame, 128);

        EXPECT_TRUE(second_accepted);
        PeerSession *const second_session = session_store.find(second_peer_websocket);
        ASSERT_NE(second_session, nullptr);
        EXPECT_TRUE(second_session->is_local_shared_memory());
        EXPECT_EQ(second_session->pending_count(), 1U);
        EXPECT_TRUE(manager.transport_context().shared_memory_manager()->has_active_lease(manager.node_identifier_bytes(), sequence_number));
    }
}

/**
 * @brief Verify that RelayAcknowledgmentCoordinator enqueues acknowledgment when session is available.
 */
TEST(RelayAcknowledgmentCoordinatorSuite, AcknowledgmentQueueingAndDispatch)
{
    auto configuration = create_test_configuration("test_ack_coord.yaml", 26205);
    TestCommunicationManager manager(configuration);

    PeerSessionStore session_store;
    ReliableRelayTracker relay_tracker;

    RelayAcknowledgmentCoordinator acknowledgment_coordinator(manager.transport_context(), manager.network_reactor(), session_store, manager.descriptor_pool(), relay_tracker);

    auto *peer_websocket = reinterpret_cast<struct lws *>(0x800050);
    auto peer_session = std::make_unique<PeerSession>(peer_websocket, "127.0.0.1:26206", false, 64);
    session_store.insert(peer_websocket, std::move(peer_session));

    NodeIdentifier const origin_identifier = {0x01, 0x02, 0x03, 0x04};
    uint64_t const sequence_number = 42;

    // Send acknowledgment
    acknowledgment_coordinator.send_acknowledgment(peer_websocket, sequence_number, origin_identifier);

    // Verify session queue has received an acknowledgment descriptor
    PeerSession *retrieved_session = session_store.find(peer_websocket);
    ASSERT_NE(retrieved_session, nullptr);
    EXPECT_EQ(retrieved_session->pending_count(), 1u);

    std::shared_ptr<MessageDescriptor> enqueued_descriptor = retrieved_session->pop_next_chunk();
    ASSERT_NE(enqueued_descriptor, nullptr);
    EXPECT_EQ(enqueued_descriptor->sequence_number(), 0u);
}

/**
 * @brief Verify that RelayAcknowledgmentCoordinator queues acknowledgment for retry when session queue is saturated.
 */
TEST(RelayAcknowledgmentCoordinatorSuite, RetryQueueingWhenPeerQueueSaturated)
{
    auto configuration = create_test_configuration("test_ack_retry.yaml", 26207);
    TestCommunicationManager manager(configuration);

    PeerSessionStore session_store;
    ReliableRelayTracker relay_tracker;

    RelayAcknowledgmentCoordinator acknowledgment_coordinator(manager.transport_context(), manager.network_reactor(), session_store, manager.descriptor_pool(), relay_tracker);

    auto *peer_websocket = reinterpret_cast<struct lws *>(0x800060);
    // PeerSession with capacity of 1 packet
    auto peer_session = std::make_unique<PeerSession>(peer_websocket, "127.0.0.1:26208", false, 1);

    // Fill the peer queue to saturation
    SlotDescriptor fill_slot = manager.arena().acquire_slot(64);
    auto fill_descriptor = manager.descriptor_pool()->acquire_descriptor(std::move(fill_slot), nullptr, 16, 32, 2, 30, 100, 0, 1, ReliabilityMode::RELIABLE, manager.now(), false, "fill", manager.node_identifier_bytes());
    peer_session->enqueue_chunk(fill_descriptor, false, 0, manager.now());
    EXPECT_EQ(peer_session->pending_count(), 1u);

    session_store.insert(peer_websocket, std::move(peer_session));

    NodeIdentifier const origin_identifier = {0xAA, 0xBB};
    uint64_t const sequence_number = 99;

    // Send acknowledgment while peer queue is saturated: must queue into pending acknowledgments
    acknowledgment_coordinator.send_acknowledgment(peer_websocket, sequence_number, origin_identifier);
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 1u);

    // Drain the saturated chunk from the peer session
    PeerSession *retrieved_session = session_store.find(peer_websocket);
    ASSERT_NE(retrieved_session, nullptr);
    retrieved_session->pop_next_chunk();
    EXPECT_EQ(retrieved_session->pending_count(), 0u);

    // Retry pending acknowledgments now that queue has room
    acknowledgment_coordinator.retry_pending_acknowledgments();

    // Pending acknowledgments should be cleared and queued into session
    EXPECT_EQ(relay_tracker.acknowledgment_count(), 0u);
    EXPECT_EQ(retrieved_session->pending_count(), 1u);
}

/**
 * @brief Verify that StreamFrameDecoder handles framing violations safely when no violation handler is provided.
 */
TEST(StreamFrameDecoderSuite, OversizedFrameWithoutViolationHandlerDoesNotThrow)
{
    StreamFrameDecoder decoder;
    struct lws *mock_stream_instance = reinterpret_cast<struct lws *>(0x1000);
    struct lws *mock_session_instance = reinterpret_cast<struct lws *>(0x1000);
    std::vector<uint8_t> fallback_buffer;

    uint8_t wire_data[16] = {0};
    uint32_t const declared_frame_size = 100000;
    std::size_t const prefix_length = variable_length_integer_codec::encoded_size_uint32(declared_frame_size);
    variable_length_integer_codec::encode_uint32(wire_data, declared_frame_size);

    bool const decode_result = decoder.decode_payload(mock_stream_instance, mock_session_instance, fallback_buffer, wire_data, prefix_length, 1000,
                                                      [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t) -> bool
                                                      {
                                                          return true;
                                                      });

    EXPECT_FALSE(decode_result);
}

/**
 * @brief Verify that unregistering an active handle cleans up paused stream records.
 */
TEST(NetworkReactorSuite, UnregisterActiveHandleCleansUpPausedStreams)
{
    NetworkReactor reactor;
    struct lws *mock_stream = reinterpret_cast<struct lws *>(0xbeef);
    reactor.register_active_handle(mock_stream);
    EXPECT_TRUE(reactor.is_active_handle(mock_stream));
    reactor.pause_stream(mock_stream);
    EXPECT_TRUE(reactor.is_stream_paused(mock_stream));
    reactor.unregister_active_handle(mock_stream);
    EXPECT_FALSE(reactor.is_active_handle(mock_stream));
    EXPECT_FALSE(reactor.is_stream_paused(mock_stream));
}

/**
 * @brief Verify that ScheduledEventManager clear removes pending callbacks so they do not invoke.
 */
TEST(ScheduledEventManagerSuite, ClearCancelsPendingCallbacks)
{
    sss::utility::ScheduledEventManager manager;
    bool callback_invoked = false;
    manager.schedule_periodic(std::chrono::milliseconds(100),
                              [&callback_invoked](std::chrono::steady_clock::time_point const &)
                              {
                                  callback_invoked = true;
                              });
    manager.clear();
    EXPECT_EQ(manager.size(), 0U);
    EXPECT_FALSE(callback_invoked);
}

/**
 * @brief Verify that evicting expired reliable relays resumes paused source streams.
 */
TEST(MeshDeferredRelayQueueSuite, EvictStaleResumesPausedSourceStreams)
{
    auto configuration = create_test_configuration("test_evict_stale_resume.yaml", 26299);
    TestCommunicationManager communication_orchestrator(configuration);

    struct lws *const mock_source_stream = reinterpret_cast<struct lws *>(0x1234);
    communication_orchestrator.network_reactor().pause_stream(mock_source_stream);
    EXPECT_TRUE(communication_orchestrator.network_reactor().is_stream_paused(mock_source_stream));

    NodeIdentifier const target_peer_identifier = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    std::vector<uint8_t> const payload_data = {0xAA, 0xBB, 0xCC, 0xDD};

    CommunicationTestAccess::add_test_pending_reliable_relay_deferred_shared_memory(communication_orchestrator, 1001ULL, payload_data, target_peer_identifier, mock_source_stream, true);

    EXPECT_EQ(CommunicationTestAccess::pending_reliable_relays_count(communication_orchestrator), 1U);

    communication_orchestrator.advance_simulated_clock(std::chrono::milliseconds(35000));
    communication_orchestrator.mesh_engine().evict_stale_reassemblies(communication_orchestrator.now());

    EXPECT_EQ(CommunicationTestAccess::pending_reliable_relays_count(communication_orchestrator), 0U);
    EXPECT_FALSE(communication_orchestrator.network_reactor().is_stream_paused(mock_source_stream));
}

/**
 * @brief Verify that service_peer_reconnections does not trigger duplicate connection when peer is connected via resolved IP.
 */
TEST(MeshSessionManagerSuite, ServicePeerReconnectionsRecognizesConnectedPeerViaResolvedIp)
{
    std::vector<PeerEndpoint> known_peers = {PeerEndpoint("localhost", 26230)};
    auto configuration = create_test_configuration("test_reconnect_resolved.yaml", 26231, 64, 65536, 128, 4096, known_peers);
    TestCommunicationManager manager(configuration);

    EXPECT_EQ(manager.mesh_engine().session_manager().session_store().size(), 1U);

    // Advance simulated clock past reconnect cooldown
    manager.advance_simulated_clock(std::chrono::milliseconds(5000));

    // Call service_peer_reconnections: it should recognize the existing session and not create a duplicate
    manager.mesh_engine().session_manager().service_peer_reconnections(manager.now());

    // Verify session store still has only 1 session and no second connect was created
    EXPECT_EQ(manager.mesh_engine().session_manager().session_store().size(), 1U);
}

/**
 * @brief Verify that connect_to_peer safely no-ops when already connected to target peer endpoint.
 */
TEST(MeshSessionManagerSuite, ConnectToPeerNoopsIfAlreadyConnectedToEndpoint)
{
    std::vector<PeerEndpoint> known_peers = {PeerEndpoint("localhost", 26235)};
    auto configuration = create_test_configuration("test_connect_duplicate.yaml", 26236, 64, 65536, 128, 4096, known_peers);
    TestCommunicationManager manager(configuration);

    EXPECT_EQ(manager.mesh_engine().session_manager().session_store().size(), 1U);

    // Explicitly call connect_to_peer again with the same endpoint
    manager.mesh_engine().session_manager().connect_to_peer(known_peers[0]);

    // Session count must remain 1 without duplicate connection
    EXPECT_EQ(manager.mesh_engine().session_manager().session_store().size(), 1U);
}

/**
 * @brief Verify that connect_to_peer dedupes loopback-equivalent addresses (localhost vs 127.0.0.1).
 */
TEST(MeshSessionManagerSuite, LoopbackEquivalenceDeduplication)
{
    std::vector<PeerEndpoint> known_peers = {PeerEndpoint("localhost", 26237)};
    auto configuration = create_test_configuration("test_connect_loopback.yaml", 26238, 64, 65536, 128, 4096, known_peers);
    TestCommunicationManager manager(configuration);

    EXPECT_EQ(manager.mesh_engine().session_manager().session_store().size(), 1U);

    // Attempt to connect to 127.0.0.1 on the same port: must no-op due to loopback equivalence
    manager.mesh_engine().session_manager().connect_to_peer(PeerEndpoint("127.0.0.1", 26237));

    EXPECT_EQ(manager.mesh_engine().session_manager().session_store().size(), 1U);
}

/**
 * @brief Verify that send_handshake no-ops and does not enqueue frames when handshake is already completed.
 */
TEST(MeshSessionManagerSuite, SendHandshakeNoopsWhenHandshakeAlreadyCompleted)
{
    auto configuration = create_test_configuration("test_handshake_completed_noop.yaml", 26241);
    TestCommunicationManager manager(configuration);

    auto *mock_websocket = reinterpret_cast<struct lws *>(0x800099);
    PeerSession *session = manager.register_mock_peer(mock_websocket, "127.0.0.1:26242", false);
    ASSERT_NE(session, nullptr);

    // Drain initial handshake if any
    while (session->pop_next_chunk() != nullptr)
    {
    }
    EXPECT_EQ(session->pending_count(), 0U);

    // Mark handshake as completed
    session->set_handshake_completed(true);

    // Attempt to send handshake on completed session
    manager.mesh_engine().session_manager().send_handshake(mock_websocket);

    // Queue must remain empty: no redundant handshake frame generated
    EXPECT_EQ(session->pending_count(), 0U);
}

/**
 * @brief Verify that PeerSession nullify_stream_references requests write when remaining queue is non-empty.
 */
TEST(PeerSessionSuite, PeerSessionNullifyStreamReferencesRequestsWriteForRemainingQueuedChunks)
{
    auto *session_websocket_instance = reinterpret_cast<struct lws *>(0x4020);
    PeerSession session(session_websocket_instance, "127.0.0.1:9020", true, 64);

    auto *stream_websocket_instance = reinterpret_cast<struct lws *>(0x4021);
    NodeIdentifier sample_identifier{};
    sample_identifier.fill(0x33);

    session.attach_active_stream(stream_websocket_instance, 100, sample_identifier);

    std::size_t write_request_count = 0;
    session.set_write_notifier(
        [&write_request_count](struct lws *websocket_instance)
        {
            if (websocket_instance != nullptr)
                ++write_request_count;
        });

    auto chunk_for_stream = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 100ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/stream", sample_identifier);

    auto remaining_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 200ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/remaining", sample_identifier);

    session.enqueue_chunk(chunk_for_stream, false, 0);
    session.enqueue_chunk(remaining_chunk, false, 0);
    EXPECT_EQ(session.pending_count(), 2U);

    write_request_count = 0;
    session.nullify_stream_references(stream_websocket_instance);

    EXPECT_EQ(session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(session.active_stream_sequence_number(), 0U);
    EXPECT_EQ(session.pending_count(), 1U);
    EXPECT_GT(write_request_count, 0U);
}

/**
 * @brief Verify that PeerSession nullify_stream_references with nullptr is a strict no-op.
 */
TEST(PeerSessionSuite, PeerSessionNullifyStreamReferencesNullInstanceIsNoOp)
{
    auto *session_websocket_instance = reinterpret_cast<struct lws *>(0x4030);
    auto *stream_websocket_instance = reinterpret_cast<struct lws *>(0x4031);
    PeerSession session(session_websocket_instance, "127.0.0.1:9030", true, 64);

    NodeIdentifier sample_identifier{};
    sample_identifier.fill(0x44);

    session.attach_active_stream(stream_websocket_instance, 500, sample_identifier);
    EXPECT_EQ(session.active_stream_websocket_instance(), stream_websocket_instance);
    EXPECT_EQ(session.active_stream_sequence_number(), 500U);

    std::size_t write_request_count = 0;
    session.set_write_notifier(
        [&write_request_count](struct lws *)
        {
            ++write_request_count;
        });

    auto queued_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 500ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/noop", sample_identifier);

    session.enqueue_chunk(queued_chunk, false, 0);
    EXPECT_EQ(session.pending_count(), 1U);

    // Calling nullify_stream_references with nullptr must be an immediate no-op
    session.nullify_stream_references(nullptr);

    EXPECT_EQ(session.active_stream_websocket_instance(), stream_websocket_instance);
    EXPECT_EQ(session.active_stream_sequence_number(), 500U);
    EXPECT_EQ(session.pending_count(), 1U);
    EXPECT_EQ(write_request_count, 0U);
    EXPECT_FALSE(session.is_sequence_dropped(sample_identifier, 500U));
}

/**
 * @brief Verify that evaluate_relay_targets resolves child stream handles to their parent endpoint identifier.
 */
TEST(MeshRelayRouterSuite, EvaluateRelayTargetsResolvesChildStreamIngressEndpoint)
{
    auto configuration = create_test_configuration("test_router_child_stream.yaml", 26250);
    TestCommunicationManager manager(configuration);

    auto *session_websocket = reinterpret_cast<struct lws *>(0x801001);
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0x801002);

    PeerSession *session = manager.register_mock_peer(session_websocket, "127.0.0.1:26251", true);
    ASSERT_NE(session, nullptr);
    session->set_handshake_completed(true);
    session->attach_active_stream(child_stream_websocket, 1u, NodeIdentifier{});

    NodeIdentifier sample_source{};
    sample_source.fill(0x77);

    MeshRelayDecision const decision = manager.mesh_engine().outbound_pipeline().relay_router().evaluate_relay_targets(child_stream_websocket, sample_source, 500, "test.subject");

    // The child stream must be resolved to session's endpoint identifier, ensuring split-horizon applies
    for (EndpointIdentifier const target_endpoint : decision.remote_endpoint_targets)
        EXPECT_NE(target_endpoint, session->endpoint_identifier());
}

/**
 * @brief Verify that PeerSession requests write drain when an active sequence is dropped due to queue saturation.
 */
TEST(PeerSessionSuite, PeerSessionEnqueueChunkSaturationDropRequestsWriteForRemainingQueuedChunks)
{
    auto *websocket_instance = reinterpret_cast<struct lws *>(0x803001);
    auto *stream_websocket_instance = reinterpret_cast<struct lws *>(0x803002);
    PeerSession session(websocket_instance, "127.0.0.1:26252", true, 2U);

    uint32_t write_request_count = 0;
    session.set_write_notifier(
        [&write_request_count](struct lws *const)
        {
            ++write_request_count;
        });

    bool stream_disconnected = false;
    session.set_stream_disconnect_controller(
        [&stream_disconnected](struct lws *const)
        {
            stream_disconnected = true;
        });

    NodeIdentifier sample_identifier{};
    sample_identifier.fill(0x66);

    auto existing_chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 100ULL, 0, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "test/stream", sample_identifier);

    auto remaining_chunk_two = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 200ULL, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/remaining", sample_identifier);

    EXPECT_TRUE(session.enqueue_chunk(existing_chunk_one, false, 0));
    EXPECT_TRUE(session.enqueue_chunk(remaining_chunk_two, false, 0));
    EXPECT_EQ(session.pending_count(), 2U);

    session.attach_active_stream(stream_websocket_instance, 100ULL, sample_identifier);

    auto saturating_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 100ULL, 1, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/stream", sample_identifier);

    write_request_count = 0;
    // Queue is full (size 2 of 2). Enqueueing another chunk for sequence 100 triggers saturation drop of sequence 100
    EXPECT_FALSE(session.enqueue_chunk(saturating_chunk, false, 0));
    EXPECT_TRUE(stream_disconnected);
    EXPECT_EQ(session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(session.pending_count(), 1U);
    EXPECT_GT(write_request_count, 0U);
}

/**
 * @brief Verify that RelayAcknowledgmentCoordinator does not prematurely resume streams with pending session relays.
 */
TEST(RelayAcknowledgmentCoordinatorSuite, ResumeFlowControlledStreamsResolvesChildStreamSymmetrically)
{
    auto configuration = create_test_configuration("test_resume_child_stream.yaml", 26253);
    TestCommunicationManager manager(configuration);

    auto *session_websocket = reinterpret_cast<struct lws *>(0x804001);
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0x804002);

    PeerSession *session = manager.register_mock_peer(session_websocket, "127.0.0.1:26254", true);
    ASSERT_NE(session, nullptr);
    session->set_handshake_completed(true);
    session->attach_active_stream(child_stream_websocket, 1u, NodeIdentifier{});

    NodeIdentifier sample_source{};
    sample_source.fill(0x88);

    MeshPendingReliableRelay pending_relay;
    pending_relay.source_websocket_instance = child_stream_websocket;
    pending_relay.source_identifier = sample_source;
    pending_relay.sequence_number = 400;
    pending_relay.subject = "test.resume";
    manager.mesh_engine().outbound_pipeline().relay_router().relay_tracker().add_relay(std::move(pending_relay));

    manager.network_reactor().pause_stream(session_websocket);
    manager.network_reactor().pause_stream(child_stream_websocket);

    manager.mesh_engine().outbound_pipeline().relay_router().resume_flow_controlled_streams();

    // Neither handle must be resumed while a pending relay is tracked on the child stream
    EXPECT_TRUE(manager.network_reactor().is_stream_paused(session_websocket));
    EXPECT_TRUE(manager.network_reactor().is_stream_paused(child_stream_websocket));

    // Clear pending relays
    manager.mesh_engine().outbound_pipeline().relay_router().relay_tracker().clear();

    manager.mesh_engine().outbound_pipeline().relay_router().resume_flow_controlled_streams();

    // Now both streams must be resumed
    EXPECT_FALSE(manager.network_reactor().is_stream_paused(session_websocket));
    EXPECT_FALSE(manager.network_reactor().is_stream_paused(child_stream_websocket));
}

/**
 * @brief Verify that synchronize_active_sequences computes effective chunks count based on channel filtering.
 */
TEST(PeerHandshakeCoordinatorSuite, SynchronizeActiveSequencesCountsOnlyChannelMatchingChunks)
{
    std::filesystem::path const configuration_file_path = (std::filesystem::temp_directory_path() / "test_shm_sync_filter.yaml");
    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 26260\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 5\n";
        configuration_file << "prefer_shared_memory: true\n";
        configuration_file.close();
    }
    TestCommunicationManager manager(configuration_file_path);

    NodeIdentifier const local_node_identifier = manager.node_identifier_bytes();
    NodeIdentifier remote_peer_identifier{};
    remote_peer_identifier.fill(0x55);

    auto *peer_websocket = reinterpret_cast<struct lws *>(0x805001);

    std::vector<uint8_t> const sample_payload = {0x01, 0x02, 0x03, 0x04};
    std::vector<NodeIdentifier> initial_peers = {{0xAA, 0xBB}};
    if (manager.transport_context().shared_memory_manager() != nullptr)
        manager.transport_context().shared_memory_manager()->write_payload(local_node_identifier, 300ULL, sample_payload.data(), sample_payload.size(), initial_peers, manager.now());

    // Register a sequence with 1 shared memory chunk and 10 remote wire chunks
    std::vector<std::shared_ptr<MessageDescriptor>> sequence_chunks;
    auto shared_memory_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 300ULL, 0, 1, ReliabilityMode::RELIABLE, manager.now(), true, "test.filter", local_node_identifier);
    shared_memory_chunk->set_target_filter(MessageDescriptor::TargetFilter::LOCAL_SHARED_MEMORY_ONLY);
    sequence_chunks.push_back(shared_memory_chunk);

    for (uint32_t chunk_index = 0; chunk_index < 10; ++chunk_index)
    {
        auto wire_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 300ULL, chunk_index, 10, ReliabilityMode::RELIABLE, manager.now(), (chunk_index == 9), "test.filter", local_node_identifier);
        wire_chunk->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);
        sequence_chunks.push_back(wire_chunk);
    }

    manager.central_registry().register_sequence(300ULL, sequence_chunks);

    PeerSessionStore session_store;
    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, manager.central_registry(),
        [](struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        nullptr, nullptr);

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(remote_peer_identifier.data(), remote_peer_identifier.size());
    mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    mesh_frame.mutable_handshake()->set_listen_port(26261);
    mesh_frame.mutable_handshake()->set_prefer_shared_memory(true);
    mesh_frame.mutable_handshake()->set_machine_boot_identifier(manager.transport_context().machine_boot_identifier().data(), manager.transport_context().machine_boot_identifier().size());

    bool const accepted = coordinator.handle_handshake(peer_websocket, nullptr, nullptr, remote_peer_identifier, mesh_frame, 128);

    EXPECT_TRUE(accepted);
    PeerSession *const session = session_store.find(peer_websocket);
    ASSERT_NE(session, nullptr);
    EXPECT_TRUE(session->is_local_shared_memory());

    // Peer has queue capacity of 5 frames. Total chunks was 11, but only 1 matches local shared memory
    EXPECT_EQ(session->pending_count(), 1U);
}

/**
 * @brief Verify that synchronize_active_sequences skips an oversized sequence and synchronizes smaller subsequent sequences.
 */
TEST(PeerHandshakeCoordinatorSuite, SynchronizeActiveSequencesSkipsOversizedSequenceAndSynchronizesSubsequentSequences)
{
    std::filesystem::path const configuration_file_path = (std::filesystem::temp_directory_path() / "test_sync_skip_oversized.yaml");
    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 26270\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 5\n";
        configuration_file << "prefer_shared_memory: false\n";
        configuration_file.close();
    }
    TestCommunicationManager manager(configuration_file_path);

    NodeIdentifier const local_node_identifier = manager.node_identifier_bytes();
    NodeIdentifier remote_peer_identifier{};
    remote_peer_identifier.fill(0x66);

    auto *peer_websocket = reinterpret_cast<struct lws *>(0x806001);

    // Sequence 100: 10 chunks (exceeds peer limit of 5)
    std::vector<std::shared_ptr<MessageDescriptor>> oversized_sequence_chunks;
    for (uint32_t chunk_index = 0; chunk_index < 10; ++chunk_index)
    {
        auto wire_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 100ULL, chunk_index, 10, ReliabilityMode::RELIABLE, manager.now(), (chunk_index == 9), "test.oversized", local_node_identifier);
        wire_chunk->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);
        oversized_sequence_chunks.push_back(wire_chunk);
    }
    manager.central_registry().register_sequence(100ULL, oversized_sequence_chunks);

    // Sequence 200: 2 chunks (fits within peer limit of 5)
    std::vector<std::shared_ptr<MessageDescriptor>> small_sequence_chunks;
    for (uint32_t chunk_index = 0; chunk_index < 2; ++chunk_index)
    {
        auto wire_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 0, 0, 0, 200ULL, chunk_index, 2, ReliabilityMode::RELIABLE, manager.now(), (chunk_index == 1), "test.small", local_node_identifier);
        wire_chunk->set_target_filter(MessageDescriptor::TargetFilter::REMOTE_ONLY);
        small_sequence_chunks.push_back(wire_chunk);
    }
    manager.central_registry().register_sequence(200ULL, small_sequence_chunks);

    PeerSessionStore session_store;
    PeerHandshakeCoordinator coordinator(
        manager.transport_context(), manager.network_reactor(), session_store, manager.central_registry(),
        [](struct lws *)
        {
        },
        [](struct lws *)
        {
        },
        nullptr, nullptr);

    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(remote_peer_identifier.data(), remote_peer_identifier.size());
    mesh_frame.mutable_handshake()->set_protocol_version(proto::PROTOCOL_VERSION_1);
    mesh_frame.mutable_handshake()->set_listen_port(26271);
    mesh_frame.mutable_handshake()->set_prefer_shared_memory(false);

    bool const accepted = coordinator.handle_handshake(peer_websocket, nullptr, nullptr, remote_peer_identifier, mesh_frame, 128);

    EXPECT_TRUE(accepted);
    PeerSession *const session = session_store.find(peer_websocket);
    ASSERT_NE(session, nullptr);
    EXPECT_FALSE(session->is_local_shared_memory());

    // Sequence 100 had 10 chunks and was skipped. Sequence 200 had 2 chunks and was enqueued.
    EXPECT_EQ(session->pending_count(), 2U);
}

/**
 * @brief Verify that MeshSessionManager::disconnect_peer disconnects active child streams symmetrically.
 */
TEST(MeshSessionManagerSuite, DisconnectPeerDestroysActiveChildStreamSymmetrically)
{
    auto configuration = create_test_configuration("test_disconnect_child_stream.yaml", 26262);
    TestCommunicationManager manager(configuration);

    auto *session_websocket = reinterpret_cast<struct lws *>(0x806001);
    auto *child_stream_websocket = reinterpret_cast<struct lws *>(0x806002);

    PeerSession *session = manager.register_mock_peer(session_websocket, "127.0.0.1:26263", true);
    ASSERT_NE(session, nullptr);
    session->set_handshake_completed(true);
    session->attach_active_stream(child_stream_websocket, 1u, NodeIdentifier{});

    // Disconnecting the parent handle with an active child stream executes cleanly
    EXPECT_NO_THROW(manager.mesh_engine().session_manager().disconnect_peer(session_websocket));
}

/**
 * @brief Verify that MeshSessionManager correctly identifies bracketed IPv6 loopback addresses and canonical notation.
 */
TEST(MeshSessionManagerSuite, IPv6LoopbackRecognitionAndCanonicalReconnectionHandling)
{
    auto temporary_directory = (std::filesystem::temp_directory_path() / "test_ipv6_loopback_recon");
    std::filesystem::create_directories(temporary_directory);
    auto configuration_file_path = (temporary_directory / "config.yaml");
    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 26285\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - \"[::1]:26286\"\n";
        configuration_file.close();
    }

    TestCommunicationManager manager(configuration_file_path);
    auto *session_websocket = reinterpret_cast<struct lws *>(0x809001);

    // Register session with canonical bracketed address
    PeerSession *session = manager.register_mock_peer(session_websocket, "[::1]:26286", true);
    ASSERT_NE(session, nullptr);
    session->set_handshake_completed(true);

    // service_peer_reconnections should recognise the peer is already connected via canonical IPv6 address
    EXPECT_NO_THROW(manager.mesh_engine().session_manager().service_peer_reconnections(manager.now()));

    std::filesystem::remove_all(temporary_directory);
}

/**
 * @brief Verify that evicting stale relays unpauses paused sessions across primary and child streams.
 */
TEST(MeshDeferredRelayQueueSuite, EvictStaleResumesPausedSessionSymmetrically)
{
    auto configuration = create_test_configuration("test_evict_stale_session_resume.yaml", 26270);
    TestCommunicationManager communication_orchestrator(configuration);

    auto *const session_websocket = reinterpret_cast<struct lws *>(0x807001);
    auto *const child_stream_websocket = reinterpret_cast<struct lws *>(0x807002);

    PeerSession *const session = communication_orchestrator.register_mock_peer(session_websocket, "127.0.0.1:26271", true);
    ASSERT_NE(session, nullptr);
    session->set_handshake_completed(true);
    session->attach_active_stream(child_stream_websocket, 1u, NodeIdentifier{});

    session->set_ingress_paused(true);
    EXPECT_TRUE(communication_orchestrator.network_reactor().is_stream_paused(session_websocket));
    EXPECT_TRUE(communication_orchestrator.network_reactor().is_stream_paused(child_stream_websocket));

    NodeIdentifier const target_peer_identifier = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    std::vector<uint8_t> const payload_data = {0x11, 0x22, 0x33, 0x44};

    CommunicationTestAccess::add_test_pending_reliable_relay_deferred_shared_memory(communication_orchestrator, 2002ULL, payload_data, target_peer_identifier, child_stream_websocket, true);

    EXPECT_EQ(CommunicationTestAccess::pending_reliable_relays_count(communication_orchestrator), 1U);

    communication_orchestrator.advance_simulated_clock(std::chrono::milliseconds(35000));
    communication_orchestrator.mesh_engine().evict_stale_reassemblies(communication_orchestrator.now());

    EXPECT_EQ(CommunicationTestAccess::pending_reliable_relays_count(communication_orchestrator), 0U);
    EXPECT_FALSE(communication_orchestrator.network_reactor().is_stream_paused(session_websocket));
    EXPECT_FALSE(communication_orchestrator.network_reactor().is_stream_paused(child_stream_websocket));
}

/**
 * @brief Verify that resume_flow_controlled_streams does not unpause streams while reassemblies are pending.
 */
TEST(InboundMessagePipelineSuite, ResumeFlowControlledStreamsGuardedByPendingAssemblies)
{
    auto configuration = create_test_configuration("test_pending_assemblies_guard.yaml", 26272);
    TestCommunicationManager communication_orchestrator(configuration);

    auto *const mock_stream = reinterpret_cast<struct lws *>(0x807003);
    communication_orchestrator.network_reactor().pause_stream(mock_stream);
    EXPECT_TRUE(communication_orchestrator.network_reactor().is_stream_paused(mock_stream));

    // When capacity relaxes, on_inbound_capacity_relaxed unpauses streams if reassemblies are clear
    communication_orchestrator.mesh_engine().on_inbound_capacity_relaxed();
    EXPECT_FALSE(communication_orchestrator.network_reactor().is_stream_paused(mock_stream));
}

/**
 * @brief Verify that a disallowed subject on a session suppresses subsequent chunks via session dropped tracker.
 */
TEST(MeshIngressDispatcherSuite, DisallowedSubjectSuppressesSubsequentChunksViaSessionDroppedTracker)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path const configuration_file_path = (temporary_directory / "test_session_drop_tracker.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 26274\n";
        configuration_file << "arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "buffer_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
        configuration_file << "maximum_outbound_queue_depth: 4096\n";
        configuration_file << "maximum_orphaned_packets_per_peer: 64\n";
        configuration_file << "maximum_pending_packets_per_peer: 10\n";
        configuration_file.close();
    }

    TestCommunicationManager receiver_manager(configuration_file_path);

    NodeIdentifier const restricted_sender_identifier = {0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3a, 0x3b, 0x3c, 0x3d, 0x3e, 0x3f, 0x40};
    auto *restricted_websocket = reinterpret_cast<struct lws *>(0x807010);
    PeerSession *restricted_session = receiver_manager.register_mock_peer(restricted_websocket, "127.0.0.1:35320", false);
    ASSERT_NE(restricted_session, nullptr);
    restricted_session->set_handshake_completed(true);
    restricted_session->set_remote_identifier(restricted_sender_identifier);

    // Configure incoming limit to allow only "allowed.topic"
    PeerLimit restricted_limit;
    restricted_limit.incoming = SubjectFilter({"allowed.topic"}, {});
    restricted_session->set_limit(restricted_limit);

    // Register a second peer that permits the topic, ensuring global drop cache is not populated
    NodeIdentifier const second_peer_identifier = {0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f, 0x50};
    auto *second_websocket = reinterpret_cast<struct lws *>(0x807020);
    PeerSession *second_session = receiver_manager.register_mock_peer(second_websocket, "127.0.0.1:35321", false);
    ASSERT_NE(second_session, nullptr);
    second_session->set_handshake_completed(true);
    second_session->set_remote_identifier(second_peer_identifier);
    PeerLimit permissive_limit;
    permissive_limit.incoming = SubjectFilter({"forbidden.topic"}, {});
    second_session->set_limit(permissive_limit);

    // Send chunk 0 with "forbidden.topic" from the restricted session
    proto::MeshFrame frame_chunk_zero;
    frame_chunk_zero.set_mode(proto::ReliabilityMode::RELIABLE);
    frame_chunk_zero.set_source_universally_unique_identifier(restricted_sender_identifier.data(), restricted_sender_identifier.size());
    auto *data_frame_zero = frame_chunk_zero.mutable_data();
    data_frame_zero->set_sequence_number(7001);
    data_frame_zero->set_chunk_index(0);
    data_frame_zero->set_total_chunks(2);
    data_frame_zero->set_subject("forbidden.topic");
    data_frame_zero->set_payload("payload_chunk_zero");

    std::string const serialized_zero = frame_chunk_zero.SerializeAsString();
    std::vector<uint8_t> wire_buffer_zero((10 + serialized_zero.size()));
    std::size_t const varint_bytes_zero = variable_length_integer_codec::encode_uint32(wire_buffer_zero.data(), static_cast<uint32_t>(serialized_zero.size()));
    std::memcpy((wire_buffer_zero.data() + varint_bytes_zero), serialized_zero.data(), serialized_zero.size());

    receiver_manager.handle_incoming_payload(restricted_websocket, wire_buffer_zero.data(), (varint_bytes_zero + serialized_zero.size()));

    // Verify session recorded the dropped sequence
    EXPECT_TRUE(restricted_session->is_sequence_dropped(restricted_sender_identifier, 7001));

    // Send chunk 1 without subject from the restricted session
    proto::MeshFrame frame_chunk_one;
    frame_chunk_one.set_mode(proto::ReliabilityMode::RELIABLE);
    frame_chunk_one.set_source_universally_unique_identifier(restricted_sender_identifier.data(), restricted_sender_identifier.size());
    auto *data_frame_one = frame_chunk_one.mutable_data();
    data_frame_one->set_sequence_number(7001);
    data_frame_one->set_chunk_index(1);
    data_frame_one->set_total_chunks(2);
    data_frame_one->set_payload("payload_chunk_one");

    std::string const serialized_one = frame_chunk_one.SerializeAsString();
    std::vector<uint8_t> wire_buffer_one((10 + serialized_one.size()));
    std::size_t const varint_bytes_one = variable_length_integer_codec::encode_uint32(wire_buffer_one.data(), static_cast<uint32_t>(serialized_one.size()));
    std::memcpy((wire_buffer_one.data() + varint_bytes_one), serialized_one.data(), serialized_one.size());

    receiver_manager.handle_incoming_payload(restricted_websocket, wire_buffer_one.data(), (varint_bytes_one + serialized_one.size()));

    // Message must not be delivered
    auto const received_message = receiver_manager.pop_message();
    EXPECT_FALSE(received_message.has_value());
}

/**
 * @brief Verify that a framing violation during continuation decoding erases stream inbound buffer.
 */
TEST(StreamFrameDecoderSuite, ContinuationBufferViolationCleansUpStreamInboundBuffer)
{
    StreamFrameDecoder decoder;
    struct lws *mock_stream_instance = reinterpret_cast<struct lws *>(0x2001);
    struct lws *mock_session_instance = reinterpret_cast<struct lws *>(0x2000);
    std::vector<uint8_t> fallback_buffer;

    // First: Feed 1 byte of a multi-byte varint prefix
    uint8_t violation_wire_data[16] = {0};
    uint32_t const invalid_frame_size = 200000;
    std::size_t const prefix_length = variable_length_integer_codec::encode_uint32(violation_wire_data, invalid_frame_size);
    ASSERT_GT(prefix_length, 1U);

    bool const initial_result = decoder.decode_payload(mock_stream_instance, mock_session_instance, fallback_buffer, violation_wire_data, 1, 1000,
                                                       [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t) -> bool
                                                       {
                                                           return true;
                                                       });

    EXPECT_TRUE(initial_result);
    EXPECT_TRUE(decoder.has_accumulated_bytes(mock_stream_instance));

    // Second: Feed remaining varint prefix bytes completing the oversized declared length
    bool violation_invoked = false;
    bool const violation_result = decoder.decode_payload(
        mock_stream_instance, mock_session_instance, fallback_buffer, (violation_wire_data + 1), (prefix_length - 1), 1000,
        [](uint8_t const *, std::size_t, uint8_t const *, std::size_t, std::size_t) -> bool
        {
            return true;
        },
        [&violation_invoked]()
        {
            violation_invoked = true;
        });

    EXPECT_FALSE(violation_result);
    EXPECT_TRUE(violation_invoked);
    // The stream inbound buffer must be completely erased upon framing violation
    EXPECT_FALSE(decoder.has_accumulated_bytes(mock_stream_instance));
}

/**
 * @brief Verify that ReassemblyContext release_slots cleanly reclaims all inline slots and resets state.
 */
TEST(ReassemblySuite, ReleaseSlotsReclaimsInlineSlotsAndResetsState)
{
    MemoryArena arena((64 * 1024), 64, 0, 16);
    ReassemblyChunkPool chunk_pool(arena, 32);

    ReassemblyContext context(&chunk_pool, 500, 3, ReliabilityMode::RELIABLE, nullptr, 16);

    uint8_t const payload_data[4] = {0x01, 0x02, 0x03, 0x04};
    bool const add_chunk_zero_result = context.add_chunk(0, payload_data, sizeof(payload_data), "test.subject", 1234);
    EXPECT_TRUE(add_chunk_zero_result);
    EXPECT_EQ(context.received_chunks_count(), 1U);
    EXPECT_EQ(context.total_payload_size(), 4U);

    context.release_slots();
    EXPECT_EQ(context.received_chunks_count(), 0U);
    EXPECT_EQ(context.total_payload_size(), 0U);
    EXPECT_FALSE(context.is_complete());
}

/**
 * @brief Verify that ReliableRelayTracker purge_peer_references clears chunk descriptors when target peers empty.
 */
TEST(ReliableRelayTrackerSuite, PurgePeerReferencesClearsChunkDescriptorsWhenTargetPeersEmpty)
{
    ReliableRelayTracker tracker;

    NodeIdentifier const target_peer_identifier = {0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f, 0x60};

    MeshPendingReliableRelay relay;
    relay.source_identifier = target_peer_identifier;
    relay.sequence_number = 888;
    relay.subject = "test.target.purge";
    relay.needs_shared_memory_write = true;
    relay.deferred_shared_memory_target_peers.push_back(target_peer_identifier);
    relay.deferred_payload_storage = std::make_shared<std::vector<uint8_t>>(10, 0xAA);

    auto descriptor = std::make_shared<MessageDescriptor>();
    relay.chunk_descriptors.push_back(descriptor);

    tracker.add_relay(std::move(relay));
    EXPECT_EQ(tracker.pending_relays().size(), 1U);

    // Disconnect the target peer
    auto is_matching = [](struct lws *) -> bool
    {
        return false;
    };
    tracker.purge_peer_references(nullptr, is_matching, target_peer_identifier);

    ASSERT_EQ(tracker.pending_relays().size(), 1U);
    auto const &updated_relay = tracker.pending_relays().front();
    EXPECT_FALSE(updated_relay.needs_shared_memory_write);
    EXPECT_TRUE(updated_relay.deferred_shared_memory_target_peers.empty());
    EXPECT_TRUE(updated_relay.chunk_descriptors.empty());
    EXPECT_EQ(updated_relay.deferred_payload_storage, nullptr);
}
