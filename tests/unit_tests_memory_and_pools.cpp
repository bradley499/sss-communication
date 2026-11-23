#include "unit_test_fixture.hpp"

TEST(MeshRoutingSuite, ReassemblyContextPool_AcquisitionAndRecycling)
{
    constexpr std::size_t test_chunk_buffer_size = 65536;
    constexpr std::size_t initial_pool_capacity = 4;
    constexpr uint64_t sequence_number_one = 1;
    constexpr uint64_t sequence_number_two = 2;
    constexpr uint64_t sequence_number_three = 3;
    constexpr uint64_t sequence_number_four = 4;
    constexpr uint64_t sequence_number_five = 5;
    constexpr uint64_t sequence_number_six = 6;
    constexpr uint32_t total_chunks_ten = 10;
    constexpr uint32_t total_chunks_two = 2;
    constexpr uint32_t inline_threshold = 64;
    constexpr std::size_t expected_three_available = 3;
    constexpr std::size_t expected_one_available = 1;

    MemoryArena test_arena((64 * 1024 * 1024), test_chunk_buffer_size, (128 * 1024 * 1024));
    ReassemblyChunkPool chunk_pool(test_arena, test_chunk_buffer_size);
    ReassemblyContextPool pool(test_arena, initial_pool_capacity);
    EXPECT_EQ(pool.capacity(), initial_pool_capacity);
    EXPECT_EQ(pool.available_contexts_count(), initial_pool_capacity);

    // Acquire 4 contexts
    auto *context_one = pool.acquire_context(&chunk_pool, sequence_number_one, total_chunks_ten, ReliabilityMode::RELIABLE, nullptr, inline_threshold);
    ASSERT_TRUE((context_one != nullptr));
    EXPECT_TRUE(context_one->is_pooled());
    EXPECT_EQ(pool.available_contexts_count(), expected_three_available);

    auto *context_two = pool.acquire_context(&chunk_pool, sequence_number_two, total_chunks_ten, ReliabilityMode::RELIABLE, nullptr, inline_threshold);
    auto *context_three = pool.acquire_context(&chunk_pool, sequence_number_three, total_chunks_ten, ReliabilityMode::RELIABLE, nullptr, inline_threshold);
    auto *context_four = pool.acquire_context(&chunk_pool, sequence_number_four, total_chunks_ten, ReliabilityMode::RELIABLE, nullptr, inline_threshold);
    EXPECT_EQ(pool.available_contexts_count(), 0);

    // Acquire 5th (overflow fallback)
    auto *context_five = pool.acquire_context(&chunk_pool, sequence_number_five, total_chunks_ten, ReliabilityMode::RELIABLE, nullptr, inline_threshold);
    ASSERT_TRUE((context_five != nullptr));
    EXPECT_FALSE(context_five->is_pooled());
    EXPECT_EQ(pool.available_contexts_count(), 0);

    // Release context 5 (overflow freed)
    pool.release_context(context_five);
    EXPECT_EQ(pool.available_contexts_count(), 0);

    // Release context 1 (recycled to pool)
    pool.release_context(context_one);
    EXPECT_EQ(pool.available_contexts_count(), expected_one_available);

    // Re-acquire gets recycled context
    auto *reacquired = pool.acquire_context(&chunk_pool, sequence_number_six, total_chunks_two, ReliabilityMode::UNRELIABLE, nullptr, inline_threshold);
    EXPECT_EQ(reacquired, context_one);
    EXPECT_TRUE(reacquired->is_pooled());
    EXPECT_EQ(pool.available_contexts_count(), 0);

    pool.release_context(reacquired);
    pool.release_context(context_two);
    pool.release_context(context_three);
    pool.release_context(context_four);
    EXPECT_EQ(pool.available_contexts_count(), initial_pool_capacity);
}

TEST(MeshRoutingSuite, MessageDescriptorPool_AcquisitionAndRecycling)
{
    constexpr std::size_t initial_pool_capacity = 4;
    MemoryArena test_arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    auto pool = std::make_shared<MessageDescriptorPool>(test_arena, initial_pool_capacity);
    EXPECT_EQ(pool->capacity(), initial_pool_capacity);
    EXPECT_EQ(pool->available_descriptors_count(), initial_pool_capacity);

    constexpr uint8_t byte_one = 1;
    constexpr uint8_t byte_two = 2;
    constexpr uint8_t byte_three = 3;
    constexpr uint8_t byte_four = 4;
    NodeIdentifier const node_identifier = {byte_one, byte_two, byte_three, byte_four};

    constexpr std::size_t wire_length = 100;
    constexpr std::size_t varint_length = 2;
    constexpr std::size_t protobuf_length = 98;
    constexpr uint64_t sequence_number_one = 1;
    constexpr uint64_t sequence_number_two = 2;
    constexpr uint64_t sequence_number_three = 3;
    constexpr uint64_t sequence_number_four = 4;
    constexpr uint64_t sequence_number_five = 5;
    constexpr uint32_t total_chunks = 1;
    constexpr std::size_t expected_three_available = 3;

    {
        auto descriptor_one = pool->acquire_descriptor(SlotDescriptor{}, nullptr, 0, wire_length, varint_length, protobuf_length, sequence_number_one, 0, total_chunks, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/subject", node_identifier);
        ASSERT_TRUE((descriptor_one != nullptr));
        EXPECT_TRUE(descriptor_one->is_pooled());
        EXPECT_EQ(pool->available_descriptors_count(), expected_three_available);

        auto descriptor_two = pool->acquire_descriptor(SlotDescriptor{}, nullptr, 0, wire_length, varint_length, protobuf_length, sequence_number_two, 0, total_chunks, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/subject", node_identifier);
        auto descriptor_three = pool->acquire_descriptor(SlotDescriptor{}, nullptr, 0, wire_length, varint_length, protobuf_length, sequence_number_three, 0, total_chunks, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/subject", node_identifier);
        auto descriptor_four = pool->acquire_descriptor(SlotDescriptor{}, nullptr, 0, wire_length, varint_length, protobuf_length, sequence_number_four, 0, total_chunks, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/subject", node_identifier);
        EXPECT_EQ(pool->available_descriptors_count(), 0);

        // Acquire 5th (overflow)
        auto descriptor_five = pool->acquire_descriptor(SlotDescriptor{}, nullptr, 0, wire_length, varint_length, protobuf_length, sequence_number_five, 0, total_chunks, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "test/subject", node_identifier);
        ASSERT_TRUE((descriptor_five != nullptr));
        EXPECT_FALSE(descriptor_five->is_pooled());
        EXPECT_EQ(pool->available_descriptors_count(), 0);
    }
    // When descriptors go out of scope, they automatically recycle back to the pool!
    EXPECT_EQ(pool->available_descriptors_count(), initial_pool_capacity);
}

TEST(MeshRoutingSuite, ReassemblySlotExhaustionReturnsNullopt)
{
    // Configure an arena with zero available slots and zero heap overflow
    MemoryArena constrained_arena(64, 64, 0, 16);
    // Acquire the only slot so the arena becomes completely saturated
    SlotDescriptor active_slot = constrained_arena.acquire_slot(16);
    EXPECT_TRUE(active_slot.is_valid());

    ReassemblyChunkPool chunk_pool(constrained_arena, 64);
    ReassemblyContext reassembly_context;
    uint64_t const sequence_number = 100;
    uint32_t const total_chunks = 1;
    reassembly_context.reset(&chunk_pool, sequence_number, total_chunks, ReliabilityMode::RELIABLE, nullptr, 64);

    std::vector<uint8_t> const chunk_payload = {0x01, 0x02, 0x03, 0x04};
    bool const added = reassembly_context.add_chunk(0, chunk_payload.data(), chunk_payload.size(), "test/topic", 1000);
    EXPECT_TRUE(added);
    EXPECT_TRUE(reassembly_context.is_complete());

    NodeIdentifier const source_node_identifier = test_node_identifier;
    // Assembling with saturated arena must fail and return nullopt (never return a corrupted empty message)
    std::optional<Message> const assembled_message = reassembly_context.assemble(constrained_arena, source_node_identifier);
    EXPECT_FALSE(assembled_message.has_value());
}

TEST(MeshRoutingSuite, SharedMemoryManager_OverflowAndAlignmentRejection)
{
    NodeIdentifier const local_node_identifier = test_node_identifier;
    SharedMemoryManager shared_memory_manager(local_node_identifier, 4096);
    ASSERT_TRUE(shared_memory_manager.is_valid());

    // 1. Unaligned offset must be rejected
    uint64_t const unaligned_offset = 7;
    auto unaligned_reference = shared_memory_manager.acquire_payload_reference(local_node_identifier, 1, unaligned_offset, 64);
    EXPECT_EQ(unaligned_reference, nullptr);

    // 2. Huge offset wrapping uint64 arithmetic must be rejected
    uint64_t const overflow_offset = (std::numeric_limits<uint64_t>::max() - 16);
    auto overflow_reference = shared_memory_manager.acquire_payload_reference(local_node_identifier, 1, overflow_offset, 64);
    EXPECT_EQ(overflow_reference, nullptr);

    // 3. Huge length wrapping uint64 arithmetic must be rejected
    uint64_t const aligned_offset = 64;
    uint64_t const overflow_length = (std::numeric_limits<uint64_t>::max() - 32);
    auto overflow_length_reference = shared_memory_manager.acquire_payload_reference(local_node_identifier, 1, aligned_offset, overflow_length);
    EXPECT_EQ(overflow_length_reference, nullptr);

    // 4. Huge payload size wrapping uint64 arithmetic during write_payload must be rejected
    uint8_t const dummy_byte = 0xAA;
    uint64_t const overflow_write_size = (std::numeric_limits<uint64_t>::max() - 10);
    auto overflow_write_result = shared_memory_manager.write_payload(local_node_identifier, 1, &dummy_byte, overflow_write_size);
    EXPECT_FALSE(overflow_write_result.has_value());
}

TEST(MeshRoutingSuite, PeerSession_EnqueueChunkWithSimulatedClock)
{
    PeerSession peer_session(nullptr, "127.0.0.1:9000", true, 1);
    auto const baseline_time = std::chrono::steady_clock::now();

    auto descriptor_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 1, 0, 1, ReliabilityMode::UNRELIABLE, baseline_time, true, "test/topic", test_node_identifier);

    // Enqueue first chunk to saturate queue (capacity = 1)
    EXPECT_TRUE(peer_session.enqueue_chunk(descriptor_one, true, 100, baseline_time));
    EXPECT_EQ(peer_session.pending_count(), 1u);

    // Advance simulated time by 200 ms (past the 100 ms stagnation threshold)
    auto const advanced_time = (baseline_time + std::chrono::milliseconds(200));

    auto descriptor_two = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 2, 0, 1, ReliabilityMode::UNRELIABLE, advanced_time, true, "test/topic", test_node_identifier);

    // Enqueuing descriptor_two with advanced simulated time must evict stagnant descriptor_one and accept descriptor_two
    EXPECT_TRUE(peer_session.enqueue_chunk(descriptor_two, true, 100, advanced_time));
    EXPECT_EQ(peer_session.pending_count(), 1u);
    EXPECT_EQ(peer_session.peek_next_chunk()->sequence_number(), 2u);
}

TEST(MeshRoutingSuite, CentralRegistry_SingleChunkOverload)
{
    CentralRegistry central_registry;
    auto descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 42, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "single/chunk", test_node_identifier);

    central_registry.register_sequence(42, descriptor);
    EXPECT_TRUE(central_registry.is_full_message(42));

    auto const retrieved_chunks = central_registry.get_sequence_chunks(42);
    ASSERT_EQ(retrieved_chunks.size(), 1u);
    EXPECT_EQ(retrieved_chunks.front()->sequence_number(), 42u);
}

TEST(MeshRoutingSuite, MessageSlicer_MaximumSubjectDynamicSizing)
{
    std::size_t constexpr buffer_size_bytes = 4096;
    MemoryArena arena((buffer_size_bytes * 4), buffer_size_bytes, (buffer_size_bytes * 16));

    std::string const maximum_subject(1136, 's');
    std::vector<uint8_t> const payload_data(256, 0xAA);

    auto const chunk_descriptors = message_slicer::slice(arena, test_node_identifier, maximum_subject, payload_data.data(), payload_data.size(), ReliabilityMode::RELIABLE, 1001, std::chrono::steady_clock::now());

    ASSERT_FALSE(chunk_descriptors.empty());
    EXPECT_EQ(chunk_descriptors.front()->subject(), maximum_subject);
    EXPECT_NE(chunk_descriptors.front()->frame_payload_pointer(), nullptr);
    EXPECT_GT(chunk_descriptors.front()->frame_payload_length(), 0u);
}

TEST(MeshRoutingSuite, MemoryArena_DeferredReclamationQueueSaturationNoLeak)
{
    std::size_t constexpr buffer_size_bytes = 1024;
    std::size_t constexpr total_slot_count = 10;
    std::size_t constexpr queue_capacity = 3;

    MemoryArena arena((buffer_size_bytes * total_slot_count), buffer_size_bytes, 0, queue_capacity);
    arena.set_reactor_thread_identifier(std::this_thread::get_id());

    // Ensure calling thread is not recognized as reactor thread
    std::thread foreign_thread(
        [&arena]()
        {
            std::vector<SlotDescriptor> acquired_slots;
            acquired_slots.reserve(total_slot_count);

            for (std::size_t slot_index = 0; slot_index < total_slot_count; ++slot_index)
            {
                SlotDescriptor slot = arena.acquire_slot();
                ASSERT_TRUE(slot.is_valid());
                acquired_slots.push_back(std::move(slot));
            }

            EXPECT_EQ(arena.available_slots(), 0u);

            // Returning all slots on non-reactor thread must saturate deferred queue and fallback to freelist mutex
            for (auto &slot : acquired_slots)
                slot.reset();
        });
    foreign_thread.join();

    // Drain deferred queue on reactor thread
    arena.drain_deferred_reclamation_queue();

    // All slots must be reclaimed with zero leaks
    EXPECT_EQ(arena.available_slots(), total_slot_count);
}

TEST(MeshRoutingSuite, CentralRegistry_ThreadSafeConcurrentAccess)
{
    CentralRegistry central_registry(128);
    std::atomic<bool> stop_flag{false};

    // Thread 1: Rapidly registers sequences
    std::thread writer_thread(
        [&central_registry, &stop_flag]()
        {
            for (uint64_t sequence_index = 1; (sequence_index <= 500) && !stop_flag.load(); ++sequence_index)
            {
                auto chunk_descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, sequence_index, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "concurrent/topic", test_node_identifier);

                central_registry.register_sequence(sequence_index, chunk_descriptor);
            }
        });

    // Thread 2: Concurrently reads active sequences and checks full message integrity
    std::thread reader_thread(
        [&central_registry, &stop_flag]()
        {
            for (std::size_t iteration_index = 0; (iteration_index < 500) && !stop_flag.load(); ++iteration_index)
            {
                auto const active_sequences = central_registry.active_sequence_numbers();
                for (uint64_t const active_sequence : active_sequences)
                {
                    if (central_registry.is_full_message(active_sequence))
                    {
                        auto const chunks = central_registry.get_sequence_chunks(active_sequence);
                        (void)chunks;
                    }
                }
            }
        });

    writer_thread.join();
    stop_flag.store(true);
    reader_thread.join();

    EXPECT_GT(central_registry.active_sequence_numbers().size(), 0u);
}

TEST(MeshRoutingSuite, SharedMemoryManager_RollbackPayloadReclaimsLease)
{
    NodeIdentifier const local_node_identifier = generate_random_universally_unique_identifier();
    NodeIdentifier const peer_node_identifier = generate_random_universally_unique_identifier();

    uint64_t constexpr segment_capacity = 4096;
    SharedMemoryManager shared_memory_manager(local_node_identifier, segment_capacity);
    ASSERT_TRUE(shared_memory_manager.is_valid());

    std::vector<uint8_t> payload_data(1000, 0xAA);
    std::vector<NodeIdentifier> target_peers = {peer_node_identifier};

    auto const first_offset = shared_memory_manager.write_payload(local_node_identifier, 1, payload_data.data(), payload_data.size(), target_peers);
    ASSERT_TRUE(first_offset.has_value());

    auto const second_offset = shared_memory_manager.write_payload(local_node_identifier, 2, payload_data.data(), payload_data.size(), target_peers);
    ASSERT_TRUE(second_offset.has_value());

    shared_memory_manager.rollback_payload(local_node_identifier, 2);

    auto const third_offset = shared_memory_manager.write_payload(local_node_identifier, 3, payload_data.data(), payload_data.size(), target_peers);
    ASSERT_TRUE(third_offset.has_value());
    EXPECT_EQ(third_offset.value(), second_offset.value());

    shared_memory_manager.rollback_payload(local_node_identifier, 1);
    shared_memory_manager.rollback_payload(local_node_identifier, 3);
}

TEST(MeshRoutingSuite, DropTable_And_DeduplicationCache_ConcurrentThreadSafety)
{
    SequenceCacheTable drop_table(500);
    SequenceCacheTable deduplication_cache(500);
    NodeIdentifier const test_node_identifier = generate_random_universally_unique_identifier();
    std::atomic<bool> stop_flag{false};

    std::thread writer_thread(
        [&drop_table, &deduplication_cache, &test_node_identifier]()
        {
            for (uint64_t sequence_index = 1; sequence_index <= 1000; ++sequence_index)
            {
                drop_table.insert(test_node_identifier, sequence_index);
                deduplication_cache.contains_or_insert(test_node_identifier, sequence_index, 0);
            }
        });

    std::thread reader_thread(
        [&drop_table, &deduplication_cache, &test_node_identifier, &stop_flag]()
        {
            for (std::size_t iteration_index = 0; (iteration_index < 1000) && !stop_flag.load(); ++iteration_index)
            {
                uint64_t const query_sequence = (static_cast<uint64_t>((iteration_index % 1000)) + 1);
                (void)drop_table.contains(test_node_identifier, query_sequence);
                (void)deduplication_cache.contains_or_insert(test_node_identifier, query_sequence, 0);
                (void)drop_table.size();
                (void)deduplication_cache.size();
            }
        });

    writer_thread.join();
    stop_flag.store(true);
    reader_thread.join();

    EXPECT_GT(drop_table.size(), 0u);
    EXPECT_GT(deduplication_cache.size(), 0u);
}

TEST(MeshRoutingSuite, SharedMemoryManager_UnalignedMemoryChecksumSafety)
{
    std::vector<uint8_t> aligned_buffer(64, 0xAB);
    for (std::size_t byte_index = 0; byte_index < aligned_buffer.size(); ++byte_index)
        aligned_buffer[byte_index] = static_cast<uint8_t>((byte_index & 0xFF));

    uint64_t const aligned_checksum = SharedMemoryManager::compute_checksum(aligned_buffer.data(), 32);

    std::vector<uint8_t> unaligned_carrier(65, 0x00);
    uint8_t *unaligned_pointer = (unaligned_carrier.data() + 1);
    std::memcpy(unaligned_pointer, aligned_buffer.data(), 32);

    uint64_t const unaligned_checksum = SharedMemoryManager::compute_checksum(unaligned_pointer, 32);

    EXPECT_EQ(aligned_checksum, unaligned_checksum);

    // Null data pointer or zero length returns seed without crashing
    EXPECT_EQ(SharedMemoryManager::compute_checksum(nullptr, 32), SharedMemoryManager::SHARED_MEMORY_CHECKSUM_SEED);
    EXPECT_EQ(SharedMemoryManager::compute_checksum(aligned_buffer.data(), 0), SharedMemoryManager::SHARED_MEMORY_CHECKSUM_SEED);
    EXPECT_EQ(SharedMemoryManager::compute_checksum(nullptr, 0), SharedMemoryManager::SHARED_MEMORY_CHECKSUM_SEED);

    // copy_and_compute_checksum with null pointers or zero length returns seed without crashing
    std::vector<uint8_t> destination_buffer(32, 0x00);
    EXPECT_EQ(SharedMemoryManager::copy_and_compute_checksum(nullptr, aligned_buffer.data(), 32), SharedMemoryManager::SHARED_MEMORY_CHECKSUM_SEED);
    EXPECT_EQ(SharedMemoryManager::copy_and_compute_checksum(destination_buffer.data(), nullptr, 32), SharedMemoryManager::SHARED_MEMORY_CHECKSUM_SEED);
    EXPECT_EQ(SharedMemoryManager::copy_and_compute_checksum(destination_buffer.data(), aligned_buffer.data(), 0), SharedMemoryManager::SHARED_MEMORY_CHECKSUM_SEED);
}

TEST(MeshRoutingSuite, CommunicationManager_SessionMutexSynchronization)
{
    auto configuration = create_test_configuration("test72.yaml", 21072);
    TestCommunicationManager manager(configuration);

    {
        std::lock_guard<std::recursive_mutex> session_lock(manager.session_mutex());
        EXPECT_EQ(manager.peer_sessions().size(), 0u);
    }
}

TEST(MeshRoutingSuite, CommunicationManager_InjectTestChunkInvalidIdentifierSizeRejection)
{
    auto configuration = create_test_configuration("test73.yaml", 21073);
    TestCommunicationManager manager(configuration);

    NodeIdentifier valid_source_identifier{};
    valid_source_identifier.fill(0x42);
    std::vector<uint8_t> const payload_data = {0xAA, 0xBB};

    bool const rejected = manager.inject_test_chunk(valid_source_identifier, 1, 0, 0, payload_data, "test/topic", ReliabilityMode::RELIABLE);
    EXPECT_FALSE(rejected);

    bool const accepted = manager.inject_test_chunk(valid_source_identifier, 1, 0, 1, payload_data, "test/topic", ReliabilityMode::RELIABLE);
    EXPECT_TRUE(accepted);
}

TEST(MeshRoutingSuite, PeerSession_ReliableFramePurgesStagnantUnreliable)
{
    PeerSession peer_session(nullptr, "127.0.0.1:9001", true, 1);
    auto const baseline_time = std::chrono::steady_clock::now();

    auto unreliable_descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 0, 1, ReliabilityMode::UNRELIABLE, baseline_time, true, "test/unreliable", test_node_identifier);

    // Enqueue unreliable chunk to saturate queue (capacity = 1)
    EXPECT_TRUE(peer_session.enqueue_chunk(unreliable_descriptor, true, 100, baseline_time));
    EXPECT_EQ(peer_session.pending_count(), 1u);

    // Advance simulated time past 100 ms stagnation threshold
    auto const advanced_time = (baseline_time + std::chrono::milliseconds(250));

    auto reliable_descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 20, 0, 1, ReliabilityMode::RELIABLE, advanced_time, true, "test/reliable", test_node_identifier);

    // Enqueuing reliable chunk must purge stagnant unreliable frame and be accepted
    EXPECT_TRUE(peer_session.enqueue_chunk(reliable_descriptor, true, 100, advanced_time));
    EXPECT_EQ(peer_session.pending_count(), 1u);
    EXPECT_EQ(peer_session.peek_next_chunk()->sequence_number(), 20u);
    EXPECT_EQ(peer_session.peek_next_chunk()->reliability_mode(), ReliabilityMode::RELIABLE);
}

TEST(MeshRoutingSuite, MemoryArena_ThreadSafeSaturationRatioAndAtomicHeapFallback)
{
    std::size_t constexpr arena_size_bytes = (65536 * 4);
    std::size_t constexpr buffer_size_bytes = 65536;
    std::size_t constexpr maximum_heap_overflow_bytes = (65536 * 2);

    MemoryArena memory_arena(arena_size_bytes, buffer_size_bytes, maximum_heap_overflow_bytes);

    EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 0.0);

    std::vector<SlotDescriptor> slots;
    for (std::size_t slot_index = 0; slot_index < memory_arena.total_slots(); ++slot_index)
    {
        slots.push_back(memory_arena.acquire_slot(100));
        EXPECT_TRUE(slots.back().is_valid());
    }

    EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 1.0);

    // Acquire heap fallback slot within allowable limit
    auto heap_slot = memory_arena.acquire_slot(100);
    EXPECT_TRUE(heap_slot.is_valid());
    EXPECT_TRUE(heap_slot.is_heap_fallback());
    EXPECT_GT(memory_arena.saturation_ratio(), 1.0);

    // Release heap slot and arena slots
    heap_slot = SlotDescriptor{};
    slots.clear();

    memory_arena.drain_deferred_reclamation_queue();
    EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 0.0);
}

TEST(MeshRoutingSuite, SharedMemoryManagerZeroLengthPayloadSupport)
{
    NodeIdentifier const local_node_identifier = test_node_identifier;
    std::size_t constexpr shm_capacity = 65536;
    SharedMemoryManager shared_memory_manager(local_node_identifier, shm_capacity);
    ASSERT_TRUE(shared_memory_manager.is_valid());

    uint64_t const sequence_number = 101;
    std::vector<NodeIdentifier> target_peers = {local_node_identifier};

    auto optional_offset = shared_memory_manager.write_payload(local_node_identifier, sequence_number, nullptr, 0, target_peers);
    ASSERT_TRUE(optional_offset.has_value());

    auto payload_reference = shared_memory_manager.acquire_payload_reference(local_node_identifier, sequence_number, optional_offset.value(), 0);
    EXPECT_NE(payload_reference, nullptr);
}

TEST(MeshRoutingSuite, InboundQueueContinuousDrainWithoutInterveningProcess)
{
    auto configuration = create_test_configuration("test77.yaml", 21077);
    TestCommunicationManager communication_manager(configuration);

    NodeIdentifier const source_node_identifier = test_node_identifier;
    std::vector<uint8_t> payload_one = {10, 20};
    std::vector<uint8_t> payload_two = {30, 40};
    std::vector<uint8_t> payload_three = {50, 60};

    EXPECT_TRUE(communication_manager.inject_test_chunk(source_node_identifier, 1, 0, 1, payload_one, "queue/one", ReliabilityMode::RELIABLE));
    EXPECT_TRUE(communication_manager.inject_test_chunk(source_node_identifier, 2, 0, 1, payload_two, "queue/two", ReliabilityMode::RELIABLE));
    EXPECT_TRUE(communication_manager.inject_test_chunk(source_node_identifier, 3, 0, 1, payload_three, "queue/three", ReliabilityMode::RELIABLE));

    auto received_one = communication_manager.pop_message();
    ASSERT_TRUE(received_one.has_value());
    EXPECT_EQ(received_one->subject, "queue/one");

    auto received_two = communication_manager.pop_message();
    ASSERT_TRUE(received_two.has_value());
    EXPECT_EQ(received_two->subject, "queue/two");

    auto received_three = communication_manager.pop_message();
    ASSERT_TRUE(received_three.has_value());
    EXPECT_EQ(received_three->subject, "queue/three");

    auto received_empty = communication_manager.pop_message();
    EXPECT_FALSE(received_empty.has_value());
}

TEST(MeshRoutingSuite, VarintCodecTenthByteOverflowValidation)
{
    // Maximum 64-bit integer must decode successfully
    std::array<uint8_t, 10> const maximum_uint64_varint = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01};
    uint64_t decoded_value = 0;
    std::size_t bytes_consumed = 0;
    EXPECT_EQ(variable_length_integer_codec::decode_uint64(maximum_uint64_varint.data(), maximum_uint64_varint.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::SUCCESS);
    EXPECT_EQ(decoded_value, UINT64_MAX);
    EXPECT_EQ(bytes_consumed, 10u);

    // Tenth byte with continuation bit set must return OVERFLOW_ERROR
    std::vector<uint8_t> continuation_corrupted(10, 0xFF);
    EXPECT_EQ(variable_length_integer_codec::decode_uint64(continuation_corrupted.data(), continuation_corrupted.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);

    // Tenth byte with high data bits (> 1) set must return OVERFLOW_ERROR
    std::vector<uint8_t> overflow_corrupted(10, 0xFF);
    overflow_corrupted[9] = 0x02; // Bit 1 set, which represents bit 64 (overflow)
    EXPECT_EQ(variable_length_integer_codec::decode_uint64(overflow_corrupted.data(), overflow_corrupted.size(), decoded_value, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);
}

TEST(MeshRoutingSuite, MemoryArenaAccurateStatsWithDeferredReclamation)
{
    std::size_t constexpr arena_size_bytes = (65536 * 4);
    std::size_t constexpr buffer_size_bytes = 65536;
    std::size_t constexpr maximum_heap_overflow_bytes = (65536 * 2);

    MemoryArena memory_arena(arena_size_bytes, buffer_size_bytes, maximum_heap_overflow_bytes);

    // Allocate all slots on reactor thread
    std::vector<SlotDescriptor> slots;
    for (std::size_t slot_index = 0; slot_index < memory_arena.total_slots(); ++slot_index)
        slots.push_back(memory_arena.acquire_slot(100));

    EXPECT_EQ(memory_arena.available_slots(), 0u);
    EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 1.0);

    // Return slots from a worker thread into the deferred reclamation queue
    std::thread worker_thread(
        [&slots]()
        {
            slots.clear();
        });
    worker_thread.join();

    // available_slots() and saturation_ratio() must drain deferred reclamation and report accurate state
    EXPECT_EQ(memory_arena.available_slots(), memory_arena.total_slots());
    EXPECT_DOUBLE_EQ(memory_arena.saturation_ratio(), 0.0);
}

TEST(MeshRoutingSuite, ConfigurationRejectsDirectoryPath)
{
    // Passing a directory path instead of a regular YAML file must throw std::runtime_error
    std::filesystem::path const directory_path = std::filesystem::current_path();
    EXPECT_THROW({ Configuration configuration(directory_path); }, std::runtime_error);
}

TEST(MeshRoutingSuite, EmptySourceIdentifierVectorSafeHandling)
{
    NodeIdentifier const empty_source_identifier{};

    // SequenceCacheTable must safely handle zero-initialized source identifier
    SequenceCacheTable deduplication_cache(16);
    EXPECT_FALSE(deduplication_cache.contains_or_insert(empty_source_identifier, 10, 0));
    EXPECT_TRUE(deduplication_cache.contains_or_insert(empty_source_identifier, 10, 0));

    // SequenceCacheTable drop instance must safely handle zero-initialized source identifier
    SequenceCacheTable drop_table(16);
    EXPECT_FALSE(drop_table.contains(empty_source_identifier, 20));
    drop_table.insert(empty_source_identifier, 20);
    EXPECT_TRUE(drop_table.contains(empty_source_identifier, 20));

    // InlineNodeIdentifier must safely construct and compare identifiers
    InlineNodeIdentifier const reassembly_identifier_one(empty_source_identifier);
    InlineNodeIdentifier const reassembly_identifier_two(empty_source_identifier);
    EXPECT_TRUE((reassembly_identifier_one == reassembly_identifier_two));
}

TEST(MeshRoutingSuite, ReassemblyContextDuplicateChunkZeroAndNullPayload)
{
    MemoryArena test_arena((64 * 1024 * 1024), 4096, (128 * 1024 * 1024));
    ReassemblyChunkPool chunk_pool(test_arena, 4096);
    ReassemblyContext reassembly_context(&chunk_pool, 100, 2, ReliabilityMode::RELIABLE, nullptr, 16);

    // Reject chunk with positive payload size but null pointer
    EXPECT_FALSE(reassembly_context.add_chunk(0, nullptr, 50, "test/subject", 12345));

    // Valid chunk zero
    std::vector<uint8_t> valid_payload = {1, 2, 3, 4};
    EXPECT_TRUE(reassembly_context.add_chunk(0, valid_payload.data(), valid_payload.size(), "test/subject", 12345));
    EXPECT_TRUE(reassembly_context.has_chunk_zero());
    EXPECT_EQ(reassembly_context.subject(), "test/subject");

    // Duplicate chunk zero with different or invalid subject must be ignored without corrupting context
    EXPECT_TRUE(reassembly_context.add_chunk(0, valid_payload.data(), valid_payload.size(), "", 99999));
    EXPECT_EQ(reassembly_context.subject(), "test/subject");

    // Add chunk one to complete reassembly
    EXPECT_TRUE(reassembly_context.add_chunk(1, valid_payload.data(), valid_payload.size(), std::nullopt, 12345));
    EXPECT_TRUE(reassembly_context.is_complete());

    // Context pool move operations
    ReassemblyContextPool context_pool_source(test_arena, 10);
    EXPECT_EQ(context_pool_source.capacity(), 10u);
    ReassemblyContextPool context_pool_target = std::move(context_pool_source);
    EXPECT_EQ(context_pool_target.capacity(), 10u);
    EXPECT_EQ(context_pool_source.capacity(), 0u);
}

TEST(MeshRoutingSuite, MessageSlicerAllocatesWithPrePadding)
{
    std::size_t constexpr slot_size_bytes = 2048;
    MemoryArena memory_arena((slot_size_bytes * 4), slot_size_bytes, (slot_size_bytes * 2));

    std::vector<uint8_t> const large_payload(1000, 0xAB);
    auto descriptors = message_slicer::slice(memory_arena, test_node_identifier, "slicer/prepadding/test", large_payload.data(), large_payload.size(), ReliabilityMode::RELIABLE, 1, std::chrono::steady_clock::now(), nullptr);

    ASSERT_FALSE(descriptors.empty());
    for (auto const &descriptor : descriptors)
    {
        ASSERT_TRUE((descriptor != nullptr));
        // Wire pointer starts after LWS_PRE padding (16 bytes)
        EXPECT_EQ((descriptor->wire_pointer() - descriptor->buffer_pointer()), 16);
        EXPECT_GT(descriptor->wire_length(), 0u);
    }
}

TEST(MeshRoutingSuite, TransportLayerSecurityCertificate_CustomParametersAndSafeAccessors)
{
    // Custom hostname and validity constructor
    std::string const custom_hostname = "mesh.custom-domain.local";
    std::chrono::seconds const custom_validity(3600);
    TransportLayerSecurityCertificate custom_certificate(custom_hostname, custom_validity);

    EXPECT_EQ(custom_certificate.hostname(), custom_hostname);
    EXPECT_FALSE(custom_certificate.certificate_pem().empty());
    EXPECT_FALSE(custom_certificate.private_key_pem().empty());

    // Safe accessors on moved-from instance
    TransportLayerSecurityCertificate moved_certificate = std::move(custom_certificate);
    EXPECT_FALSE(moved_certificate.certificate_pem().empty());
    EXPECT_FALSE(moved_certificate.private_key_pem().empty());
    EXPECT_TRUE(custom_certificate.certificate_pem().empty());
    EXPECT_TRUE(custom_certificate.private_key_pem().empty());

    // Rotation after validity duration expires
    auto const future_time = (std::chrono::steady_clock::now() + std::chrono::seconds(7200));
    EXPECT_TRUE(moved_certificate.needs_rotation(future_time));
    EXPECT_TRUE(moved_certificate.rotate(future_time));
    EXPECT_FALSE(moved_certificate.needs_rotation(future_time));
}

TEST(MeshRoutingSuite, CircularFifoQueue_CapacityOverflowAndMovedFromRecovery)
{
    CircularFifoQueue<uint32_t> initial_queue(4);
    initial_queue.push_back(100);
    initial_queue.push_back(200);
    EXPECT_EQ(initial_queue.size(), 2u);

    // Move construction clears source capacity safely
    CircularFifoQueue<uint32_t> moved_queue = std::move(initial_queue);
    EXPECT_EQ(moved_queue.size(), 2u);
    EXPECT_EQ(initial_queue.size(), 0u);
    EXPECT_EQ(initial_queue.capacity(), 0u);

    // Pushing to moved-from queue recovers gracefully via grow_capacity
    initial_queue.push_back(300);
    EXPECT_EQ(initial_queue.size(), 1u);
    EXPECT_EQ(initial_queue.pop_front(), 300u);
    EXPECT_TRUE(initial_queue.empty());
}

TEST(MeshRoutingSuite, RejectDataFrameBeforeHandshakeCompleted)
{
    auto configuration = create_test_configuration("test86.yaml", 21086);
    TestCommunicationManager manager(configuration);

    auto mock_websocket_instance = reinterpret_cast<struct lws *>(0x5086);
    PeerSession *peer_session = manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:10086", false);
    ASSERT_TRUE((peer_session != nullptr));

    // Explicitly unmark handshake completion to simulate unverified peer
    peer_session->set_handshake_completed(false);

    NodeIdentifier const remote_node_identifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 6};
    peer_session->set_remote_identifier(remote_node_identifier);

    // Construct valid Protobuf data frame
    proto::MeshFrame mesh_frame;
    mesh_frame.set_source_universally_unique_identifier(remote_node_identifier.data(), remote_node_identifier.size());
    mesh_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *data_frame = mesh_frame.mutable_data();
    data_frame->set_sequence_number(1);
    data_frame->set_chunk_index(0);
    data_frame->set_total_chunks(1);
    data_frame->set_subject("test/unhandshaked");
    data_frame->set_payload("test payload content");

    std::string const serialized_frame = mesh_frame.SerializeAsString();
    std::vector<uint8_t> wire_data((10 + serialized_frame.size()));
    std::size_t const varint_size = variable_length_integer_codec::encode_uint32(wire_data.data(), static_cast<uint32_t>(serialized_frame.size()));
    std::memcpy((wire_data.data() + varint_size), serialized_frame.data(), serialized_frame.size());
    std::size_t const total_length = (varint_size + serialized_frame.size());

    // Expect rejection because handshake has not completed
    bool const session_alive = manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(serialized_frame.data()), serialized_frame.size(), wire_data.data(), total_length, varint_size);

    EXPECT_FALSE(session_alive);

    // Sequence must not be in reassembly manager or staged
    EXPECT_FALSE(manager.reassembly_manager().has_context(remote_node_identifier, 1));
}

TEST(ConfigurationSuite, ConfigurationHandshakeTimeoutValidation)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);

    // Test default handshake timeout
    {
        std::filesystem::path const default_configuration_path = (temporary_directory / "test87_default.yaml");
        std::ofstream configuration_file(default_configuration_path);
        configuration_file << "listen_port: 21087\n";
        configuration_file.close();

        Configuration const configuration(default_configuration_path);
        EXPECT_EQ(configuration.handshake_timeout_seconds(), 10u);
    }

    // Test custom handshake timeout
    {
        std::filesystem::path const custom_configuration_path = (temporary_directory / "test87_custom.yaml");
        std::ofstream configuration_file(custom_configuration_path);
        configuration_file << "listen_port: 21088\n";
        configuration_file << "handshake_timeout_seconds: 25\n";
        configuration_file.close();

        Configuration const configuration(custom_configuration_path);
        EXPECT_EQ(configuration.handshake_timeout_seconds(), 25u);
    }

    // Test invalid zero handshake timeout
    {
        std::filesystem::path const zero_configuration_path = (temporary_directory / "test87_zero.yaml");
        std::ofstream configuration_file(zero_configuration_path);
        configuration_file << "listen_port: 21089\n";
        configuration_file << "handshake_timeout_seconds: 0\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration const configuration(zero_configuration_path); }, std::invalid_argument);
    }
}

TEST(MeshRoutingSuite, RejectMalformedFrameTerminatesConnection)
{
    auto configuration = create_test_configuration("test88.yaml", 21088);
    TestCommunicationManager communication_manager(configuration);

    auto *mock_websocket_instance = reinterpret_cast<struct lws *>(0x8800);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21088", false);
    ASSERT_TRUE((peer_session != nullptr));

    // Malformed data that cannot parse into MeshFrame protobuf
    std::vector<uint8_t> const malformed_payload = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

    bool const session_alive = communication_manager.process_incoming_frame(mock_websocket_instance, peer_session, malformed_payload.data(), malformed_payload.size(), malformed_payload.data(), malformed_payload.size(), 0);

    EXPECT_FALSE(session_alive);
}

TEST(MeshRoutingSuite, HandleIncomingPayloadOversizedFrameRejectionAndSessionPurge)
{
    auto configuration = create_test_configuration("test89.yaml", 21089);
    TestCommunicationManager communication_manager(configuration);

    auto *mock_websocket_instance = reinterpret_cast<struct lws *>(0x8900);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21089", false);
    ASSERT_TRUE((peer_session != nullptr));

    // Encode an oversized frame length varint prefix (70 MB exceeds the 64 MB MAXIMUM_FRAME_BYTES limit)
    uint64_t const huge_frame_length = (70ULL * 1024ULL * 1024ULL);
    std::vector<uint8_t> payload_data(16);
    std::size_t const encoded_bytes = variable_length_integer_codec::encode_uint32(payload_data.data(), static_cast<uint32_t>(huge_frame_length));

    communication_manager.handle_incoming_payload(mock_websocket_instance, payload_data.data(), encoded_bytes);

    // Verify that the violating session was terminated and purged from peer sessions
    auto const &sessions = communication_manager.peer_sessions();
    EXPECT_TRUE((sessions.find(mock_websocket_instance) == sessions.end()));
}

TEST(MeshRoutingSuite, PeerSessionReliableSequenceDropProtection)
{
    // PeerSession with capacity of 2
    PeerSession peer_session(nullptr, "127.0.0.1:9002", true, 2);
    auto const current_timestamp = std::chrono::steady_clock::now();

    // Sequence 10: multi-chunk reliable message (3 chunks: 0, 1, 2)
    auto chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 0, 3, ReliabilityMode::RELIABLE, current_timestamp, true, "test/reliable", test_node_identifier);

    auto chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 1, 3, ReliabilityMode::RELIABLE, current_timestamp, true, "test/reliable", test_node_identifier);

    auto chunk_two = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 2, 3, ReliabilityMode::RELIABLE, current_timestamp, true, "test/reliable", test_node_identifier);

    // Enqueue chunk 0 and 1 -> queue becomes full (size = 2)
    EXPECT_TRUE(peer_session.enqueue_chunk(chunk_zero, false, 100, current_timestamp));
    EXPECT_TRUE(peer_session.enqueue_chunk(chunk_one, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 2u);

    // Enqueue chunk 2 (terminal chunk) -> queue is saturated!
    // Because this sequence cannot be fully admitted, all previously admitted chunks for sequence 10
    // must be purged from queue to prevent truncated stream transmission.
    EXPECT_FALSE(peer_session.enqueue_chunk(chunk_two, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 0u);

    // Any attempt to enqueue continuation chunks for sequence 10 is rejected
    EXPECT_FALSE(peer_session.enqueue_chunk(chunk_one, false, 100, current_timestamp));
}

TEST(MeshRoutingSuite, PeerSessionActiveStreamSequenceBinding)
{
    PeerSession peer_session(nullptr, "127.0.0.1:9003", true, 5);
    EXPECT_EQ(peer_session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(peer_session.active_stream_sequence_number(), 0u);

    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x1234);
    peer_session.attach_active_stream(dummy_stream_pointer, 42u, test_node_identifier);
    EXPECT_EQ(peer_session.active_stream_websocket_instance(), dummy_stream_pointer);
    EXPECT_EQ(peer_session.active_stream_sequence_number(), 42u);

    // Clearing active stream resets sequence number to 0
    peer_session.clear_active_stream();
    EXPECT_EQ(peer_session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(peer_session.active_stream_sequence_number(), 0u);

    // Resetting via nullify_stream_references also resets sequence number
    peer_session.attach_active_stream(dummy_stream_pointer, 99u, test_node_identifier);
    peer_session.nullify_stream_references(dummy_stream_pointer);
    EXPECT_EQ(peer_session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(peer_session.active_stream_sequence_number(), 0u);
}

TEST(MeshRoutingSuite, CommunicationManagerOutboundQueuePreCheckPreventsOrphanChunks)
{
    // Create configuration with outbound queue depth limited to 2
    auto configuration_path = create_test_configuration("test92.yaml", 21092, 64, 65536, 128, 2);
    TestCommunicationManager communication_manager(configuration_path);

    auto *mock_websocket_instance = reinterpret_cast<struct lws *>(0x9200);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21092", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    // Broadcast a 500 KB message that will be sliced into more than 2 chunks
    std::vector<uint8_t> large_payload((500 * 1024), 0xAB);
    bool const broadcast_result = communication_manager.broadcast("test/large", large_payload.data(), large_payload.size(), ReliabilityMode::RELIABLE);

    // Outbound queue capacity is 2, while sliced chunks > 2.
    // broadcast() must return false and NOT push any partial chunks to the queue!
    EXPECT_FALSE(broadcast_result);
    EXPECT_EQ(communication_manager.outbound_queue().size(), 0u);
}

/**
 * @brief Test that consumer backpressure during drain preserves assembled messages without data loss.
 */
TEST(MeshRoutingSuite, ReassemblyManagerDrainBackpressurePreservesMessage)
{
    MemoryArena memory_arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    ReassemblyManager reassembly_manager(memory_arena, 64, 50, 30000);

    std::vector<uint8_t> const payload = {10, 20, 30, 40, 50};
    bool accepted = false;

    // Send complete single-chunk message with can_accept_completed = false to leave in reassembly map
    auto initial_message = reassembly_manager.process_chunk(test_node_identifier, 1001, 0, 1, payload.data(), payload.size(), "test/backpressure", ReliabilityMode::RELIABLE, 12345, nullptr, accepted, std::chrono::steady_clock::now(), false);

    EXPECT_TRUE(accepted);
    EXPECT_FALSE(initial_message.has_value());
    EXPECT_TRUE(reassembly_manager.has_pending_assemblies());

    // First drain attempt: consumer moves payload and modifies subject, then returns false
    std::size_t rejected_count = 0;
    reassembly_manager.drain_completed_assemblies(
        [&rejected_count](Message &&rejected_message) -> bool
        {
            auto moved_payload = std::move(rejected_message.payload);
            rejected_message.subject.clear();
            ++rejected_count;
            return false;
        },
        16);

    EXPECT_EQ(rejected_count, 1u);
    EXPECT_TRUE(reassembly_manager.has_pending_assemblies());

    // Second drain attempt: pending drained message branch also moves and returns false
    reassembly_manager.drain_completed_assemblies(
        [&rejected_count](Message &&rejected_message) -> bool
        {
            auto moved_payload = std::move(rejected_message.payload);
            rejected_message.subject.clear();
            ++rejected_count;
            return false;
        },
        16);

    EXPECT_EQ(rejected_count, 2u);
    EXPECT_TRUE(reassembly_manager.has_pending_assemblies());

    // Third drain attempt: consumer accepts the preserved message
    std::vector<Message> delivered_messages;
    reassembly_manager.drain_completed_assemblies(
        [&delivered_messages](Message &&message) -> bool
        {
            delivered_messages.push_back(std::move(message));
            return true;
        },
        16);

    ASSERT_EQ(delivered_messages.size(), 1u);
    EXPECT_EQ(delivered_messages[0].subject, "test/backpressure");
    EXPECT_EQ(delivered_messages[0].payload_size, payload.size());
    ASSERT_NE(delivered_messages[0].payload, nullptr);
    EXPECT_EQ(std::memcmp(delivered_messages[0].payload.get(), payload.data(), payload.size()), 0);
    EXPECT_EQ(delivered_messages[0].source_node_identifier, test_node_identifier);
    EXPECT_EQ(delivered_messages[0].timestamp_milliseconds, 12345);
    EXPECT_FALSE(reassembly_manager.has_pending_assemblies());
}

TEST(MeshRoutingSuite, MessageDescriptorAdvanceWire)
{
    std::size_t constexpr slot_size_bytes = 2048;
    MemoryArena memory_arena((slot_size_bytes * 4), slot_size_bytes, (slot_size_bytes * 2));

    std::vector<uint8_t> const payload(256, 0xEE);
    auto descriptors = message_slicer::slice(memory_arena, test_node_identifier, "slicer/advance_wire", payload.data(), payload.size(), ReliabilityMode::RELIABLE, 1, std::chrono::steady_clock::now(), nullptr);

    ASSERT_FALSE(descriptors.empty());
    auto const &descriptor = descriptors.front();
    ASSERT_TRUE((descriptor != nullptr));

    uint8_t *initial_wire_pointer = descriptor->wire_pointer();
    std::size_t const initial_wire_length = descriptor->wire_length();
    ASSERT_GT(initial_wire_length, 20u);

    PeerSession peer_session(nullptr, "127.0.0.1:9095", true, 10);
    peer_session.bind_active_chunk(descriptor.get());

    // Advance per-peer partial write offset by 10 bytes while descriptor remains immutable
    std::size_t constexpr partial_write_bytes = 10;
    peer_session.advance_active_chunk_bytes_sent(partial_write_bytes);

    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), partial_write_bytes);
    EXPECT_EQ(descriptor->wire_length(), initial_wire_length);
    EXPECT_EQ(descriptor->wire_pointer(), initial_wire_pointer);

    // Advance remainder of the wire length and reset cursor
    peer_session.advance_active_chunk_bytes_sent((initial_wire_length - partial_write_bytes));
    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), initial_wire_length);

    // Overflow protection verification: adding maximum size saturates without wraparound
    peer_session.advance_active_chunk_bytes_sent(std::numeric_limits<std::size_t>::max());
    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), std::numeric_limits<std::size_t>::max());

    peer_session.reset_active_chunk_bytes_sent();
    EXPECT_EQ(peer_session.active_chunk_bytes_sent(), 0u);
}

TEST(MeshRoutingSuite, MessageSlicerNullPayloadWithNonZeroSizeRejection)
{
    std::size_t constexpr slot_size_bytes = 2048;
    MemoryArena memory_arena((slot_size_bytes * 4), slot_size_bytes, (slot_size_bytes * 2));

    // Null payload with non-zero size must immediately reject and return empty vector
    auto descriptors = message_slicer::slice(memory_arena, test_node_identifier, "slicer/null_payload", nullptr, 128, ReliabilityMode::RELIABLE, 1, std::chrono::steady_clock::now(), nullptr);

    EXPECT_TRUE(descriptors.empty());

    // Null payload with zero size is valid for zero-length messages
    auto zero_size_descriptors = message_slicer::slice(memory_arena, test_node_identifier, "slicer/zero_payload", nullptr, 0, ReliabilityMode::RELIABLE, 2, std::chrono::steady_clock::now(), nullptr);

    ASSERT_EQ(zero_size_descriptors.size(), 1u);
    EXPECT_TRUE((zero_size_descriptors[0] != nullptr));
}

TEST(MeshRoutingSuite, PeerSessionInterleavedSequencePeekAndPop)
{
    PeerSession peer_session(nullptr, "127.0.0.1:9095", true, 10);
    auto const current_timestamp = std::chrono::steady_clock::now();

    // Sequence 10: chunk 1
    auto sequence_ten_chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 10, 1, 2, ReliabilityMode::RELIABLE, current_timestamp, true, "test/ten", test_node_identifier);

    // Sequence 20: chunk 0
    auto sequence_twenty_chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 20, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/twenty", test_node_identifier);

    // Enqueue in interleaved order: seq 20 chunk 0 first, then seq 10 chunk 1
    EXPECT_TRUE(peer_session.enqueue_chunk(sequence_twenty_chunk_zero, false, 100, current_timestamp));
    EXPECT_TRUE(peer_session.enqueue_chunk(sequence_ten_chunk_one, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 2u);

    // Normal FIFO peek returns sequence 20 at head
    EXPECT_EQ(peer_session.peek_next_chunk()->sequence_number(), 20u);

    // Sequence-aware peek retrieves sequence 10 chunk sitting behind sequence 20
    auto found_chunk = peer_session.peek_chunk_for_sequence(10, test_node_identifier);
    ASSERT_TRUE((found_chunk != nullptr));
    EXPECT_EQ(found_chunk->sequence_number(), 10u);
    EXPECT_EQ(found_chunk->chunk_index(), 1u);

    // Pop sequence 10 chunk
    auto popped_chunk = peer_session.pop_chunk_for_sequence(10, test_node_identifier);
    ASSERT_TRUE((popped_chunk != nullptr));
    EXPECT_EQ(popped_chunk->sequence_number(), 10u);
    EXPECT_EQ(peer_session.pending_count(), 1u);

    // Head of queue remains sequence 20
    EXPECT_EQ(peer_session.peek_next_chunk()->sequence_number(), 20u);
}

TEST(MeshRoutingSuite, PeerSessionNullifyStreamReferencesPurgesOrphanContinuationChunks)
{
    PeerSession peer_session(nullptr, "127.0.0.1:9096", true, 10);
    auto const current_timestamp = std::chrono::steady_clock::now();
    auto *dummy_stream_pointer = reinterpret_cast<struct lws *>(0x9600);

    peer_session.attach_active_stream(dummy_stream_pointer, 55u, test_node_identifier);

    // Enqueue continuation chunk 1 for sequence 55, and chunk 0 for unrelated sequence 77
    auto sequence_fifty_five_chunk_one = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 55, 1, 2, ReliabilityMode::RELIABLE, current_timestamp, true, "test/fifty_five", test_node_identifier);

    auto sequence_seventy_seven_chunk_zero = std::make_shared<MessageDescriptor>(SlotDescriptor{}, nullptr, 0, 10, 1, 9, 77, 0, 1, ReliabilityMode::RELIABLE, current_timestamp, true, "test/seventy_seven", test_node_identifier);

    EXPECT_TRUE(peer_session.enqueue_chunk(sequence_fifty_five_chunk_one, false, 100, current_timestamp));
    EXPECT_TRUE(peer_session.enqueue_chunk(sequence_seventy_seven_chunk_zero, false, 100, current_timestamp));
    EXPECT_EQ(peer_session.pending_count(), 2u);

    // Destroy active stream prematurely
    peer_session.nullify_stream_references(dummy_stream_pointer);
    EXPECT_EQ(peer_session.active_stream_websocket_instance(), nullptr);
    EXPECT_EQ(peer_session.active_stream_sequence_number(), 0u);

    // Remaining continuation chunk for aborted sequence 55 must be purged from queue
    EXPECT_EQ(peer_session.pending_count(), 1u);
    EXPECT_EQ(peer_session.peek_next_chunk()->sequence_number(), 77u);

    // Any late-arriving chunk for sequence 55 must be rejected
    EXPECT_FALSE(peer_session.enqueue_chunk(sequence_fifty_five_chunk_one, false, 100, current_timestamp));
}

TEST(MeshRoutingSuite, CommunicationManagerConcurrentBroadcastMutexProtection)
{
    auto configuration_path = create_test_configuration("test97.yaml", 21097, 64, 65536, 128, 500);
    TestCommunicationManager communication_manager(configuration_path);

    auto *mock_websocket_instance = reinterpret_cast<struct lws *>(0x9700);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:21097", false);
    ASSERT_TRUE((peer_session != nullptr));
    peer_session->set_handshake_completed(true);

    std::vector<uint8_t> payload_one(1000, 0x11);
    std::vector<uint8_t> payload_two(1000, 0x22);

    std::atomic<bool> thread_one_result{false};
    std::atomic<bool> thread_two_result{false};

    std::thread worker_one(
        [&]()
        {
            thread_one_result.store(communication_manager.broadcast("test/concurrent_one", payload_one.data(), payload_one.size(), ReliabilityMode::RELIABLE));
        });

    std::thread worker_two(
        [&]()
        {
            thread_two_result.store(communication_manager.broadcast("test/concurrent_two", payload_two.data(), payload_two.size(), ReliabilityMode::RELIABLE));
        });

    worker_one.join();
    worker_two.join();

    EXPECT_TRUE(thread_one_result.load());
    EXPECT_TRUE(thread_two_result.load());
    EXPECT_GT(communication_manager.outbound_queue().size(), 0u);
}
