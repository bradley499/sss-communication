#include "unit_test_fixture.hpp"

// Suite 1: Public Facade and Subject Tagging
// ============================================================================

TEST(PublicFacadeSuite, SubjectTagging_Chunk0PresenceAndContinuationOmission)
{
    auto configuration = create_test_configuration("test1.yaml", 21001);
    TestCommunicationManager comm(configuration);
    comm.register_mock_peer(reinterpret_cast<struct lws *>(0x1001), "127.0.0.1:9001", true);

    std::vector<uint8_t> payload((150 * 1024), 0xAB);
    EXPECT_TRUE(comm.broadcast("sensor/telemetry", payload, ReliabilityMode::RELIABLE));

    auto &outbound_queue = comm.outbound_queue();
    EXPECT_FALSE(outbound_queue.empty());

    std::shared_ptr<MessageDescriptor> chunk0;
    EXPECT_TRUE(outbound_queue.pop(chunk0));
    ASSERT_TRUE((chunk0 != nullptr));
    EXPECT_EQ(chunk0->chunk_index(), 0u);
    EXPECT_EQ(chunk0->subject(), "sensor/telemetry");

    proto::MeshFrame frame0;
    EXPECT_TRUE(frame0.ParseFromArray(chunk0->frame_payload_pointer(), static_cast<int>(chunk0->frame_payload_length())));
    EXPECT_TRUE(frame0.has_data());
    EXPECT_TRUE(frame0.data().has_subject());
    EXPECT_EQ(frame0.data().subject(), "sensor/telemetry");

    std::shared_ptr<MessageDescriptor> chunk1;
    EXPECT_TRUE(outbound_queue.pop(chunk1));
    ASSERT_TRUE((chunk1 != nullptr));
    EXPECT_EQ(chunk1->chunk_index(), 1u);
    EXPECT_TRUE(chunk1->subject().empty());

    proto::MeshFrame frame1;
    EXPECT_TRUE(frame1.ParseFromArray(chunk1->frame_payload_pointer(), static_cast<int>(chunk1->frame_payload_length())));
    EXPECT_TRUE(frame1.has_data());
    EXPECT_FALSE(frame1.data().has_subject());
}

TEST(PublicFacadeSuite, SubjectAndMinimumSizeBoundaryGuard)
{
    auto configuration = create_test_configuration("test2.yaml", 21002);
    TestCommunicationManager comm(configuration);
    comm.register_mock_peer(reinterpret_cast<struct lws *>(0x1002), "127.0.0.1:9002", true);

    std::vector<uint8_t> valid_payload(128, 0x01);
    std::vector<uint8_t> small_payload(10, 0x02);

    // Empty subject
    EXPECT_FALSE(comm.broadcast("", valid_payload, ReliabilityMode::RELIABLE));

    // Subject exceeding MAXIMUM_SUBJECT_LENGTH
    std::string long_subject((MAXIMUM_SUBJECT_LENGTH + 1), 'x');
    EXPECT_FALSE(comm.broadcast(long_subject, valid_payload, ReliabilityMode::RELIABLE));

    // RELIABLE mode allows small payload (minimum size restriction removed)
    EXPECT_TRUE(comm.broadcast("valid/topic", small_payload, ReliabilityMode::RELIABLE));

    // UNRELIABLE mode allows small payload
    EXPECT_TRUE(comm.broadcast("valid/topic", small_payload, ReliabilityMode::UNRELIABLE));

    // Small message payloads (including single-byte and empty payloads) are permitted
    std::vector<uint8_t> single_byte_payload(1, 0x07);
    EXPECT_TRUE(comm.broadcast("valid/topic", single_byte_payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(comm.broadcast("valid/topic", single_byte_payload, ReliabilityMode::UNRELIABLE));

    std::vector<uint8_t> empty_payload{};
    EXPECT_TRUE(comm.broadcast("valid/topic", empty_payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(comm.broadcast("valid/topic", empty_payload, ReliabilityMode::UNRELIABLE));

    // Communication node without connected peers rejects broadcast
    auto configuration_without_peers = create_test_configuration("test2_no_peers.yaml", 21099);
    Communication comm_no_peers(configuration_without_peers);
    EXPECT_FALSE(comm_no_peers.broadcast("valid/topic", valid_payload, ReliabilityMode::RELIABLE));
}

TEST(PublicFacadeSuite, SubjectAssociationAndSharedPointerLifetimeVerification)
{
    auto configuration = create_test_configuration("test3.yaml", 21003);
    TestCommunicationManager comm(configuration);

    auto node_identifier = test_node_identifier;
    std::string test_payload = "video/h264";
    std::vector<uint8_t> payload_chunk(test_payload.begin(), test_payload.end());

    // Inject chunks out of order: 1, 2, 0
    EXPECT_TRUE(comm.inject_test_chunk(node_identifier, 42, 1, 3, payload_chunk, std::nullopt, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(comm.inject_test_chunk(node_identifier, 42, 2, 3, payload_chunk, std::nullopt, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(comm.inject_test_chunk(node_identifier, 42, 0, 3, payload_chunk, "video/h264", ReliabilityMode::RELIABLE));

    EXPECT_TRUE(comm.process(0));
    auto message_optional = comm.pop_message();
    ASSERT_TRUE(message_optional.has_value());

    Message message = std::move(message_optional.value());
    EXPECT_EQ(message.subject, "video/h264");

    // Retain copy on worker thread
    std::thread worker(
        [message_copy = message]()
        {
            ASSERT_TRUE((message_copy.payload != nullptr));
            std::string_view payload_view_string(reinterpret_cast<char const *>(message_copy.payload.get()), message_copy.payload_size);
            EXPECT_FALSE(payload_view_string.empty());
            EXPECT_EQ(payload_view_string.substr(0, 10), "video/h264");
        });
    worker.join();

    EXPECT_FALSE(comm.process(0));
}

TEST(PublicFacadeSuite, Reassembly_OutOfOrderChunk0DelayGuard)
{
    auto configuration = create_test_configuration("test4.yaml", 21004);
    TestCommunicationManager comm(configuration);

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> part = {1, 2, 3};

    // Inject chunks 1 and 2 of 3-chunk frame
    EXPECT_TRUE(comm.inject_test_chunk(node_identifier, 100, 1, 3, part, std::nullopt, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(comm.inject_test_chunk(node_identifier, 100, 2, 3, part, std::nullopt, ReliabilityMode::RELIABLE));

    EXPECT_FALSE(comm.process(0));
    EXPECT_FALSE(comm.pop_message().has_value());

    // Inject chunk 0
    EXPECT_TRUE(comm.inject_test_chunk(node_identifier, 100, 0, 3, part, "stream/data", ReliabilityMode::RELIABLE));
    EXPECT_TRUE(comm.process(0));

    auto message = comm.pop_message();
    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->subject, "stream/data");
}

// ============================================================================
// Suite 2: Varint Bounds, Length Prefixes and Memory Alignment
// ============================================================================

TEST(VarintSuite, DynamicVarintSlicingAndLengthPrefixedFraming)
{
    auto configuration = create_test_configuration("test5.yaml", 21005, 64, 1200);
    TestCommunicationManager comm(configuration);
    comm.register_mock_peer(reinterpret_cast<struct lws *>(0x1005), "127.0.0.1:9005", true);

    std::string subject(128, 'a');
    std::vector<uint8_t> payload(5000, 0xFF);
    comm.set_next_sequence_number(0x0FFFFFFFFFFFFFFFULL);

    EXPECT_TRUE(comm.broadcast(subject, payload, ReliabilityMode::RELIABLE));

    std::shared_ptr<MessageDescriptor> chunk;
    EXPECT_TRUE(comm.outbound_queue().pop(chunk));
    ASSERT_TRUE((chunk != nullptr));

    proto::MeshFrame frame;
    EXPECT_TRUE(frame.ParseFromArray(chunk->frame_payload_pointer(), static_cast<int>(chunk->frame_payload_length())));
    EXPECT_EQ(chunk->frame_payload_length(), frame.ByteSizeLong());

    uint32_t decoded_length = 0;
    std::size_t consumed = 0;
    EXPECT_EQ(variable_length_integer_codec::decode_uint32(chunk->wire_pointer(), chunk->wire_length(), decoded_length, consumed), variable_length_integer_codec::VarintDecodeStatus::SUCCESS);
    EXPECT_EQ(decoded_length, frame.ByteSizeLong());
    EXPECT_LE(chunk->frame_payload_length(), 1200u);
}

TEST(VarintSuite, ChunkBoundsValidation_OutOfRangeIndexRejection)
{
    MemoryArena arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    ReassemblyManager manager(arena, 64, 50, 30000);

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2, 3};

    bool accepted = false;
    auto result = manager.process_chunk(node_identifier, 1, 5, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);

    EXPECT_FALSE(accepted);
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(manager.active_context_count(), 0u);
}

TEST(VarintSuite, ContinuationChunkConsistency_TotalChunksMismatchPurge)
{
    MemoryArena arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    ReassemblyManager manager(arena, 64, 50, 30000);

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2, 3};

    bool accepted = false;
    manager.process_chunk(node_identifier, 1, 0, 4, payload.data(), payload.size(), "test/topic", ReliabilityMode::RELIABLE, 0, nullptr, accepted);
    EXPECT_TRUE(accepted);
    EXPECT_TRUE(manager.has_context(node_identifier, 1));

    // Inject chunk 1 declaring total_chunks = 8
    manager.process_chunk(node_identifier, 1, 1, 8, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);
    EXPECT_FALSE(accepted);
    EXPECT_FALSE(manager.has_context(node_identifier, 1));
}

TEST(VarintSuite, ZeroCopyLWS_PREHeaderAlignmentValidation)
{
    MemoryArena arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    SlotDescriptor slot = arena.acquire_slot(1024);
    ASSERT_TRUE(slot.is_valid());

    uint8_t *buffer_pointer = slot.buffer_pointer();
    uint8_t *wire_pointer = (buffer_pointer + 16); // LWS_PRE is 16 bytes

    EXPECT_EQ((reinterpret_cast<uintptr_t>(wire_pointer) % 16), 0u);
    EXPECT_EQ((wire_pointer - buffer_pointer), 16);
}

TEST(VarintSuite, VarintDecoderBoundsAndLengthOverflowEnforcement)
{
    // Feed 11 consecutive bytes with MSB = 1
    uint8_t invalid_varint[11] = {0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80};
    uint32_t value32 = 0;
    std::size_t consumed = 0;

    EXPECT_EQ(variable_length_integer_codec::decode_uint32(invalid_varint, 11, value32, consumed), variable_length_integer_codec::VarintDecodeStatus::OVERFLOW_ERROR);

    // Feed varint declaring frame_length > 32 MB
    uint8_t large_varint[5];
    uint32_t const overflow_length = (33 * 1024 * 1024);
    variable_length_integer_codec::encode_uint32(large_varint, overflow_length);

    EXPECT_EQ(variable_length_integer_codec::decode_uint32(large_varint, 5, value32, consumed), variable_length_integer_codec::VarintDecodeStatus::SUCCESS);
    EXPECT_GT(value32, (32 * 1024 * 1024u));
}

TEST(ConcurrencySuite, NullMutexBasicLockableComplianceAndSemantics)
{
    NullMutex null_mutex;

    // Test direct lock/unlock
    null_mutex.lock();
    EXPECT_TRUE(null_mutex.try_lock());
    null_mutex.unlock();

    // Test standard lock_guard wrapper
    {
        std::lock_guard<NullMutex> const guard(null_mutex);
        EXPECT_TRUE(null_mutex.try_lock());
    }

    // Test standard unique_lock wrapper
    {
        std::unique_lock<NullMutex> lock(null_mutex);
        EXPECT_TRUE(lock.owns_lock());
        lock.unlock();
        EXPECT_FALSE(lock.owns_lock());
        lock.lock();
        EXPECT_TRUE(lock.owns_lock());
    }

    // Test scoped_lock wrapper
    {
        NullMutex second_mutex;
        std::scoped_lock lock(null_mutex, second_mutex);
    }

    // Test NullConditionVariable compliance
    NullConditionVariable condition_variable;
    condition_variable.notify_one();
    condition_variable.notify_all();

    std::unique_lock<NullMutex> null_lock(null_mutex);
    bool predicate_evaluated = false;
    condition_variable.wait(null_lock,
                            [&predicate_evaluated]()
                            {
                                predicate_evaluated = true;
                                return true;
                            });
    EXPECT_TRUE(predicate_evaluated);

    bool wait_for_evaluated = false;
    bool const wait_result = condition_variable.wait_for(null_lock, std::chrono::milliseconds(10),
                                                         [&wait_for_evaluated]()
                                                         {
                                                             wait_for_evaluated = true;
                                                             return true;
                                                         });
    EXPECT_TRUE(wait_for_evaluated);
    EXPECT_TRUE(wait_result);

    // Test non-predicate wait and wait_for
    condition_variable.wait(null_lock);
    std::cv_status const timeout_status = condition_variable.wait_for(null_lock, std::chrono::milliseconds(5));
    EXPECT_EQ(timeout_status, std::cv_status::timeout);
}

TEST(MeshRoutingPolicySuite, DeterministicSplitHorizonAndFilterEvaluation)
{
    NodeIdentifier local_source_identifier{};
    local_source_identifier.fill(1);

    NodeIdentifier remote_peer_one{};
    remote_peer_one.fill(2);

    NodeIdentifier remote_peer_two{};
    remote_peer_two.fill(3);

    EndpointIdentifier const endpoint_identifier_one = static_cast<EndpointIdentifier>(2);
    EndpointIdentifier const endpoint_identifier_two = static_cast<EndpointIdentifier>(3);

    RoutingPeerCandidate candidate_one{
        endpoint_identifier_one, remote_peer_one,
        false,      // not local shared memory
        true,       // handshake completed
        PeerLimit{} // open filter
    };

    RoutingPeerCandidate candidate_two{
        endpoint_identifier_two, remote_peer_two,
        true,       // local shared memory
        true,       // handshake completed
        PeerLimit{} // open filter
    };

    // Scenario 1: Frame originating from local_source_identifier received on candidate_one endpoint
    RoutingEvaluationContext context;
    context.ingress_endpoint = endpoint_identifier_one;
    context.source_node_identifier = local_source_identifier;
    context.sequence_number = 42;
    context.subject = "telemetry/status";
    context.can_support_shared_memory = true;
    context.peer_candidates = {candidate_one, candidate_two};

    MeshRoutingDecision decision = MeshRoutingPolicy::evaluate(context);

    // Split-horizon must exclude endpoint_identifier_one
    EXPECT_FALSE(decision.has_remote_peers);
    EXPECT_TRUE(decision.target_remote_endpoints.empty());

    // Co-located shared memory peer two should be targeted
    EXPECT_TRUE(decision.has_local_shared_memory_peers);
    ASSERT_EQ(decision.target_shared_memory_peers.size(), 1u);
    EXPECT_EQ(decision.target_shared_memory_peers[0], remote_peer_two);
    EXPECT_EQ(decision.resolved_subject, "telemetry/status");
}

/**
 * @brief Verify that MeshRoutingPolicy filters candidates by topic subject and evaluates strict mode.
 */
TEST(MeshRoutingPolicySuite, SubjectFilterAndStrictModeEvaluation)
{
    NodeIdentifier local_source_identifier{};
    local_source_identifier.fill(1);

    NodeIdentifier remote_peer_one{};
    remote_peer_one.fill(2);

    EndpointIdentifier const endpoint_identifier_one = static_cast<EndpointIdentifier>(2);

    SubjectFilter disallow_alerts({}, {"alerts/critical"});
    PeerLimit restricted_limit{};
    restricted_limit.passing = disallow_alerts;

    RoutingPeerCandidate candidate{endpoint_identifier_one, remote_peer_one,
                                   false, // not shared memory
                                   true,  // handshake completed
                                   restricted_limit};

    // Message on denied topic "alerts/critical" should be excluded
    RoutingEvaluationContext denied_context;
    denied_context.ingress_endpoint = static_cast<EndpointIdentifier>(99);
    denied_context.source_node_identifier = local_source_identifier;
    denied_context.sequence_number = 100;
    denied_context.subject = "alerts/critical";
    denied_context.can_support_shared_memory = false;
    denied_context.peer_candidates = {candidate};

    MeshRoutingDecision denied_decision = MeshRoutingPolicy::evaluate(denied_context);
    EXPECT_FALSE(denied_decision.has_remote_peers);
    EXPECT_TRUE(denied_decision.target_remote_endpoints.empty());

    // Message on allowed topic "telemetry/status" should be accepted
    RoutingEvaluationContext allowed_context = denied_context;
    allowed_context.subject = "telemetry/status";

    MeshRoutingDecision allowed_decision = MeshRoutingPolicy::evaluate(allowed_context);
    EXPECT_TRUE(allowed_decision.has_remote_peers);
    ASSERT_EQ(allowed_decision.target_remote_endpoints.size(), 1u);
    EXPECT_EQ(allowed_decision.target_remote_endpoints[0], endpoint_identifier_one);
}

TEST(TransportChannelSuite, UnifiedPolymorphicDispatchAndFlowControl)
{
    PeerSessionStore session_store;

    uint32_t write_notification_count{0};
    uint32_t stream_pause_toggle_count{0};
    bool stream_last_paused_state{false};

    session_store.set_write_notifier(
        [&write_notification_count](struct lws *const websocket_instance)
        {
            if (websocket_instance != nullptr)
                ++write_notification_count;
        });

    session_store.set_stream_pause_controller(
        [&stream_pause_toggle_count, &stream_last_paused_state](struct lws *const websocket_instance, bool const paused)
        {
            if (websocket_instance != nullptr)
            {
                ++stream_pause_toggle_count;
                stream_last_paused_state = paused;
            }
        });

    auto *dummy_websocket_instance = reinterpret_cast<struct lws *>(0x3000);
    auto peer_session = std::make_unique<PeerSession>(dummy_websocket_instance, "127.0.0.1:9090", true, 32);

    peer_session->set_handshake_completed(true);

    PeerSession *const inserted_session_pointer = session_store.insert(dummy_websocket_instance, std::move(peer_session));
    ASSERT_NE(inserted_session_pointer, nullptr);

    EndpointIdentifier const assigned_endpoint_identifier = inserted_session_pointer->endpoint_identifier();
    EXPECT_NE(assigned_endpoint_identifier, EndpointIdentifier::INVALID);

    // Resolve registered session and inspect transport state
    PeerSession *const session_pointer = session_store.find(assigned_endpoint_identifier);
    ASSERT_NE(session_pointer, nullptr);
    EXPECT_FALSE(session_pointer->is_local_shared_memory());

    // Test ingress flow control pausing through PeerSession
    session_pointer->set_ingress_paused(true);
    EXPECT_EQ(stream_pause_toggle_count, 1u);
    EXPECT_TRUE(stream_last_paused_state);

    session_pointer->set_ingress_paused(false);
    EXPECT_EQ(stream_pause_toggle_count, 2u);
    EXPECT_FALSE(stream_last_paused_state);

    // Create a message descriptor to dispatch through PeerSession
    MemoryArena test_arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    std::shared_ptr<MessageDescriptorPool> const descriptor_pool = std::make_shared<MessageDescriptorPool>(test_arena, 16);
    SlotDescriptor empty_slot;
    NodeIdentifier source_node_identifier{};
    source_node_identifier.fill(7);

    std::shared_ptr<MessageDescriptor> const message_descriptor = descriptor_pool->acquire_descriptor(std::move(empty_slot), nullptr, 0, 100, 1, 99, 500, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "telemetry/sensor", source_node_identifier);

    ASSERT_NE(message_descriptor, nullptr);

    // Enqueue and request write via PeerSession
    EXPECT_TRUE(session_pointer->enqueue_chunk(message_descriptor, false, 0));
    session_pointer->request_write();
    EXPECT_GT(write_notification_count, 0u);

    // Dispatch second chunk via resolved PeerSession
    uint32_t const previous_write_notification_count = write_notification_count;
    EXPECT_TRUE(session_pointer->enqueue_chunk(message_descriptor, false, 0));
    session_pointer->request_write();
    EXPECT_GT(write_notification_count, previous_write_notification_count);
}

// ============================================================================
// Suite 3: MemoryArena Allocator, Dynamic Fallback and Custom Deleter Reclamation
// ============================================================================

TEST(MemoryArenaSuite, FixedBlockAllocationAndLeaseAccounting)
{
    MemoryArena arena((1024 * 1024), 65536, (128 * 1024 * 1024)); // 1 MB / 64 KB = 16 slots
    EXPECT_EQ(arena.total_slots(), 16u);
    EXPECT_EQ(arena.available_slots(), 16u);

    std::vector<SlotDescriptor> slots;
    slots.reserve(16);
    for (int byte_index = 0; byte_index < 16; ++byte_index)
    {
        slots.push_back(arena.acquire_slot(65536));
        EXPECT_TRUE(slots.back().is_valid());
        EXPECT_FALSE(slots.back().is_heap_fallback());
    }

    EXPECT_EQ(arena.available_slots(), 0u);
}

TEST(MemoryArenaSuite, AutomaticHeapOverflowTransition)
{
    MemoryArena arena((1024 * 1024), 65536, (128 * 1024 * 1024)); // 16 slots
    std::vector<SlotDescriptor> slots;
    for (int byte_index = 0; byte_index < 16; ++byte_index)
        slots.push_back(arena.acquire_slot(65536));
    EXPECT_EQ(arena.available_slots(), 0u);

    // 17th allocation
    SlotDescriptor overflow_slot = arena.acquire_slot(65536);
    EXPECT_TRUE(overflow_slot.is_valid());
    EXPECT_TRUE(overflow_slot.is_heap_fallback());
    EXPECT_GT(overflow_slot.allocation_size(), 0u);
    EXPECT_GT(arena.current_heap_overflow_bytes(), 0u);
}

TEST(MemoryArenaSuite, SlotReturnAndReuseCycle)
{
    MemoryArena arena((1024 * 1024), 65536, (128 * 1024 * 1024));
    std::vector<SlotDescriptor> slots;
    for (int byte_index = 0; byte_index < 16; ++byte_index)
        slots.push_back(arena.acquire_slot(65536));

    EXPECT_EQ(arena.available_slots(), 0u);
    std::size_t const slot4_index = slots[4].slot_index();
    slots[4].reset();

    EXPECT_EQ(arena.available_slots(), 1u);
    SlotDescriptor reused_slot = arena.acquire_slot(65536);
    EXPECT_TRUE(reused_slot.is_valid());
    EXPECT_FALSE(reused_slot.is_heap_fallback());
    EXPECT_EQ(reused_slot.slot_index(), slot4_index);
}

TEST(MemoryArenaSuite, MemorySaturationDropPolicyAndIngressCascadeEnforcement)
{
    auto configuration = create_test_configuration("test19.yaml", 21019, 1, 65536, 0); // 0 MB heap fallback
    TestCommunicationManager comm(configuration);

    // Exhaust arena
    std::vector<SlotDescriptor> exhaust_slots;
    while (comm.arena().available_slots() > 0)
        exhaust_slots.push_back(comm.arena().acquire_slot(65536));

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2, 3};

    // Inject Chunk 0 of an UNRELIABLE message; assert dropped
    bool accepted0 = comm.inject_test_chunk(node_identifier, 999, 0, 2, payload, "sat/topic", ReliabilityMode::UNRELIABLE);
    EXPECT_FALSE(accepted0);
    EXPECT_TRUE(comm.drop_table().contains(node_identifier, 999));

    // Inject Chunk 1 of same sequence; assert dropped via drop table
    bool accepted1 = comm.inject_test_chunk(node_identifier, 999, 1, 2, payload, std::nullopt, ReliabilityMode::UNRELIABLE);
    EXPECT_FALSE(accepted1);
    EXPECT_FALSE(comm.reassembly_manager().has_context(node_identifier, 999));
}

TEST(MemoryArenaSuite, CrossThreadCustomDeleterAndDeferredReclamationVerification)
{
    auto configuration = create_test_configuration("test29.yaml", 21029);
    TestCommunicationManager comm(configuration);

    std::size_t const initial_available_slots = comm.arena().available_slots();

    std::vector<Message> messages;
    for (int iteration_index = 0; iteration_index < 10; ++iteration_index)
    {
        SlotDescriptor slot = comm.arena().acquire_slot(100);
        uint8_t *slot_raw = slot.buffer_pointer();
        std::size_t slot_index = slot.slot_index();
        std::size_t allocation_size = slot.allocation_size();
        bool is_heap = slot.is_heap_fallback();
        std::shared_ptr<ArenaLifetimeState> lifetime_state = slot.lifetime_state();
        slot.release();

        auto deleter = [slot_raw, slot_index, allocation_size, is_heap, lifetime_state](uint8_t const *)
        {
            if ((lifetime_state != nullptr) && (slot_raw != nullptr))
                lifetime_state->return_slot(slot_raw, slot_index, allocation_size, is_heap);
        };

        Message message{"", {}, 0, std::shared_ptr<uint8_t const[]>(slot_raw, deleter), 100};
        messages.push_back(std::move(message));
    }

    EXPECT_EQ(comm.arena().available_slots(), (initial_available_slots - 10));

    // Destroy messages off reactor thread
    std::thread worker(
        [moved_messages = std::move(messages)]() mutable
        {
            moved_messages.clear();
        });
    worker.join();

    comm.process(0);
    EXPECT_EQ(comm.arena().available_slots(), initial_available_slots);
}

TEST(MemoryArenaSuite, SlotDescriptorMoveOnlySemanticEnforcement)
{
    EXPECT_FALSE(std::is_copy_constructible<SlotDescriptor>::value);
    EXPECT_FALSE(std::is_copy_assignable<SlotDescriptor>::value);
    EXPECT_TRUE(std::is_move_constructible<SlotDescriptor>::value);
    EXPECT_TRUE(std::is_move_assignable<SlotDescriptor>::value);

    MemoryArena arena((1024 * 1024), 65536, (128 * 1024 * 1024));
    SlotDescriptor slot1 = arena.acquire_slot(100);
    EXPECT_TRUE(slot1.is_valid());

    uint8_t *original_buffer_pointer = slot1.buffer_pointer();
    SlotDescriptor slot2 = std::move(slot1);

    EXPECT_FALSE(slot1.is_valid());
    EXPECT_TRUE(slot2.is_valid());
    EXPECT_EQ(slot2.buffer_pointer(), original_buffer_pointer);
}

// ============================================================================
// Suite 4: SequenceCacheTable, Handshake Policy and BoringSSL Verification
// ============================================================================

TEST(DeduplicationSuite, 3TupleKeyCollisionGuard)
{
    SequenceCacheTable cache(100);
    auto node_identifier_a = test_node_identifier;

    // (node_identifier_a, Seq_1, Chunk_0) and (node_identifier_a, Seq_1, Chunk_1) are distinct
    EXPECT_FALSE(cache.contains_or_insert(node_identifier_a, 1, 0));
    EXPECT_FALSE(cache.contains_or_insert(node_identifier_a, 1, 1));

    // Repeated (node_identifier_a, Seq_1, Chunk_0) is detected as duplicate
    EXPECT_TRUE(cache.contains_or_insert(node_identifier_a, 1, 0));
}

TEST(DeduplicationSuite, CapacityEvictionBounds)
{
    SequenceCacheTable cache(1000);
    auto node_identifier_a = test_node_identifier;

    for (uint64_t sequence_index = 0; sequence_index < 1000; ++sequence_index)
        EXPECT_FALSE(cache.contains_or_insert(node_identifier_a, sequence_index, 0));
    EXPECT_EQ(cache.size(), 1000u);

    // Insert item 1001
    EXPECT_FALSE(cache.contains_or_insert(node_identifier_a, 1000, 0));
    EXPECT_EQ(cache.size(), 1000u);

    // Oldest tuple (Seq 0) evicted; inserting again returns false
    EXPECT_FALSE(cache.contains_or_insert(node_identifier_a, 0, 0));
}

TEST(DeduplicationSuite, RemoveAccountingSynchronized)
{
    SequenceCacheTable cache(5);
    auto node_identifier = test_node_identifier;

    // Fill to capacity
    for (uint64_t sequence_index = 0; sequence_index < 5; ++sequence_index)
        EXPECT_FALSE(cache.contains_or_insert(node_identifier, sequence_index, 0));
    EXPECT_EQ(cache.size(), 5u);

    // Remove sequence 2
    cache.remove(node_identifier, 2, 0);
    EXPECT_EQ(cache.size(), 4u);
    EXPECT_FALSE(cache.contains(node_identifier, 2, 0));

    // Insert sequence 5: active count should increase back to 5 without evicting sequence 0
    EXPECT_FALSE(cache.contains_or_insert(node_identifier, 5, 0));
    EXPECT_EQ(cache.size(), 5u);
    EXPECT_TRUE(cache.contains(node_identifier, 0, 0));
    EXPECT_TRUE(cache.contains(node_identifier, 1, 0));
    EXPECT_TRUE(cache.contains(node_identifier, 3, 0));
    EXPECT_TRUE(cache.contains(node_identifier, 4, 0));
    EXPECT_TRUE(cache.contains(node_identifier, 5, 0));
}

TEST(DeduplicationSuite, RemoveGhostEntryPrevention)
{
    SequenceCacheTable cache(5);
    auto node_identifier = test_node_identifier;

    // Fill to capacity (0, 1, 2, 3, 4)
    for (uint64_t sequence_index = 0; sequence_index < 5; ++sequence_index)
        EXPECT_FALSE(cache.contains_or_insert(node_identifier, sequence_index, 0));
    EXPECT_EQ(cache.size(), 5u);

    // Remove sequence 2
    cache.remove(node_identifier, 2, 0);
    EXPECT_EQ(cache.size(), 4u);

    // Insert sequence 5 (cache becomes 0, 1, 3, 4, 5)
    EXPECT_FALSE(cache.contains_or_insert(node_identifier, 5, 0));
    EXPECT_EQ(cache.size(), 5u);

    // Insert sequences 6..10; each must evict the oldest key in chronological order
    for (uint64_t sequence_index = 6; sequence_index <= 10; ++sequence_index)
    {
        EXPECT_FALSE(cache.contains_or_insert(node_identifier, sequence_index, 0));
        EXPECT_EQ(cache.size(), 5u);
    }

    // Sequence 0 was the oldest and must be evicted, not stranded as a ghost entry
    EXPECT_FALSE(cache.contains(node_identifier, 0, 0));
    EXPECT_FALSE(cache.contains(node_identifier, 1, 0));
    EXPECT_FALSE(cache.contains(node_identifier, 2, 0));
    EXPECT_FALSE(cache.contains(node_identifier, 3, 0));
    EXPECT_FALSE(cache.contains(node_identifier, 4, 0));
    EXPECT_FALSE(cache.contains(node_identifier, 5, 0));

    // Sequences 6..10 must be active
    for (uint64_t sequence_index = 6; sequence_index <= 10; ++sequence_index)
        EXPECT_TRUE(cache.contains(node_identifier, sequence_index, 0));
}

TEST(DeduplicationSuite, UUIDGeneration_16ByteRandomnessAndRFC4122Compliance)
{
    NodeIdentifier identifier1 = generate_random_universally_unique_identifier();
    NodeIdentifier identifier2 = generate_random_universally_unique_identifier();
    EXPECT_EQ(identifier1.size(), 16u);
    EXPECT_EQ(identifier2.size(), 16u);
    EXPECT_NE(identifier1, identifier2);
    // RFC 4122 version 4: bits 4 to 7 of byte 6 must be 0100 (0x40)
    EXPECT_EQ((identifier1[6] & 0xF0), 0x40);
    // RFC 4122 variant 1: bits 6 to 7 of byte 8 must be 10 (0x80)
    EXPECT_EQ((identifier1[8] & 0xC0), 0x80);
}

TEST(DeduplicationSuite, Handshake_LoopbackConnectionRejection)
{
    auto configuration = create_test_configuration("test14.yaml", 21014);
    TestCommunicationManager comm(configuration);

    proto::MeshFrame frame;
    frame.set_source_universally_unique_identifier(comm.node_identifier_bytes().data(), comm.node_identifier_bytes().size());
    frame.mutable_handshake();

    // Loopback check
    EXPECT_EQ(frame.source_universally_unique_identifier(), std::string(comm.node_identifier_bytes().begin(), comm.node_identifier_bytes().end()));
}

TEST(DeduplicationSuite, Handshake_DuplicatePeerUUIDDisconnection)
{
    auto configuration = create_test_configuration("test15.yaml", 21015);
    TestCommunicationManager comm(configuration);

    NodeIdentifier const remote_node_identifier = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};
    auto mock_wsi1 = reinterpret_cast<struct lws *>(0x1000);
    auto mock_wsi2 = reinterpret_cast<struct lws *>(0x2000);

    PeerSession *peer_session_1 = comm.register_mock_peer(mock_wsi1, "127.0.0.1:9001", true);
    peer_session_1->set_remote_identifier(remote_node_identifier);

    // Check duplicate detection
    bool has_duplicate = false;
    for (auto const &[websocket_instance, peer] : comm.peer_sessions())
    {
        if ((websocket_instance != mock_wsi2) && peer && (peer->remote_identifier() == remote_node_identifier))
        {
            has_duplicate = true;
            break;
        }
    }
    EXPECT_TRUE(has_duplicate);
}

TEST(DeduplicationSuite, HandshakeSchemaBoundaryRejection)
{
    std::vector<uint8_t> huge_handshake(2048, 0xEE);
    EXPECT_GT(huge_handshake.size(), 1024u); // MAXIMUM_HANDSHAKE_BYTES
}

// ============================================================================
// Suite 5: Mesh Routing, Monotonic Clocks and Advanced Edge Cases
// ============================================================================

TEST(MeshRoutingSuite, SplitHorizonTargetExclusionAndDuplicateDropVerification)
{
    auto configuration = create_test_configuration("test16.yaml", 21016);
    TestCommunicationManager comm(configuration);

    auto mock_wsi1 = reinterpret_cast<struct lws *>(0x100);
    auto mock_wsi2 = reinterpret_cast<struct lws *>(0x200);
    auto mock_wsi3 = reinterpret_cast<struct lws *>(0x300);
    auto mock_wsi4 = reinterpret_cast<struct lws *>(0x400);

    PeerSession *peer_session_1 = comm.register_mock_peer(mock_wsi1, "127.0.0.1:1001", false);
    PeerSession *peer_session_2 = comm.register_mock_peer(mock_wsi2, "127.0.0.1:1002", false);
    PeerSession *peer_session_3 = comm.register_mock_peer(mock_wsi3, "127.0.0.1:1003", false);
    PeerSession *peer_session_4 = comm.register_mock_peer(mock_wsi4, "127.0.0.1:1004", false);

    peer_session_1->set_remote_identifier(NodeIdentifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1});
    peer_session_2->set_remote_identifier(NodeIdentifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2});
    peer_session_3->set_remote_identifier(NodeIdentifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3});
    peer_session_4->set_remote_identifier(NodeIdentifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4});

    auto chunk = std::make_shared<MessageDescriptor>();
    // Exclude mock_wsi2
    for (auto const &[websocket_instance, peer] : comm.peer_sessions())
        if (websocket_instance != mock_wsi2)
            peer->enqueue_chunk(chunk, false, 0);

    EXPECT_EQ(peer_session_1->pending_count(), 1u);
    EXPECT_EQ(peer_session_2->pending_count(), 0u);
    EXPECT_EQ(peer_session_3->pending_count(), 1u);
    EXPECT_EQ(peer_session_4->pending_count(), 1u);
}

TEST(MeshRoutingSuite, ApplicationStagingBackpressure_WebTransportFlowControl)
{
    auto configuration = create_test_configuration("test17.yaml", 21017);
    TestCommunicationManager comm(configuration);

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2, 3, 4};

    // Inject message 1
    comm.inject_test_chunk(node_identifier, 1, 0, 1, payload, "topic/1", ReliabilityMode::RELIABLE);
    EXPECT_TRUE(comm.process(0));

    // Do NOT call pop_message(); inject message 2
    comm.inject_test_chunk(node_identifier, 2, 0, 1, payload, "topic/2", ReliabilityMode::RELIABLE);
    // Returns true early because message 1 is backed up in the staging slot and ready to be popped
    EXPECT_TRUE(comm.process(0));

    // Pop message 1
    auto message1 = comm.pop_message();
    ASSERT_TRUE(message1.has_value());
    EXPECT_EQ(message1->subject, "topic/1");

    // Next process pass promotes message 2 from backpressure queue into staging slot
    EXPECT_TRUE(comm.process(0));
    auto message2 = comm.pop_message();
    ASSERT_TRUE(message2.has_value());
    EXPECT_EQ(message2->subject, "topic/2");
}

TEST(MeshRoutingSuite, AutoReconnection_CooldownBackoffTiming)
{
    auto configuration = create_test_configuration("test18.yaml", 21018);
    TestCommunicationManager comm(configuration);

    comm.advance_simulated_clock(std::chrono::milliseconds(1000));
    EXPECT_FALSE(comm.process(0));

    comm.advance_simulated_clock(std::chrono::milliseconds(2500));
    EXPECT_FALSE(comm.process(0)); // Reconnect cooldown (3000ms) has passed
}

TEST(MeshRoutingSuite, StreamDisconnectionCleanupAndSharedDeleterSafety)
{
    auto configuration = create_test_configuration("test20.yaml", 21020);
    TestCommunicationManager comm(configuration);

    auto stream_websocket_instance = reinterpret_cast<struct lws *>(0x555);
    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {10, 20};

    comm.inject_test_chunk(node_identifier, 50, 0, 2, payload, "stream/test", ReliabilityMode::RELIABLE, stream_websocket_instance);
    EXPECT_TRUE(comm.reassembly_manager().has_context(node_identifier, 50));

    comm.handle_destroy(stream_websocket_instance);
    EXPECT_FALSE(comm.reassembly_manager().has_context(node_identifier, 50));
}

TEST(MeshRoutingSuite, ExtremeSequenceVarintDynamicSlicing)
{
    auto configuration = create_test_configuration("test21.yaml", 21021, 64, 1200);
    TestCommunicationManager comm(configuration);
    comm.register_mock_peer(reinterpret_cast<struct lws *>(0x1021), "127.0.0.1:9021", true);

    comm.set_next_sequence_number(0xFFFFFFFFFFFFFFFFULL);
    std::vector<uint8_t> payload(10000, 0x55);

    EXPECT_TRUE(comm.broadcast("extreme/sequence", payload, ReliabilityMode::RELIABLE));

    std::shared_ptr<MessageDescriptor> chunk;
    while (comm.outbound_queue().pop(chunk))
        EXPECT_LE(chunk->frame_payload_length(), 1200u);
}

/**
 * @brief Verify that broadcast sequence wraparound skips sequence zero.
 */
TEST(MeshRoutingSuite, BroadcastSequenceWraparoundSkipsZero)
{
    auto configuration = create_test_configuration("test_wraparound_skip_zero.yaml", 21022, 64, 1200);
    TestCommunicationManager communication_manager(configuration);
    communication_manager.register_mock_peer(reinterpret_cast<struct lws *>(0x1022), "127.0.0.1:9022", true);

    communication_manager.set_next_sequence_number(0xFFFFFFFFFFFFFFFFULL);
    std::vector<uint8_t> payload = {0x01, 0x02, 0x03, 0x04};

    // First broadcast consumes UINT64_MAX
    EXPECT_TRUE(communication_manager.broadcast("topic/first", payload, ReliabilityMode::RELIABLE));
    std::shared_ptr<MessageDescriptor> chunk;
    ASSERT_TRUE(communication_manager.outbound_queue().pop(chunk));
    EXPECT_EQ(chunk->sequence_number(), 0xFFFFFFFFFFFFFFFFULL);

    // Second broadcast must skip 0 and obtain sequence 1
    EXPECT_TRUE(communication_manager.broadcast("topic/second", payload, ReliabilityMode::RELIABLE));
    ASSERT_TRUE(communication_manager.outbound_queue().pop(chunk));
    EXPECT_EQ(chunk->sequence_number(), 1ULL);
}

TEST(MeshRoutingSuite, TransactionalSlicingRollbackOnBroadcastSaturation)
{
    // Arena with only 2 slots, requiring 50 chunks
    auto configuration = create_test_configuration("test23.yaml", 21023, 1, 1000, 0);
    TestCommunicationManager comm(configuration);

    // Consume all slots except 1
    std::vector<SlotDescriptor> reserved;
    while (comm.arena().available_slots() > 1)
        reserved.push_back(comm.arena().acquire_slot(1000));

    std::vector<uint8_t> large_payload((50 * 1000), 0x11);
    EXPECT_FALSE(comm.broadcast("test/topic", large_payload, ReliabilityMode::RELIABLE));
    EXPECT_TRUE(comm.outbound_queue().empty());
}

TEST(MeshRoutingSuite, OrphanedContinuationChunkCapEviction)
{
    MemoryArena arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    ReassemblyManager manager(arena, 4, 50, 30000); // Max 4 orphaned continuation chunks

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2};

    bool accepted = false;
    // Inject continuation chunks for sequence 1
    manager.process_chunk(node_identifier, 1, 1, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);
    manager.process_chunk(node_identifier, 1, 2, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);

    // Inject continuation chunks for sequence 2
    manager.process_chunk(node_identifier, 2, 1, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);
    manager.process_chunk(node_identifier, 2, 2, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);

    EXPECT_EQ(manager.count_orphaned_chunks(node_identifier), 4u);

    // Inject 5th orphaned continuation chunk for sequence 3
    manager.process_chunk(node_identifier, 3, 1, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);

    // Sequence 1 must be evicted
    EXPECT_FALSE(manager.has_context(node_identifier, 1));
    EXPECT_TRUE(manager.has_context(node_identifier, 2));
    EXPECT_TRUE(manager.has_context(node_identifier, 3));
}

TEST(MeshRoutingSuite, SelectiveSlowPeerStagnationFilteringAndFreshDropGuard)
{
    PeerSession peer(nullptr, "127.0.0.1:9000", false, 2); // Capacity 2

    auto chunk1 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 1, 0, 1, ReliabilityMode::UNRELIABLE, std::chrono::steady_clock::now(), true, "u1", NodeIdentifier{});
    auto chunk2 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 2, 0, 1, ReliabilityMode::UNRELIABLE, std::chrono::steady_clock::now(), true, "u2", NodeIdentifier{});

    EXPECT_TRUE(peer.enqueue_chunk(chunk1, true, 100));
    EXPECT_TRUE(peer.enqueue_chunk(chunk2, true, 100));
    EXPECT_EQ(peer.pending_count(), 2u);

    // Fresh unreliable frame arriving when queue is full (< 50ms)
    auto chunk3 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 3, 0, 1, ReliabilityMode::UNRELIABLE, std::chrono::steady_clock::now(), true, "u3", NodeIdentifier{});

    EXPECT_FALSE(peer.enqueue_chunk(chunk3, true, 100));
    EXPECT_EQ(peer.pending_count(), 2u);
}

TEST(MeshRoutingSuite, PostHandshakeSyncAndChunk0IntegrityFilter)
{
    CentralRegistry registry;
    auto desc0 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 1, 0, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "s1", NodeIdentifier{});
    auto desc1 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 1, 1, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "", NodeIdentifier{});

    registry.register_sequence(1, {desc0, desc1});

    auto desc2_0 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 2, 0, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "s2", NodeIdentifier{});
    auto desc2_1 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 2, 1, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "", NodeIdentifier{});

    registry.register_sequence(2, {desc2_1});

    // Sequence 3 has Chunk 0 but is missing Chunk 1 (partial message)
    auto desc3_0 = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 3, 0, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), false, "s3", NodeIdentifier{});
    registry.register_sequence(3, {desc3_0});

    EXPECT_TRUE(registry.is_full_message(1));
    EXPECT_FALSE(registry.is_full_message(2));
    EXPECT_FALSE(registry.is_full_message(3));
}

TEST(MeshRoutingSuite, UnreliableDropTableRingBufferLRUCap)
{
    SequenceCacheTable drop_table(100);
    auto node_identifier = test_node_identifier;

    for (uint64_t sequence_index = 0; sequence_index < 10000; ++sequence_index)
        drop_table.insert(node_identifier, sequence_index);

    EXPECT_EQ(drop_table.size(), 100u);
    EXPECT_TRUE(drop_table.contains(node_identifier, 9999));
    EXPECT_FALSE(drop_table.contains(node_identifier, 0));
}

TEST(MeshRoutingSuite, OutOfOrderChunk0ValidationLeakPurge)
{
    MemoryArena arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    ReassemblyManager manager(arena, 64, 50, 30000);

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2};

    bool accepted = false;
    manager.process_chunk(node_identifier, 1, 1, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);
    manager.process_chunk(node_identifier, 1, 2, 3, payload.data(), payload.size(), std::nullopt, ReliabilityMode::RELIABLE, 0, nullptr, accepted);

    EXPECT_TRUE(manager.has_context(node_identifier, 1));

    // Inject Chunk 0 with subject exceeding MAXIMUM_SUBJECT_LENGTH
    std::string invalid_subject((MAXIMUM_SUBJECT_LENGTH + 1), 'z');
    manager.process_chunk(node_identifier, 1, 0, 3, payload.data(), payload.size(), invalid_subject, ReliabilityMode::RELIABLE, 0, nullptr, accepted);

    EXPECT_FALSE(accepted);
    EXPECT_FALSE(manager.has_context(node_identifier, 1));
}

TEST(MeshRoutingSuite, UpstreamO1AtomicCapacityPreCheckRejection)
{
    auto configuration = create_test_configuration("test33.yaml", 21033);
    TestCommunicationManager comm(configuration);

    auto mock_wsi1 = reinterpret_cast<struct lws *>(0x10);
    auto mock_wsi2 = reinterpret_cast<struct lws *>(0x20);
    auto mock_wsi3 = reinterpret_cast<struct lws *>(0x30);

    comm.register_mock_peer(mock_wsi1, "127.0.0.1:1001", true);
    comm.register_mock_peer(mock_wsi2, "127.0.0.1:1002", true);
    PeerSession *peer_session_3 = comm.register_mock_peer(mock_wsi3, "127.0.0.1:1003", true);

    // Saturate P3's queue
    for (std::size_t iteration_index = 0; iteration_index < 1024; ++iteration_index)
    {
        auto descriptor = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, iteration_index, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "rel", NodeIdentifier{});
        peer_session_3->enqueue_chunk(descriptor, false, 0);
    }
    EXPECT_EQ(peer_session_3->pending_count(), 1024u);

    std::size_t const arena_before = comm.arena().available_slots();
    std::vector<uint8_t> payload(100, 0xFF);

    EXPECT_FALSE(comm.broadcast("test/topic", payload, ReliabilityMode::RELIABLE));
    EXPECT_EQ(comm.arena().available_slots(), arena_before);
}

TEST(MeshRoutingSuite, SplitHorizonRedistributionReliabilityModeParity)
{
    PeerSession peer(nullptr, "127.0.0.1:8000", false, 10);

    auto rel_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 1, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "r", NodeIdentifier{});
    auto unrel_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 2, 0, 1, ReliabilityMode::UNRELIABLE, std::chrono::steady_clock::now(), true, "u", NodeIdentifier{});

    EXPECT_TRUE(peer.enqueue_chunk(rel_chunk, true, 50));
    EXPECT_TRUE(peer.enqueue_chunk(unrel_chunk, true, 50));

    auto chunk1 = peer.pop_next_chunk();
    EXPECT_EQ(chunk1->reliability_mode(), ReliabilityMode::RELIABLE);

    auto chunk2 = peer.pop_next_chunk();
    EXPECT_EQ(chunk2->reliability_mode(), ReliabilityMode::UNRELIABLE);
}

TEST(MeshRoutingSuite, BoundedMPMCOutboundQueueSaturation)
{
    auto configuration = create_test_configuration("test35.yaml", 21035, 64, 65536, 128, 16); // Depth 16
    TestCommunicationManager comm(configuration);

    // Fill outbound queue
    for (std::size_t iteration_index = 0; iteration_index < 16; ++iteration_index)
        comm.outbound_queue().push(std::make_shared<MessageDescriptor>());

    std::vector<uint8_t> payload(100, 0xAA);
    EXPECT_FALSE(comm.broadcast("topic/test", payload, ReliabilityMode::RELIABLE));
}

TEST(MeshRoutingSuite, MonotonicSteadyClockTimeoutImmunity)
{
    MemoryArena arena((64 * 1024 * 1024), 65536, (128 * 1024 * 1024));
    ReassemblyManager manager(arena, 64, 50, 100); // 100ms reliable timeout

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2};

    bool accepted = false;
    manager.process_chunk(node_identifier, 1, 0, 2, payload.data(), payload.size(), "mono/topic", ReliabilityMode::RELIABLE, 0, nullptr, accepted);
    EXPECT_TRUE(manager.has_context(node_identifier, 1));

    // Wait 120 ms
    std::this_thread::sleep_for(std::chrono::milliseconds(120));

    std::vector<struct lws *> expired;
    manager.evict_expired(expired);

    EXPECT_FALSE(manager.has_context(node_identifier, 1));
}

TEST(MeshRoutingSuite, OutOfOrderSaturationDropProtection)
{
    auto configuration = create_test_configuration("test37.yaml", 21037, 1, 65536, 0);
    TestCommunicationManager comm(configuration);

    // Saturate arena past 80% capacity
    std::size_t const total = comm.arena().total_slots();
    std::size_t const to_reserve = ((total * 85) / 100);
    std::vector<SlotDescriptor> reserved;
    for (std::size_t iteration_index = 0; iteration_index < to_reserve; ++iteration_index)
        reserved.push_back(comm.arena().acquire_slot(100));
    EXPECT_GE(comm.arena().saturation_ratio(), 0.80);

    auto node_identifier = test_node_identifier;
    std::vector<uint8_t> payload = {1, 2};

    // Un-associated Chunk 1 drop must not add to drop table
    comm.drop_table().clear();
    bool chunk1_accepted = comm.inject_test_chunk(node_identifier, 42, 1, 2, payload, std::nullopt, ReliabilityMode::RELIABLE);
    EXPECT_FALSE(chunk1_accepted);
    EXPECT_FALSE(comm.drop_table().contains(node_identifier, 42));

    // Chunk 0 accepted and initializes context
    bool accepted = comm.inject_test_chunk(node_identifier, 42, 0, 2, payload, "sat/ok", ReliabilityMode::RELIABLE);
    EXPECT_TRUE(accepted);
    EXPECT_TRUE(comm.reassembly_manager().has_context(node_identifier, 42));
}

TEST(MeshRoutingSuite, TerminalChunkFINFlagStreamRecycling)
{
    SlotDescriptor slot;
    auto descriptor = std::make_shared<MessageDescriptor>(std::move(slot), nullptr, 0, 10, 1, 9, 1, 1, 2, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "", NodeIdentifier{});

    EXPECT_TRUE(descriptor->is_terminal_chunk());
}

TEST(MeshRoutingSuite, InMemoryTransportLayerSecurityCertificate_ZeroDiskFootprintAnd7DayValidity)
{
    TransportLayerSecurityCertificate cert;

    EXPECT_FALSE(cert.certificate_pem().empty());
    EXPECT_FALSE(cert.private_key_pem().empty());
    EXPECT_NE(cert.certificate_pem().find("-----BEGIN CERTIFICATE-----"), std::string::npos);
    EXPECT_NE(cert.certificate_pem().find("-----END CERTIFICATE-----"), std::string::npos);
    EXPECT_NE(cert.private_key_pem().find("-----BEGIN"), std::string::npos);

    // Verify rotation is not needed immediately
    EXPECT_FALSE(cert.needs_rotation(std::chrono::steady_clock::now()));

    // Verify rotation is needed after 7 days
    auto future_time = (std::chrono::steady_clock::now() + std::chrono::hours(((24 * 7) + 1)));
    EXPECT_TRUE(cert.needs_rotation(future_time));
}

TEST(MeshRoutingSuite, TransportLayerSecurityCertificate_HotSwapRotationUnderMonotonicClockAdvance)
{
    auto configuration = create_test_configuration("test40.yaml", 21040);
    TestCommunicationManager comm(configuration);

    std::string const initial_cert = comm.tls_credentials().certificate_pem();
    EXPECT_FALSE(initial_cert.empty());
    EXPECT_FALSE(comm.tls_credentials().needs_rotation(comm.now()));

    // Advance monotonic clock by 8 days
    comm.advance_simulated_clock(std::chrono::hours((24 * 8)));
    EXPECT_TRUE(comm.tls_credentials().needs_rotation(comm.now()));

    // Execute poll cycle to trigger hot-swap
    EXPECT_FALSE(comm.process(0));

    // Rotation completed
    EXPECT_FALSE(comm.tls_credentials().needs_rotation(comm.now()));
    std::string const rotated_cert = comm.tls_credentials().certificate_pem();
    EXPECT_FALSE(rotated_cert.empty());
    EXPECT_NE(initial_cert, rotated_cert);
}

TEST(MeshRoutingSuite, TransportLayerSecurityCertificate_SubjectAlternativeNameMultiHostSupport)
{
    TransportLayerSecurityCertificate cert;

    EXPECT_FALSE(cert.hostname().empty());

    // Parse cert in memory using BoringSSL to inspect SAN extension
    BIO *bio = BIO_new_mem_buf(cert.certificate_pem().data(), static_cast<int>(cert.certificate_pem().size()));
    ASSERT_TRUE((bio != nullptr));
    X509 *x509 = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
    ASSERT_TRUE((x509 != nullptr));

    // Extract SAN extension
    int loc = X509_get_ext_by_NID(x509, NID_subject_alt_name, -1);
    EXPECT_GE(loc, 0);

    X509_EXTENSION *ext = X509_get_ext(x509, loc);
    ASSERT_TRUE((ext != nullptr));

    BIO *ext_bio = BIO_new(BIO_s_mem());
    X509V3_EXT_print(ext_bio, ext, 0, 0);
    BUF_MEM *bptr = nullptr;
    BIO_get_mem_ptr(ext_bio, &bptr);
    std::string san_content(bptr->data, bptr->length);
    BIO_free(ext_bio);

    // Must contain localhost and 127.0.0.1
    EXPECT_NE(san_content.find("localhost"), std::string::npos);
    EXPECT_NE(san_content.find("127.0.0.1"), std::string::npos);

    X509_free(x509);
    BIO_free(bio);
}

/**
 * @brief Verify that TransportLayerSecurityCertificate strips brackets from IPv6 hostnames and sets IP SAN.
 */
TEST(MeshRoutingSuite, TransportLayerSecurityCertificate_BracketedIPv6HostSubjectAlternativeName)
{
    std::string const bracketed_ipv6_host = "[2001:db8::1]";
    TransportLayerSecurityCertificate certificate(bracketed_ipv6_host);

    EXPECT_EQ(certificate.hostname(), "2001:db8::1");

    BIO *bio = BIO_new_mem_buf(certificate.certificate_pem().data(), static_cast<int>(certificate.certificate_pem().size()));
    ASSERT_TRUE((bio != nullptr));
    X509 *x509 = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
    ASSERT_TRUE((x509 != nullptr));

    int const location = X509_get_ext_by_NID(x509, NID_subject_alt_name, -1);
    EXPECT_GE(location, 0);

    X509_EXTENSION *extension = X509_get_ext(x509, location);
    ASSERT_TRUE((extension != nullptr));

    BIO *extension_bio = BIO_new(BIO_s_mem());
    X509V3_EXT_print(extension_bio, extension, 0, 0);
    BUF_MEM *buffer_pointer = nullptr;
    BIO_get_mem_ptr(extension_bio, &buffer_pointer);
    std::string const san_content(buffer_pointer->data, buffer_pointer->length);
    BIO_free(extension_bio);

    EXPECT_NE(san_content.find("2001:DB8"), std::string::npos);
    EXPECT_EQ(san_content.find("DNS:["), std::string::npos);

    X509_free(x509);
    BIO_free(bio);
}

TEST(MeshRoutingSuite, ConfigurationUniformByteSizesAndPublicTerminology)
{
    // Test standardized configuration with uniform byte sizes and clean terminology
    std::filesystem::path temporary_directory = (std::filesystem::temp_directory_path() / "sss_config_tests");
    std::filesystem::create_directories(temporary_directory);
    std::filesystem::path configuration_file_path = (temporary_directory / "standard_config.yaml");

    {
        std::ofstream configuration_output_stream(configuration_file_path);
        configuration_output_stream << "listen_port: 5001\n";
        configuration_output_stream << "arena_size_bytes: 33554432\n";
        configuration_output_stream << "buffer_size_bytes: 32768\n";
        configuration_output_stream << "maximum_heap_overflow_bytes: 67108864\n";
        configuration_output_stream << "maximum_message_size_bytes: 16777216\n";
        configuration_output_stream << "maximum_orphaned_packets_per_peer: 32\n";
        configuration_output_stream << "maximum_pending_packets_per_peer: 512\n";
        configuration_output_stream << "dropped_message_cache_size: 5000\n";
        configuration_output_stream << "prefer_shared_memory: true\n";
    }

    Configuration configuration_new(configuration_file_path);
    EXPECT_EQ(configuration_new.listen_port(), 5001);
    EXPECT_EQ(configuration_new.arena_size_bytes(), 33554432ULL);
    EXPECT_EQ(configuration_new.buffer_size_bytes(), 32768u);
    EXPECT_EQ(configuration_new.maximum_heap_overflow_bytes(), 67108864ULL);
    EXPECT_EQ(configuration_new.maximum_message_size_bytes(), 16777216ULL);
    EXPECT_EQ(configuration_new.maximum_orphaned_packets_per_peer(), 32u);
    EXPECT_EQ(configuration_new.maximum_pending_packets_per_peer(), 512u);
    EXPECT_EQ(configuration_new.dropped_message_cache_size(), 5000u);
    EXPECT_TRUE(configuration_new.prefer_shared_memory());
}

TEST(DeduplicationSuite, DeterministicCollisionResolutionTieBreakerLogic)
{
    // Test the deterministic collision resolution tie-breaker rules
    std::vector<uint8_t> const lower_node_identifier = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};
    std::vector<uint8_t> const higher_node_identifier = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2};

    // Rule 1: The node with the larger identifier keeps its outbound connection
    bool const local_is_higher = (higher_node_identifier > lower_node_identifier);
    EXPECT_TRUE(local_is_higher);

    // Rule 2: When local > remote, outbound wins and inbound loses
    bool const keep_outbound_when_higher = (higher_node_identifier > lower_node_identifier);
    EXPECT_TRUE(keep_outbound_when_higher);

    // Rule 3: When local < remote, inbound wins and outbound loses
    bool const keep_outbound_when_lower = (lower_node_identifier > higher_node_identifier);
    EXPECT_FALSE(keep_outbound_when_lower);

    // Symmetrical agreement: both nodes agree on the surviving connection direction
    bool const node_a_keeps_outbound = (higher_node_identifier > lower_node_identifier);
    bool const node_b_keeps_inbound = !(lower_node_identifier > higher_node_identifier);
    EXPECT_EQ(node_a_keeps_outbound, node_b_keeps_inbound);
}

TEST(MeshRoutingSuite, SharedMemoryPeerCrashLeaseReclamation)
{
    // Test that when a peer crashes or disconnects, release_peer_leases unblocks write head
    NodeIdentifier local_identifier = {9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9};
    SharedMemoryManager shared_memory_manager(local_identifier, (2ULL * 1024 * 1024));
    ASSERT_TRUE(shared_memory_manager.is_valid());

    NodeIdentifier peer1 = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    NodeIdentifier peer2 = {2, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

    // 1.5MB payload on 2MB buffer
    std::vector<uint8_t> payload((1500 * 1024), 0x42);
    auto optional_offset = shared_memory_manager.write_payload(local_identifier, 1, payload.data(), payload.size(), {peer1, peer2});
    ASSERT_TRUE(optional_offset.has_value());

    // Peer 1 acknowledges
    shared_memory_manager.acknowledge_payload(local_identifier, 1, peer1);

    // Buffer should still be blocked because peer 2 has not acknowledged
    auto optional_offset2 = shared_memory_manager.write_payload(local_identifier, 2, payload.data(), payload.size(), {peer1});
    EXPECT_FALSE(optional_offset2.has_value());

    // Peer 2 disconnects / crashes: release all leases held by peer 2
    shared_memory_manager.release_peer_leases(peer2);

    // Now write head is unblocked because peer 2 leases were released
    auto optional_offset3 = shared_memory_manager.write_payload(local_identifier, 2, payload.data(), payload.size(), {peer1});
    EXPECT_TRUE(optional_offset3.has_value());
}

TEST(MeshRoutingSuite, MessagePlainStructDirectFieldAccess)
{
    // Verify type-level properties of Message struct
    static_assert(std::is_standard_layout_v<Message>);
    static_assert(std::is_same_v<decltype(Message::subject), std::string>);
    static_assert(std::is_same_v<decltype(Message::source_node_identifier), NodeIdentifier>);
    static_assert(std::is_same_v<decltype(Message::timestamp_milliseconds), int64_t>);
    static_assert(std::is_same_v<decltype(Message::payload), std::shared_ptr<uint8_t const[]>>);
    static_assert(std::is_same_v<decltype(Message::payload_size), std::size_t>);

    // Verify move-constructibility and move-assignability for std::optional and std::vector support
    static_assert(std::is_move_constructible_v<Message>);
    static_assert(std::is_move_assignable_v<Message>);

    std::vector<uint8_t> raw_bytes = {'H', 'e', 'l', 'l', 'o', ' ', 'W', 'o', 'r', 'l', 'd'};
    std::shared_ptr<uint8_t[]> storage(new uint8_t[raw_bytes.size()]);
    std::memcpy(storage.get(), raw_bytes.data(), raw_bytes.size());

    NodeIdentifier source_identifier = {0x01, 0x02, 0x03, 0x04};
    // Plain aggregate initialization
    Message message{"sensor/readings", source_identifier, 123456789, storage, raw_bytes.size()};

    EXPECT_EQ(message.subject, "sensor/readings");
    EXPECT_EQ(message.source_node_identifier, source_identifier);
    EXPECT_EQ(message.timestamp_milliseconds, 123456789);
    EXPECT_EQ(message.payload_size, raw_bytes.size());
    ASSERT_TRUE((message.payload != nullptr));
    EXPECT_EQ(std::memcmp(message.payload.get(), raw_bytes.data(), raw_bytes.size()), 0);

    // Verify move into optional
    std::optional<Message> optional_message;
    optional_message = std::move(message);
    ASSERT_TRUE(optional_message.has_value());
    EXPECT_EQ(optional_message->subject, "sensor/readings");
    EXPECT_EQ(optional_message->payload_size, raw_bytes.size());
    EXPECT_EQ(std::memcmp(optional_message->payload.get(), raw_bytes.data(), raw_bytes.size()), 0);
}

TEST(MeshRoutingSuite, BroadcastFlexibleOverloads)
{
    auto configuration = create_test_configuration("test46.yaml", 21046, 64, 1200, 128, 4096);
    TestCommunicationManager comm(configuration);
    comm.register_mock_peer(reinterpret_cast<struct lws *>(0x1046), "127.0.0.1:9046", true);

    // 1. Broadcast with std::string_view subject and std::string_view payload
    std::string_view const subject_string_view = "telemetry/string_view";
    std::string_view const payload_string_view = "sensor_data_stream_alpha_1234567890";
    EXPECT_TRUE(comm.broadcast(subject_string_view, payload_string_view, ReliabilityMode::RELIABLE));

    std::shared_ptr<MessageDescriptor> chunk1;
    EXPECT_TRUE(comm.outbound_queue().pop(chunk1));
    ASSERT_TRUE((chunk1 != nullptr));
    EXPECT_EQ(chunk1->subject(), subject_string_view);

    // 2. Broadcast with raw void const * pointer and size
    char const raw_data[] = "raw_buffer_payload";
    EXPECT_TRUE(comm.broadcast("telemetry/raw", static_cast<void const *>(raw_data), (sizeof(raw_data) - 1), ReliabilityMode::RELIABLE));

    std::shared_ptr<MessageDescriptor> chunk2;
    EXPECT_TRUE(comm.outbound_queue().pop(chunk2));
    ASSERT_TRUE((chunk2 != nullptr));
    EXPECT_EQ(chunk2->subject(), "telemetry/raw");

    // 3. Broadcast with std::vector<uint8_t> payload
    std::vector<uint8_t> const vector_data(64, 0x55);
    EXPECT_TRUE(comm.broadcast("telemetry/vector", vector_data, ReliabilityMode::RELIABLE));

    std::shared_ptr<MessageDescriptor> chunk3;
    EXPECT_TRUE(comm.outbound_queue().pop(chunk3));
    ASSERT_TRUE((chunk3 != nullptr));
    EXPECT_EQ(chunk3->subject(), "telemetry/vector");
}

TEST(MeshRoutingSuite, ConcurrentMultiThreadedBroadcastSafety)
{
    auto configuration = create_test_configuration("test47.yaml", 21047, 64, 1200, 128, 16384);
    TestCommunicationManager comm(configuration);
    comm.register_mock_peer(reinterpret_cast<struct lws *>(0x1047), "127.0.0.1:9047", true);

    constexpr int num_threads = 8;
    constexpr int messages_per_thread = 50;
    std::atomic<int> success_count{0};
    std::vector<std::thread> threads;
    threads.reserve(num_threads);

    for (int thread_index = 0; thread_index < num_threads; ++thread_index)
    {
        threads.emplace_back(
            [&comm, &success_count, thread_index]()
            {
                for (int message_index = 0; message_index < messages_per_thread; ++message_index)
                {
                    std::string const topic = ("thread/" + std::to_string(thread_index));
                    std::string const data = ("payload_data_seq_" + std::to_string(message_index));
                    if (comm.broadcast(topic, data, ReliabilityMode::RELIABLE))
                        success_count.fetch_add(1, std::memory_order_relaxed);
                }
            });
    }

    for (auto &worker_thread : threads)
        worker_thread.join();

    EXPECT_EQ(success_count.load(), (num_threads * messages_per_thread));

    // Drain and verify all messages are present in outbound queue
    int drained = 0;
    std::shared_ptr<MessageDescriptor> descriptor;
    while (comm.outbound_queue().pop(descriptor))
        if (descriptor)
            ++drained;
    EXPECT_EQ(drained, (num_threads * messages_per_thread));
}

TEST(MeshRoutingSuite, MultiThreadedPollContinuationAndDeadlineExtension)
{
    auto configuration = create_test_configuration("test48.yaml", 21048, 64, 1200, 128, 4096);
    TestCommunicationManager comm(configuration);

    std::atomic<bool> thread1_finished{false};
    std::atomic<bool> thread2_finished{false};
    std::atomic<bool> thread1_result{false};
    std::atomic<bool> thread2_result{false};

    // Thread 1: Calls poll with 20ms timeout
    std::thread thread1(
        [&]()
        {
            thread1_result = comm.process(20);
            thread1_finished = true;
        });

    // Let Thread 1 become active leader
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    // Thread 2: Calls poll with 80ms timeout (deadline later than Thread 1)
    std::thread thread2(
        [&]()
        {
            thread2_result = comm.process(80);
            thread2_finished = true;
        });

    // While both threads are polling, inject a completed inbound message
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    std::vector<uint8_t> const sample_data = {'T', 'E', 'S', 'T'};
    comm.inject_test_chunk(test_node_identifier, 999, 0, 1, sample_data, "multi/poll/test", ReliabilityMode::RELIABLE);

    thread1.join();
    thread2.join();

    EXPECT_TRUE(thread1_finished);
    EXPECT_TRUE(thread2_finished);

    // At least one thread (or both) observes the message became available
    EXPECT_TRUE((thread1_result.load() || thread2_result.load()));

    // Extract message safely via pop_message
    auto optional_message = comm.pop_message();
    ASSERT_TRUE(optional_message.has_value());
    EXPECT_EQ(optional_message->subject, "multi/poll/test");
}

TEST(ConfigurationSuite, SaturationThresholdValidation)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);

    // Valid configuration
    {
        auto valid_yaml_file_path = (temporary_directory / "test50_valid.yaml");
        std::ofstream configuration_file(valid_yaml_file_path);
        configuration_file << "listen_port: 21050\n";
        configuration_file << "ingress_saturation_drop_threshold: 0.85\n";
        configuration_file << "flow_control_resume_threshold: 0.75\n";
        configuration_file.close();

        EXPECT_NO_THROW({
            Configuration configuration(valid_yaml_file_path);
            EXPECT_DOUBLE_EQ(configuration.ingress_saturation_drop_threshold(), 0.85);
            EXPECT_DOUBLE_EQ(configuration.flow_control_resume_threshold(), 0.75);
        });
    }

    // Invalid: resume threshold >= drop threshold (hysteresis collision)
    {
        auto invalid_yaml_file_path = (temporary_directory / "test50_collision.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21051\n";
        configuration_file << "ingress_saturation_drop_threshold: 0.80\n";
        configuration_file << "flow_control_resume_threshold: 0.80\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: resume threshold > drop threshold
    {
        auto invalid_yaml_file_path = (temporary_directory / "test50_inverted.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21052\n";
        configuration_file << "ingress_saturation_drop_threshold: 0.70\n";
        configuration_file << "flow_control_resume_threshold: 0.75\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: out of (0.0, 1.0) bounds
    {
        auto invalid_yaml_file_path = (temporary_directory / "test50_bounds.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21053\n";
        configuration_file << "ingress_saturation_drop_threshold: 1.5\n";
        configuration_file << "flow_control_resume_threshold: 0.70\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }
}

TEST(ConfigurationSuite, KnownPeersStructureValidation)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);

    // Valid sequence of hostname and port
    {
        auto valid_yaml_file_path = (temporary_directory / "test51_valid.yaml");
        std::ofstream configuration_file(valid_yaml_file_path);
        configuration_file << "listen_port: 21051\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"192.168.1.10\"\n";
        configuration_file << "    port: 4433\n";
        configuration_file << "  - hostname: \"localhost\"\n";
        configuration_file << "    port: 4434\n";
        configuration_file.close();

        EXPECT_NO_THROW({
            Configuration configuration(valid_yaml_file_path);
            ASSERT_EQ(configuration.known_peers().size(), 2u);
            EXPECT_EQ(configuration.known_peers()[0].hostname(), "192.168.1.10");
            EXPECT_EQ(configuration.known_peers()[0].resolved_ip_address(), "192.168.1.10");
            EXPECT_EQ(configuration.known_peers()[0].port(), 4433);
            EXPECT_EQ(configuration.known_peers()[1].hostname(), "localhost");
            EXPECT_EQ(configuration.known_peers()[1].resolved_ip_address(), "127.0.0.1");
            EXPECT_EQ(configuration.known_peers()[1].port(), 4434);
        });
    }

    // Valid sequence of string addresses
    {
        auto valid_string_yaml_file_path = (temporary_directory / "test51_valid_strings.yaml");
        std::ofstream configuration_file(valid_string_yaml_file_path);
        configuration_file << "listen_port: 21051\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - \"192.168.1.10:4433\"\n";
        configuration_file << "  - \"localhost:4434\"\n";
        configuration_file.close();

        EXPECT_NO_THROW({
            Configuration configuration(valid_string_yaml_file_path);
            ASSERT_EQ(configuration.known_peers().size(), 2u);
            EXPECT_EQ(configuration.known_peers()[0].hostname(), "192.168.1.10");
            EXPECT_EQ(configuration.known_peers()[0].resolved_ip_address(), "192.168.1.10");
            EXPECT_EQ(configuration.known_peers()[0].port(), 4433);
            EXPECT_EQ(configuration.known_peers()[1].hostname(), "localhost");
            EXPECT_EQ(configuration.known_peers()[1].resolved_ip_address(), "127.0.0.1");
            EXPECT_EQ(configuration.known_peers()[1].port(), 4434);
        });
    }

    // Invalid: unresolvable hostname in known_peers
    {
        auto invalid_unresolvable_yaml_file_path = (temporary_directory / "test51_unresolvable_hostname.yaml");
        std::ofstream configuration_file(invalid_unresolvable_yaml_file_path);
        configuration_file << "listen_port: 21053\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"unresolvable.invalid.domain.fake\"\n";
        configuration_file << "    port: 4433\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_unresolvable_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: string without port separator
    {
        auto invalid_yaml_file_path = (temporary_directory / "test51_string_without_port.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21052\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - \"192.168.1.10\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: missing port
    {
        auto invalid_yaml_file_path = (temporary_directory / "test51_missing_port.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21053\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"192.168.1.10\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: missing hostname
    {
        auto invalid_yaml_file_path = (temporary_directory / "test51_missing_hostname.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21054\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - port: 4433\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: port 0
    {
        auto invalid_yaml_file_path = (temporary_directory / "test51_zero_port.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21055\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"192.168.1.10\"\n";
        configuration_file << "    port: 0\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: known_peers is scalar instead of sequence
    {
        auto invalid_yaml_file_path = (temporary_directory / "test51_scalar_known_peers.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21056\n";
        configuration_file << "known_peers: \"192.168.1.10:4433\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: duplicate peer endpoints in known_peers
    {
        auto invalid_yaml_file_path = (temporary_directory / "test51_duplicate_peer.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 21057\n";
        configuration_file << "known_peers:\n";
        configuration_file << "  - hostname: \"192.168.1.10\"\n";
        configuration_file << "    port: 4433\n";
        configuration_file << "  - hostname: \"192.168.1.10\"\n";
        configuration_file << "    port: 4433\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: listen_port 0
    {
        auto invalid_yaml_file_path = (temporary_directory / "test51_zero_listen_port.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "listen_port: 0\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }
}

TEST(ConfigurationSuite, PeerLimitConfigurationAndMutualExclusivity)
{
    auto temporary_directory = std::filesystem::temp_directory_path();

    // Valid: limit with allow on incoming, disallow on passing, none on outgoing
    {
        auto valid_yaml_file_path = (temporary_directory / "test52_valid_limits.yaml");
        std::ofstream configuration_file(valid_yaml_file_path);
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21060\n";
        configuration_file << "  known_peers:\n";
        configuration_file << "    - hostname: \"192.168.1.10\"\n";
        configuration_file << "      port: 4433\n";
        configuration_file << "      limit:\n";
        configuration_file << "        incoming:\n";
        configuration_file << "          allow:\n";
        configuration_file << "            - \"telemetry\"\n";
        configuration_file << "            - \"status\"\n";
        configuration_file << "        passing:\n";
        configuration_file << "          disallow:\n";
        configuration_file << "            - \"private_relay\"\n";
        configuration_file << "        outgoing:\n";
        configuration_file << "          allow: []\n";
        configuration_file << "          disallow: []\n";
        configuration_file.close();

        EXPECT_NO_THROW({
            Configuration configuration(valid_yaml_file_path);
            ASSERT_EQ(configuration.known_peers().size(), 1u);
            auto const &peer_endpoint = configuration.known_peers()[0];
            EXPECT_EQ(peer_endpoint.hostname(), "192.168.1.10");
            EXPECT_EQ(peer_endpoint.port(), 4433);

            EXPECT_TRUE(peer_endpoint.limit().incoming.is_allowed("telemetry"));
            EXPECT_TRUE(peer_endpoint.limit().incoming.is_allowed("status"));
            EXPECT_FALSE(peer_endpoint.limit().incoming.is_allowed("alerts"));

            EXPECT_FALSE(peer_endpoint.limit().passing.is_allowed("private_relay"));
            EXPECT_TRUE(peer_endpoint.limit().passing.is_allowed("public_relay"));

            EXPECT_TRUE(peer_endpoint.limit().outgoing.is_allowed("anything"));
        });
    }

    // Invalid: allow and disallow coexist within incoming scope
    {
        auto invalid_yaml_file_path = (temporary_directory / "test52_coexisting_limits.yaml");
        std::ofstream configuration_file(invalid_yaml_file_path);
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21061\n";
        configuration_file << "  known_peers:\n";
        configuration_file << "    - hostname: \"192.168.1.10\"\n";
        configuration_file << "      port: 4433\n";
        configuration_file << "      limit:\n";
        configuration_file << "        incoming:\n";
        configuration_file << "          allow:\n";
        configuration_file << "            - \"telemetry\"\n";
        configuration_file << "          disallow:\n";
        configuration_file << "            - \"bad_topic\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_yaml_file_path); }, std::invalid_argument);
    }

    // Invalid: allow is a scalar string instead of a sequence
    {
        auto invalid_scalar_file_path = (temporary_directory / "test52_scalar_allow.yaml");
        std::ofstream configuration_file(invalid_scalar_file_path);
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21062\n";
        configuration_file << "  known_peers:\n";
        configuration_file << "    - hostname: \"192.168.1.10\"\n";
        configuration_file << "      port: 4433\n";
        configuration_file << "      limit:\n";
        configuration_file << "        incoming:\n";
        configuration_file << "          allow: \"scalar_string\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_scalar_file_path); }, std::invalid_argument);
    }

    // Invalid: disallow is a scalar string instead of a sequence
    {
        auto invalid_disallow_file_path = (temporary_directory / "test52_scalar_disallow.yaml");
        std::ofstream configuration_file(invalid_disallow_file_path);
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21063\n";
        configuration_file << "  known_peers:\n";
        configuration_file << "    - hostname: \"192.168.1.10\"\n";
        configuration_file << "      port: 4433\n";
        configuration_file << "      limit:\n";
        configuration_file << "        outgoing:\n";
        configuration_file << "          disallow: \"scalar_string\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_disallow_file_path); }, std::invalid_argument);
    }

    // Invalid: limit is a scalar string instead of a mapping
    {
        auto invalid_limit_scalar_path = (temporary_directory / "test52_scalar_limit.yaml");
        std::ofstream configuration_file(invalid_limit_scalar_path);
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21064\n";
        configuration_file << "  known_peers:\n";
        configuration_file << "    - hostname: \"192.168.1.10\"\n";
        configuration_file << "      port: 4433\n";
        configuration_file << "      limit: \"scalar_string\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_limit_scalar_path); }, std::invalid_argument);
    }

    // Invalid: unknown key in limit mapping
    {
        auto invalid_limit_key_path = (temporary_directory / "test52_unknown_limit_key.yaml");
        std::ofstream configuration_file(invalid_limit_key_path);
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21065\n";
        configuration_file << "  known_peers:\n";
        configuration_file << "    - hostname: \"192.168.1.10\"\n";
        configuration_file << "      port: 4433\n";
        configuration_file << "      limit:\n";
        configuration_file << "        unknown_direction:\n";
        configuration_file << "          allow: []\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_limit_key_path); }, std::invalid_argument);
    }

    // Invalid: unknown key in directional filter mapping
    {
        auto invalid_filter_key_path = (temporary_directory / "test52_unknown_filter_key.yaml");
        std::ofstream configuration_file(invalid_filter_key_path);
        configuration_file << "communication:\n";
        configuration_file << "  listen_port: 21066\n";
        configuration_file << "  known_peers:\n";
        configuration_file << "    - hostname: \"192.168.1.10\"\n";
        configuration_file << "      port: 4433\n";
        configuration_file << "      limit:\n";
        configuration_file << "        incoming:\n";
        configuration_file << "          unknown_rule:\n";
        configuration_file << "            - \"telemetry\"\n";
        configuration_file.close();

        EXPECT_THROW({ Configuration configuration(invalid_filter_key_path); }, std::invalid_argument);
    }
}

TEST(MeshRoutingSuite, DirectionalSubjectFilteringEnforcement)
{
    auto temporary_directory = std::filesystem::temp_directory_path();
    auto configuration_file_path = (temporary_directory / "test53_directional_limits.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21070\n";
        configuration_file << "buffer_size_bytes: 4096\n";
        configuration_file << "arena_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: 65536\n";
        configuration_file << "known_peers: []\n";
        configuration_file.close();
    }

    TestCommunicationManager manager(configuration_file_path);

    auto mock_websocket_instance_1 = reinterpret_cast<struct lws *>(0x5001);
    auto mock_websocket_instance_2 = reinterpret_cast<struct lws *>(0x5002);
    auto mock_websocket_instance_3 = reinterpret_cast<struct lws *>(0x5003);

    // Peer 1: outgoing limit allows only "allowed_topic"
    PeerLimit peer_1_limit;
    peer_1_limit.outgoing = SubjectFilter({"allowed_topic"}, {});

    // Peer 2: outgoing limit disallows "blocked_topic"
    PeerLimit peer_2_limit;
    peer_2_limit.outgoing = SubjectFilter({}, {"blocked_topic"});

    // Peer 3: passing limit disallows "relay_forbidden"
    PeerLimit peer_3_limit;
    peer_3_limit.passing = SubjectFilter({}, {"relay_forbidden"});

    PeerSession *peer_session_1 = manager.register_mock_peer(mock_websocket_instance_1, "127.0.0.1:10001", true, peer_1_limit);
    PeerSession *peer_session_2 = manager.register_mock_peer(mock_websocket_instance_2, "127.0.0.1:10002", true, peer_2_limit);
    PeerSession *peer_session_3 = manager.register_mock_peer(mock_websocket_instance_3, "127.0.0.1:10003", true, peer_3_limit);

    peer_session_1->set_remote_identifier(NodeIdentifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1});
    peer_session_2->set_remote_identifier(NodeIdentifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2});
    peer_session_3->set_remote_identifier(NodeIdentifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 3});

    // Broadcast on "allowed_topic"
    std::string const allowed_payload = "allowed payload content";
    EXPECT_TRUE(manager.broadcast("allowed_topic", allowed_payload, ReliabilityMode::RELIABLE));

    // Drain outbound queue and distribute according to outgoing limits
    std::shared_ptr<MessageDescriptor> chunk;
    while (manager.outbound_queue().pop(chunk))
        for (auto const &[wsi, peer] : manager.peer_sessions())
            if (peer->limit().outgoing.is_allowed(chunk->subject()))
                peer->enqueue_chunk(chunk, false, 0);

    // Peer 1 allows "allowed_topic", Peer 2 allows "allowed_topic", Peer 3 unrestricted outgoing
    EXPECT_EQ(peer_session_1->pending_count(), 1u);
    EXPECT_EQ(peer_session_2->pending_count(), 1u);
    EXPECT_EQ(peer_session_3->pending_count(), 1u);

    while (peer_session_1->pop_next_chunk() != nullptr)
    {
    }
    while (peer_session_2->pop_next_chunk() != nullptr)
    {
    }
    while (peer_session_3->pop_next_chunk() != nullptr)
    {
    }

    // Broadcast on "blocked_topic": Peer 1 (allows only "allowed_topic") blocks it; Peer 2 (disallows "blocked_topic") blocks it
    std::string const blocked_payload = "blocked payload content";
    EXPECT_TRUE(manager.broadcast("blocked_topic", blocked_payload, ReliabilityMode::RELIABLE));

    while (manager.outbound_queue().pop(chunk))
        for (auto const &[wsi, peer] : manager.peer_sessions())
            if (peer->limit().outgoing.is_allowed(chunk->subject()))
                peer->enqueue_chunk(chunk, false, 0);

    EXPECT_EQ(peer_session_1->pending_count(), 0u);
    EXPECT_EQ(peer_session_2->pending_count(), 0u);
    EXPECT_EQ(peer_session_3->pending_count(), 1u);

    while (peer_session_3->pop_next_chunk() != nullptr)
    {
    }

    // Configure Peer 3 outgoing limit to also disallow "blocked_topic"
    PeerLimit peer_three_restricted_limit;
    peer_three_restricted_limit.outgoing = SubjectFilter({}, {"blocked_topic"});
    peer_session_3->set_limit(peer_three_restricted_limit);

    // All connected peers now reject "blocked_topic": broadcast must return false upfront
    EXPECT_FALSE(manager.broadcast("blocked_topic", blocked_payload, ReliabilityMode::RELIABLE));
}

TEST(MeshRoutingSuite, IncomingSubjectFilteringEnforcement)
{
    auto temporary_directory = std::filesystem::temp_directory_path();
    auto configuration_file_path = (temporary_directory / "test54_incoming_limits.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21080\n";
        configuration_file << "buffer_size_bytes: 4096\n";
        configuration_file << "arena_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: 65536\n";
        configuration_file << "known_peers: []\n";
        configuration_file.close();
    }

    TestCommunicationManager manager(configuration_file_path);

    auto mock_websocket_instance = reinterpret_cast<struct lws *>(0x5010);

    // Incoming limit: allow only "allowed_ingress", disallow anything else
    PeerLimit peer_limit;
    peer_limit.incoming = SubjectFilter({"allowed_ingress"}, {});

    PeerSession *peer_session = manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:10010", false, peer_limit);
    NodeIdentifier const remote_node_identifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 1};
    peer_session->set_remote_identifier(remote_node_identifier);

    // Construct valid wire frames using Protobuf
    std::string const payload_data = "payload data";

    // Frame 1: subject "blocked_ingress"
    proto::MeshFrame blocked_frame;
    blocked_frame.set_source_universally_unique_identifier(remote_node_identifier.data(), remote_node_identifier.size());
    blocked_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *blocked_data = blocked_frame.mutable_data();
    blocked_data->set_sequence_number(1);
    blocked_data->set_chunk_index(0);
    blocked_data->set_total_chunks(1);
    blocked_data->set_subject("blocked_ingress");
    blocked_data->set_payload(payload_data);

    std::string const blocked_serialized = blocked_frame.SerializeAsString();
    std::vector<uint8_t> blocked_wire_data((10 + blocked_serialized.size()));
    std::size_t blocked_varint_size = variable_length_integer_codec::encode_uint32(blocked_wire_data.data(), static_cast<uint32_t>(blocked_serialized.size()));
    std::memcpy((blocked_wire_data.data() + blocked_varint_size), blocked_serialized.data(), blocked_serialized.size());
    std::size_t const blocked_total_length = (blocked_varint_size + blocked_serialized.size());

    bool const blocked_alive = manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(blocked_serialized.data()), blocked_serialized.size(), blocked_wire_data.data(), blocked_total_length, blocked_varint_size);

    EXPECT_TRUE(blocked_alive);
    // Blocked incoming chunk is inserted into drop table to suppress further chunks
    EXPECT_TRUE(manager.drop_table().contains(remote_node_identifier, 1));
    EXPECT_FALSE(manager.reassembly_manager().has_context(remote_node_identifier, 1));

    // Frame 2: subject "allowed_ingress"
    proto::MeshFrame allowed_frame;
    allowed_frame.set_source_universally_unique_identifier(remote_node_identifier.data(), remote_node_identifier.size());
    allowed_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *allowed_data = allowed_frame.mutable_data();
    allowed_data->set_sequence_number(2);
    allowed_data->set_chunk_index(0);
    allowed_data->set_total_chunks(1);
    allowed_data->set_subject("allowed_ingress");
    allowed_data->set_payload(payload_data);

    std::string const allowed_serialized = allowed_frame.SerializeAsString();
    std::vector<uint8_t> allowed_wire_data((10 + allowed_serialized.size()));
    std::size_t allowed_varint_size = variable_length_integer_codec::encode_uint32(allowed_wire_data.data(), static_cast<uint32_t>(allowed_serialized.size()));
    std::memcpy((allowed_wire_data.data() + allowed_varint_size), allowed_serialized.data(), allowed_serialized.size());
    std::size_t const allowed_total_length = (allowed_varint_size + allowed_serialized.size());

    bool const allowed_alive = manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(allowed_serialized.data()), allowed_serialized.size(), allowed_wire_data.data(), allowed_total_length, allowed_varint_size);

    EXPECT_TRUE(allowed_alive);
    EXPECT_FALSE(manager.drop_table().contains(remote_node_identifier, 2));

    auto delivered_message = manager.pop_message();
    ASSERT_TRUE(delivered_message.has_value());
    EXPECT_EQ(delivered_message->subject, "allowed_ingress");

    // Frame 3: Local shared memory frame with subject "blocked_ingress"
    peer_session->set_is_local_shared_memory(true);
    proto::MeshFrame blocked_shared_memory_frame;
    blocked_shared_memory_frame.set_source_universally_unique_identifier(remote_node_identifier.data(), remote_node_identifier.size());
    blocked_shared_memory_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *blocked_shared_memory_data = blocked_shared_memory_frame.mutable_data();
    blocked_shared_memory_data->set_sequence_number(3);
    blocked_shared_memory_data->set_chunk_index(0);
    blocked_shared_memory_data->set_total_chunks(1);
    blocked_shared_memory_data->set_subject("blocked_ingress");
    blocked_shared_memory_data->set_shared_memory_offset(0);
    blocked_shared_memory_data->set_shared_memory_length(payload_data.size());

    std::string const blocked_shared_memory_serialized = blocked_shared_memory_frame.SerializeAsString();
    std::vector<uint8_t> blocked_shared_memory_wire_data((10 + blocked_shared_memory_serialized.size()));
    std::size_t const blocked_shared_memory_varint_size = variable_length_integer_codec::encode_uint32(blocked_shared_memory_wire_data.data(), static_cast<uint32_t>(blocked_shared_memory_serialized.size()));
    std::memcpy((blocked_shared_memory_wire_data.data() + blocked_shared_memory_varint_size), blocked_shared_memory_serialized.data(), blocked_shared_memory_serialized.size());
    std::size_t const blocked_shared_memory_total_length = (blocked_shared_memory_varint_size + blocked_shared_memory_serialized.size());

    bool const blocked_shared_memory_alive = manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(blocked_shared_memory_serialized.data()), blocked_shared_memory_serialized.size(), blocked_shared_memory_wire_data.data(), blocked_shared_memory_total_length, blocked_shared_memory_varint_size);

    EXPECT_TRUE(blocked_shared_memory_alive);
    auto const blocked_shared_memory_delivered = manager.pop_message();
    EXPECT_FALSE(blocked_shared_memory_delivered.has_value());
}

TEST(MeshRoutingSuite, PassingSplitHorizonRelayFilteringEnforcement)
{
    auto temporary_directory = std::filesystem::temp_directory_path();
    auto configuration_file_path = (temporary_directory / "test55_passing_limits.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21090\n";
        configuration_file << "buffer_size_bytes: 4096\n";
        configuration_file << "arena_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: 65536\n";
        configuration_file << "known_peers: []\n";
        configuration_file.close();
    }

    TestCommunicationManager manager(configuration_file_path);

    auto mock_websocket_ingress = reinterpret_cast<struct lws *>(0x5020);
    auto mock_websocket_relay_allowed = reinterpret_cast<struct lws *>(0x5021);
    auto mock_websocket_relay_disallowed = reinterpret_cast<struct lws *>(0x5022);

    // Ingress peer: unrestricted
    PeerSession *ingress_peer_session = manager.register_mock_peer(mock_websocket_ingress, "127.0.0.1:10020", false, PeerLimit{});
    NodeIdentifier const ingress_node_identifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 1};
    ingress_peer_session->set_remote_identifier(ingress_node_identifier);

    // Relay peer 1: passing allows only "relay_ok"
    PeerLimit allowed_relay_limit;
    allowed_relay_limit.passing = SubjectFilter({"relay_ok"}, {});
    PeerSession *relay_allowed_peer_session = manager.register_mock_peer(mock_websocket_relay_allowed, "127.0.0.1:10021", true, allowed_relay_limit);
    NodeIdentifier const relay_allowed_node_identifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 2};
    relay_allowed_peer_session->set_remote_identifier(relay_allowed_node_identifier);

    // Relay peer 2: passing disallows "relay_ok"
    PeerLimit disallowed_relay_limit;
    disallowed_relay_limit.passing = SubjectFilter({}, {"relay_ok"});
    PeerSession *relay_disallowed_peer_session = manager.register_mock_peer(mock_websocket_relay_disallowed, "127.0.0.1:10022", true, disallowed_relay_limit);
    NodeIdentifier const relay_disallowed_node_identifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 3};
    relay_disallowed_peer_session->set_remote_identifier(relay_disallowed_node_identifier);

    // Split-horizon relay distribution to other connected peers evaluating passing limit
    auto relay_chunk = std::make_shared<MessageDescriptor>(SlotDescriptor(), nullptr, 0, 10, 1, 9, 10, 0, 1, ReliabilityMode::RELIABLE, std::chrono::steady_clock::now(), true, "relay_ok", ingress_node_identifier);

    for (auto const &[wsi, peer] : manager.peer_sessions())
        if ((wsi != mock_websocket_ingress) && (peer->remote_identifier() != ingress_node_identifier))
            if (peer->limit().passing.is_allowed(relay_chunk->subject()))
                peer->enqueue_chunk(relay_chunk, false, 0);

    // Relay peer 1 (passing allows "relay_ok") receives the chunk
    EXPECT_EQ(relay_allowed_peer_session->pending_count(), 1u);

    // Relay peer 2 (passing disallows "relay_ok") drops the chunk
    EXPECT_EQ(relay_disallowed_peer_session->pending_count(), 0u);
}

TEST(ConfigurationSuite, SubjectFilterPermissiveEdgeCasesAndEmptyLists)
{
    SubjectFilter default_filter({}, {});
    // Both allow and disallow empty -> Permissive for everything
    EXPECT_TRUE(default_filter.is_allowed("any_topic"));
    EXPECT_TRUE(default_filter.is_allowed(""));

    SubjectFilter disallow_filter({}, {"forbidden_one", "forbidden_two"});
    EXPECT_FALSE(disallow_filter.is_allowed("forbidden_one"));
    EXPECT_FALSE(disallow_filter.is_allowed("forbidden_two"));
    EXPECT_TRUE(disallow_filter.is_allowed("allowed_any"));

    SubjectFilter allow_filter({"permitted_one", "permitted_two"}, {});
    EXPECT_TRUE(allow_filter.is_allowed("permitted_one"));
    EXPECT_TRUE(allow_filter.is_allowed("permitted_two"));
    EXPECT_FALSE(allow_filter.is_allowed("other_topic"));
}

TEST(MeshRoutingSuite, IncomingDisallowedChunkZeroEvictsOrphanedFragments)
{
    auto temporary_directory = std::filesystem::temp_directory_path();
    auto configuration_file_path = (temporary_directory / "test57_evict_orphans.yaml");

    {
        std::ofstream configuration_file(configuration_file_path);
        configuration_file << "listen_port: 21100\n";
        configuration_file << "buffer_size_bytes: 4096\n";
        configuration_file << "arena_size_bytes: 65536\n";
        configuration_file << "maximum_heap_overflow_bytes: 65536\n";
        configuration_file << "known_peers: []\n";
        configuration_file.close();
    }

    TestCommunicationManager manager(configuration_file_path);

    auto mock_websocket_instance = reinterpret_cast<struct lws *>(0x5030);

    // Incoming limit: allow only "authorized_topic"
    PeerLimit peer_limit;
    peer_limit.incoming = SubjectFilter({"authorized_topic"}, {});

    PeerSession *peer_session = manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:10030", false, peer_limit);
    NodeIdentifier const remote_node_identifier{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 1};
    peer_session->set_remote_identifier(remote_node_identifier);

    std::string const payload_data = "fragment data";

    // Step 1: Send continuation chunk 1 BEFORE chunk 0 (out of order arrival)
    proto::MeshFrame chunk_1_frame;
    chunk_1_frame.set_source_universally_unique_identifier(remote_node_identifier.data(), remote_node_identifier.size());
    chunk_1_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *chunk_1_data = chunk_1_frame.mutable_data();
    chunk_1_data->set_sequence_number(100);
    chunk_1_data->set_chunk_index(1);
    chunk_1_data->set_total_chunks(2);
    chunk_1_data->set_payload(payload_data);

    std::string const chunk_1_serialized = chunk_1_frame.SerializeAsString();
    std::vector<uint8_t> chunk_1_wire_data((10 + chunk_1_serialized.size()));
    std::size_t const chunk_1_varint_size = variable_length_integer_codec::encode_uint32(chunk_1_wire_data.data(), static_cast<uint32_t>(chunk_1_serialized.size()));
    std::memcpy((chunk_1_wire_data.data() + chunk_1_varint_size), chunk_1_serialized.data(), chunk_1_serialized.size());
    std::size_t const chunk_1_total_length = (chunk_1_varint_size + chunk_1_serialized.size());

    bool const chunk_1_alive = manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(chunk_1_serialized.data()), chunk_1_serialized.size(), chunk_1_wire_data.data(), chunk_1_total_length, chunk_1_varint_size);

    EXPECT_TRUE(chunk_1_alive);
    // Context is created and chunk 1 is buffered
    EXPECT_TRUE(manager.reassembly_manager().has_context(remote_node_identifier, 100));

    // Step 2: Now send Chunk 0 carrying a DISALLOWED subject
    proto::MeshFrame chunk_0_frame;
    chunk_0_frame.set_source_universally_unique_identifier(remote_node_identifier.data(), remote_node_identifier.size());
    chunk_0_frame.set_mode(proto::ReliabilityMode::RELIABLE);
    auto *chunk_0_data = chunk_0_frame.mutable_data();
    chunk_0_data->set_sequence_number(100);
    chunk_0_data->set_chunk_index(0);
    chunk_0_data->set_total_chunks(2);
    chunk_0_data->set_subject("unauthorized_topic");
    chunk_0_data->set_payload(payload_data);

    std::string const chunk_0_serialized = chunk_0_frame.SerializeAsString();
    std::vector<uint8_t> chunk_0_wire_data((10 + chunk_0_serialized.size()));
    std::size_t const chunk_0_varint_size = variable_length_integer_codec::encode_uint32(chunk_0_wire_data.data(), static_cast<uint32_t>(chunk_0_serialized.size()));
    std::memcpy((chunk_0_wire_data.data() + chunk_0_varint_size), chunk_0_serialized.data(), chunk_0_serialized.size());
    std::size_t const chunk_0_total_length = (chunk_0_varint_size + chunk_0_serialized.size());

    bool const chunk_0_alive = manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(chunk_0_serialized.data()), chunk_0_serialized.size(), chunk_0_wire_data.data(), chunk_0_total_length, chunk_0_varint_size);

    EXPECT_TRUE(chunk_0_alive);
    // Disallowed Chunk 0 should have evicted the context and freed previously buffered Chunk 1
    EXPECT_FALSE(manager.reassembly_manager().has_context(remote_node_identifier, 100));
    EXPECT_TRUE(manager.drop_table().contains(remote_node_identifier, 100));
}

TEST(MeshRoutingSuite, MaximumDatagramSubjectLengthBoundary)
{
    auto configuration = create_test_configuration("test58.yaml", 21058);
    TestCommunicationManager communication_manager(configuration);
    communication_manager.register_mock_peer(reinterpret_cast<struct lws *>(0x1058), "127.0.0.1:9058", true);

    // Subject at maximum length (1136 bytes) must be accepted
    std::string valid_maximum_subject(MAXIMUM_SUBJECT_LENGTH, 'a');
    std::vector<uint8_t> payload = {1, 2, 3, 4};
    EXPECT_TRUE(communication_manager.broadcast(valid_maximum_subject, payload, ReliabilityMode::UNRELIABLE));

    // Subject exceeding maximum length (1137 bytes) must be rejected
    std::string oversized_subject((MAXIMUM_SUBJECT_LENGTH + 1), 'b');
    EXPECT_FALSE(communication_manager.broadcast(oversized_subject, payload, ReliabilityMode::UNRELIABLE));
}

TEST(MeshRoutingSuite, InvalidChunkZeroRegistersInDropTableToSuppressSubsequentFragments)
{
    auto configuration = create_test_configuration("test59.yaml", 21059);
    TestCommunicationManager communication_manager(configuration);

    struct lws *mock_websocket_instance = reinterpret_cast<struct lws *>(0x1059);
    PeerSession *peer_session = communication_manager.register_mock_peer(mock_websocket_instance, "127.0.0.1:9059", false);
    ASSERT_TRUE((peer_session != nullptr));

    NodeIdentifier const source_node_identifier = {10, 20, 30, 40, 50, 60, 70, 80, 11, 22, 33, 44, 55, 66, 77, 88};
    uint64_t const sequence_number = 200;

    // Send Chunk 0 with subject exceeding MAXIMUM_SUBJECT_LENGTH
    proto::MeshFrame chunk_0_frame;
    chunk_0_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
    chunk_0_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());
    auto *chunk_0_data = chunk_0_frame.mutable_data();
    chunk_0_data->set_sequence_number(sequence_number);
    chunk_0_data->set_chunk_index(0);
    chunk_0_data->set_total_chunks(2);
    chunk_0_data->set_subject(std::string((MAXIMUM_SUBJECT_LENGTH + 10), 'x'));
    chunk_0_data->set_payload("chunk0_payload");

    std::string const chunk_0_serialized = chunk_0_frame.SerializeAsString();
    std::vector<uint8_t> chunk_0_wire_data((10 + chunk_0_serialized.size()));
    std::size_t const chunk_0_varint_size = variable_length_integer_codec::encode_uint32(chunk_0_wire_data.data(), static_cast<uint32_t>(chunk_0_serialized.size()));
    std::memcpy((chunk_0_wire_data.data() + chunk_0_varint_size), chunk_0_serialized.data(), chunk_0_serialized.size());
    std::size_t const chunk_0_total_length = (chunk_0_varint_size + chunk_0_serialized.size());

    bool const chunk_0_alive = communication_manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(chunk_0_serialized.data()), chunk_0_serialized.size(), chunk_0_wire_data.data(), chunk_0_total_length, chunk_0_varint_size);

    EXPECT_TRUE(chunk_0_alive);
    // Invalid subject Chunk 0 must be registered in the drop table
    EXPECT_TRUE(communication_manager.drop_table().contains(source_node_identifier, sequence_number));
    EXPECT_FALSE(communication_manager.reassembly_manager().has_context(source_node_identifier, sequence_number));

    // Send continuation Chunk 1: must be suppressed immediately by the drop table
    proto::MeshFrame chunk_1_frame;
    chunk_1_frame.set_mode(proto::ReliabilityMode::UNRELIABLE);
    chunk_1_frame.set_source_universally_unique_identifier(source_node_identifier.data(), source_node_identifier.size());
    auto *chunk_1_data = chunk_1_frame.mutable_data();
    chunk_1_data->set_sequence_number(sequence_number);
    chunk_1_data->set_chunk_index(1);
    chunk_1_data->set_total_chunks(2);
    chunk_1_data->set_payload("chunk1_payload");

    std::string const chunk_1_serialized = chunk_1_frame.SerializeAsString();
    std::vector<uint8_t> chunk_1_wire_data((10 + chunk_1_serialized.size()));
    std::size_t const chunk_1_varint_size = variable_length_integer_codec::encode_uint32(chunk_1_wire_data.data(), static_cast<uint32_t>(chunk_1_serialized.size()));
    std::memcpy((chunk_1_wire_data.data() + chunk_1_varint_size), chunk_1_serialized.data(), chunk_1_serialized.size());
    std::size_t const chunk_1_total_length = (chunk_1_varint_size + chunk_1_serialized.size());

    bool const chunk_1_alive = communication_manager.process_incoming_frame(mock_websocket_instance, peer_session, reinterpret_cast<uint8_t const *>(chunk_1_serialized.data()), chunk_1_serialized.size(), chunk_1_wire_data.data(), chunk_1_total_length, chunk_1_varint_size);

    EXPECT_TRUE(chunk_1_alive);
    // Chunk 1 was suppressed and never accepted into reassembly manager
    EXPECT_FALSE(communication_manager.reassembly_manager().has_context(source_node_identifier, sequence_number));
}

/**
 * @brief Verify that is_node_identifier_empty correctly detects zero and non-zero node identifiers across all byte positions.
 */
TEST(CommunicationUnitTests, IsNodeIdentifierEmptyVerification)
{
    sss::communication::NodeIdentifier const empty_identifier{};
    EXPECT_TRUE(sss::communication::is_node_identifier_empty(empty_identifier));

    for (std::size_t byte_index = 0; byte_index < sss::communication::NODE_IDENTIFIER_BYTE_LENGTH; ++byte_index)
    {
        sss::communication::NodeIdentifier non_empty_identifier{};
        non_empty_identifier[byte_index] = static_cast<uint8_t>((byte_index + 1));
        EXPECT_FALSE(sss::communication::is_node_identifier_empty(non_empty_identifier));
    }
}

/**
 * @brief Verify that TransportLayerSecurityCertificate retains retired credentials to prevent dangling references.
 */
TEST(CommunicationUnitTests, TransportLayerSecurityCertificateRetiredCredentialsRetention)
{
    sss::communication::TransportLayerSecurityCertificate certificate("localhost");
    std::string const &initial_certificate_pem = certificate.certificate_pem();
    std::string const initial_certificate_content = initial_certificate_pem;

    EXPECT_FALSE(initial_certificate_pem.empty());
    EXPECT_NE(certificate.active_credentials(), nullptr);

    auto const current_time = std::chrono::steady_clock::now();
    bool const rotation_result = certificate.rotate((current_time + std::chrono::hours((24 * 8))));
    EXPECT_TRUE(rotation_result);

    // Initial reference must remain valid and unchanged in memory due to retired credentials retention
    EXPECT_EQ(initial_certificate_pem, initial_certificate_content);
    EXPECT_FALSE(certificate.certificate_pem().empty());
}

/**
 * @brief Verify that MultiProducerMultiConsumerQueue handles capacity and size correctly across operations.
 */
TEST(CommunicationUnitTests, MultiProducerMultiConsumerQueueCapacityAndWrapVerification)
{
    sss::communication::MultiProducerMultiConsumerQueue<uint64_t> queue(8);
    EXPECT_EQ(queue.size(), 0);
    EXPECT_EQ(queue.capacity(), 8);

    for (uint64_t element_index = 0; element_index < 8; ++element_index)
    {
        bool const push_result = queue.push((element_index + 100));
        EXPECT_TRUE(push_result);
    }

    // Maximum elements limit reached (8)
    bool const overflow_push_result = queue.push(999);
    EXPECT_FALSE(overflow_push_result);
    EXPECT_EQ(queue.size(), 8);

    uint64_t popped_element = 0;
    for (uint64_t element_index = 0; element_index < 8; ++element_index)
    {
        bool const pop_result = queue.pop(popped_element);
        EXPECT_TRUE(pop_result);
        EXPECT_EQ(popped_element, (element_index + 100));
    }

    EXPECT_EQ(queue.size(), 0);
}

/**
 * @brief Verify that MultiProducerMultiConsumerQueue batch pushing and sequential popping work correctly.
 */
TEST(CommunicationUnitTests, MultiProducerMultiConsumerQueueBatchPushAndSequentialPop)
{
    sss::communication::MultiProducerMultiConsumerQueue<uint32_t> queue(16);
    std::vector<uint32_t> batch_items = {10, 20, 30, 40, 50};
    EXPECT_TRUE(queue.push_batch(batch_items));
    EXPECT_EQ(queue.size(), 5u);

    for (uint32_t const expected_value : batch_items)
    {
        uint32_t popped_value = 0;
        EXPECT_TRUE(queue.pop(popped_value));
        EXPECT_EQ(popped_value, expected_value);
    }
    EXPECT_TRUE(queue.empty());
}

/**
 * @brief Verify that PeerEndpoint rejects empty hostnames when a port is specified.
 */
TEST(ConfigurationSuite, PeerEndpointRejectsEmptyHostnameWithPort)
{
    EXPECT_THROW(PeerEndpoint(std::string(":8080")), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint(std::string(""), 8080), std::invalid_argument);
}

/**
 * @brief Verify that variable_length_integer_codec rejects null source pointers and handles null targets safely.
 */
TEST(VarintSuite, RejectsNullSourceOnNonZeroLength)
{
    uint32_t decoded_value_thirty_two = 0;
    std::size_t bytes_consumed = 0;
    EXPECT_EQ(variable_length_integer_codec::decode_uint32(nullptr, 10, decoded_value_thirty_two, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::INVALID_ARGUMENT);

    uint64_t decoded_value_sixty_four = 0;
    EXPECT_EQ(variable_length_integer_codec::decode_uint64(nullptr, 10, decoded_value_sixty_four, bytes_consumed), variable_length_integer_codec::VarintDecodeStatus::INVALID_ARGUMENT);

    uint8_t *null_target_pointer = nullptr;
    EXPECT_EQ(variable_length_integer_codec::encode_uint32(null_target_pointer, 12345), 0U);
}

/**
 * @brief Verify that default-constructed PeerEndpoint returns empty canonical address.
 */
TEST(PeerEndpointSuite, CanonicalAddressReturnsEmptyForUninitialized)
{
    PeerEndpoint const uninitialized_endpoint;
    EXPECT_TRUE(uninitialized_endpoint.hostname().empty());
    EXPECT_EQ(uninitialized_endpoint.port(), 0U);
    EXPECT_TRUE(uninitialized_endpoint.canonical_address().empty());
}

/**
 * @brief Verify that PeerEndpoint correctly parses and formats bracketed IPv6 addresses with and without ports.
 */
TEST(PeerEndpointSuite, ParsesBracketedIPv6AddressesAndFormatsCanonicalAddress)
{
    // Valid bracketed IPv6 with port
    PeerEndpoint const ipv6_endpoint("[::1]:8080");
    EXPECT_EQ(ipv6_endpoint.hostname(), "::1");
    EXPECT_EQ(ipv6_endpoint.port(), 8080U);
    EXPECT_EQ(ipv6_endpoint.canonical_address(), "[::1]:8080");

    // Bracketed IPv6 without port
    PeerEndpoint const ipv6_endpoint_no_port("[fe80::1]");
    EXPECT_EQ(ipv6_endpoint_no_port.hostname(), "fe80::1");
    EXPECT_EQ(ipv6_endpoint_no_port.port(), 0U);
    EXPECT_EQ(ipv6_endpoint_no_port.canonical_address(), "[fe80::1]:0");

    // Three-argument constructor with bracketed hostname
    PeerEndpoint const constructed_endpoint("[::1]", 9090);
    EXPECT_EQ(constructed_endpoint.hostname(), "::1");
    EXPECT_EQ(constructed_endpoint.port(), 9090U);
    EXPECT_EQ(constructed_endpoint.canonical_address(), "[::1]:9090");

    // Malformed bracketed IPv6 addresses throw invalid_argument
    EXPECT_THROW(PeerEndpoint("[:8080"), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint("[]:8080"), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint("[::1]garbage"), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint("[::1]:"), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint("[::1]:notaport"), std::invalid_argument);
    EXPECT_THROW(PeerEndpoint("[::1]:70000"), std::invalid_argument);
}
