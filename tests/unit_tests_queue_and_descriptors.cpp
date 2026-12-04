#include "core/mesh_core_test_access.hpp"
#include "hash_utility.hpp"
#include "unit_test_fixture.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace
{
    NodeIdentifier make_source_identifier(uint8_t const last_byte) noexcept
    {
        NodeIdentifier identifier{};
        identifier[15] = last_byte;
        return identifier;
    }
} // namespace

/**
 * @brief Verify CircularFifoQueue dynamic growth, wrap-around, and capacity ceilings.
 */
TEST(QueueAndDescriptorsSuite, CircularFifoQueueGrowthWrapAndCapacityCeiling)
{
    CircularFifoQueue<int> queue(4);
    EXPECT_TRUE(queue.empty());
    EXPECT_EQ(queue.capacity(), 4U);

    for (int value_index = 0; value_index < 10; ++value_index)
        queue.push_back(value_index);

    EXPECT_EQ(queue.size(), 10U);
    EXPECT_GE(queue.capacity(), 10U);
    EXPECT_EQ(queue.front(), 0);

    for (int expected_value = 0; expected_value < 5; ++expected_value)
        EXPECT_EQ(queue.pop_front(), expected_value);

    for (int value_index = 10; value_index < 15; ++value_index)
        queue.push_back(value_index);

    for (int expected_value = 5; expected_value < 15; ++expected_value)
    {
        int popped_value = -1;
        ASSERT_TRUE(queue.try_pop(popped_value));
        EXPECT_EQ(popped_value, expected_value);
    }

    int empty_pop = -1;
    EXPECT_FALSE(queue.try_pop(empty_pop));
    EXPECT_THROW((void)queue.pop_front(), std::underflow_error);
    EXPECT_THROW((void)queue.front(), std::underflow_error);

    CircularFifoQueue<int> ceiling_queue(MAXIMUM_CIRCULAR_QUEUE_CAPACITY);
    EXPECT_EQ(ceiling_queue.capacity(), MAXIMUM_CIRCULAR_QUEUE_CAPACITY);
    for (std::size_t index = 0; index < MAXIMUM_CIRCULAR_QUEUE_CAPACITY; ++index)
        EXPECT_TRUE(ceiling_queue.try_emplace_back(static_cast<int>(index)));

    EXPECT_FALSE(ceiling_queue.try_emplace_back(999));
    EXPECT_THROW(ceiling_queue.push_back(999), std::overflow_error);
    EXPECT_THROW((void)CircularFifoQueue<int>((MAXIMUM_CIRCULAR_QUEUE_CAPACITY + 1U)), std::invalid_argument);
}

/**
 * @brief Verify CircularFifoQueue zero-capacity normalization, clear, move recovery, and selective removal.
 */
TEST(QueueAndDescriptorsSuite, CircularFifoQueueMoveRecoveryAndPredicateOperations)
{
    CircularFifoQueue<uint32_t> source_queue(0);
    EXPECT_EQ(source_queue.capacity(), MINIMUM_CIRCULAR_QUEUE_CAPACITY);

    source_queue.push_back(10U);
    source_queue.push_back(20U);
    source_queue.push_back(30U);
    source_queue.push_back(40U);

    CircularFifoQueue<uint32_t> moved_queue(std::move(source_queue));
    EXPECT_EQ(moved_queue.size(), 4U);
    EXPECT_EQ(source_queue.size(), 0U);
    EXPECT_EQ(source_queue.capacity(), 0U);

    // Moved-from queue recovers gracefully through dynamic growth.
    source_queue.clear();
    source_queue.push_back(99U);
    EXPECT_EQ(source_queue.size(), 1U);
    EXPECT_EQ(source_queue.pop_front(), 99U);

    std::size_t visited_sum = 0U;
    moved_queue.for_each(
        [&visited_sum](uint32_t const item) noexcept
        {
            visited_sum += item;
        });
    EXPECT_EQ(visited_sum, 100U);

    std::optional<uint32_t> const found = moved_queue.find_first_if(
        [](uint32_t const item) noexcept
        {
            return (item == 30U);
        });
    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(found.value(), 30U);

    std::optional<uint32_t> const popped_match = moved_queue.pop_first_if(
        [](uint32_t const item) noexcept
        {
            return (item == 20U);
        });
    ASSERT_TRUE(popped_match.has_value());
    EXPECT_EQ(popped_match.value(), 20U);
    EXPECT_EQ(moved_queue.size(), 3U);

    std::size_t const removed_count = moved_queue.remove_if(
        [](uint32_t const item) noexcept
        {
            return (item >= 30U);
        });
    EXPECT_EQ(removed_count, 2U);
    EXPECT_EQ(moved_queue.size(), 1U);
    EXPECT_EQ(moved_queue.pop_front(), 10U);
}

/**
 * @brief Verify MessageDescriptor wire pointer arithmetic, subject hash updates, and move zeroing.
 */
TEST(QueueAndDescriptorsSuite, MessageDescriptorWireOffsetsAndMoveZeroing)
{
    std::vector<uint8_t> storage(64, 0xAB);
    core::LeasedBuffer leased_buffer{storage.data(), storage.size(), core::INVALID_BUFFER_TOKEN, nullptr};

    NodeIdentifier const source_identifier = make_source_identifier(0x77U);
    std::chrono::steady_clock::time_point const now_time = std::chrono::steady_clock::now();

    MessageDescriptor descriptor(std::move(leased_buffer), 16U, 12U, 2U, nullptr, 42ULL, 1U, 3U, ReliabilityMode::RELIABLE, now_time, false, "topic/initial", source_identifier);
    EXPECT_EQ(descriptor.buffer_pointer(), storage.data());
    EXPECT_EQ(descriptor.wire_pointer(), (storage.data() + 16U));
    EXPECT_EQ(descriptor.frame_payload_pointer(), (storage.data() + 18U));
    EXPECT_EQ(descriptor.wire_length(), 12U);
    EXPECT_EQ(descriptor.frame_payload_length(), 10U);
    EXPECT_EQ(descriptor.sequence_number(), 42ULL);
    EXPECT_EQ(descriptor.chunk_index(), 1U);
    EXPECT_EQ(descriptor.total_chunks(), 3U);
    EXPECT_EQ(descriptor.source_node_identifier(), source_identifier);
    EXPECT_NE(descriptor.subject_hash(), 0ULL);

    descriptor.update_subject_hash("topic/updated");
    EXPECT_EQ(descriptor.subject_hash(), core::hash_utility::compute_fnv1a_64("topic/updated"));

    MessageDescriptor moved_descriptor(std::move(descriptor));
    EXPECT_EQ(descriptor.buffer_pointer(), nullptr);
    EXPECT_EQ(descriptor.sequence_number(), 0ULL);
    EXPECT_TRUE(core::is_node_identifier_empty(descriptor.source_node_identifier()));
    EXPECT_EQ(moved_descriptor.source_node_identifier(), source_identifier);
    EXPECT_EQ(moved_descriptor.wire_length(), 12U);
}

/**
 * @brief Verify NativeMeshCore off-thread retired buffer reclamation and calculate_outbound_plan parity.
 */
TEST(QueueAndDescriptorsSuite, NativeMeshCoreOffThreadRetirementAndSlicingParity)
{
    std::filesystem::path const config_path = create_test_configuration("qt_native_core.yaml", 35101, 1, 1024, 2);
    Configuration const configuration(config_path);

    std::shared_ptr<MessageDescriptor> leaked_past_core_destruction;
    {
        NativeMeshCore core_adapter(configuration, test_node_identifier);
        std::vector<uint8_t> const payload(2500U, 0x5AU);
        std::optional<core::OutboundChunkPlan> const plan = core_adapter.core().calculate_outbound_plan("parity/subject", payload.size(), ReliabilityMode::RELIABLE);
        ASSERT_TRUE(plan.has_value());
        std::size_t const expected_chunks = plan->total_chunks;
        std::vector<std::shared_ptr<MessageDescriptor>> sliced = core_adapter.slice_data_frames("parity/subject", payload.data(), payload.size(), ReliabilityMode::RELIABLE, 7ULL, std::chrono::steady_clock::now());

        ASSERT_EQ(sliced.size(), expected_chunks);
        EXPECT_GT(sliced.size(), 1U);
        EXPECT_TRUE(sliced.back()->is_terminal_chunk());
        EXPECT_EQ(sliced.front()->subject(), "parity/subject");

        std::size_t const available_before = core::MeshCoreTestAccess::arena_statistics(core_adapter.core()).available_slots;
        leaked_past_core_destruction = sliced.front();
        sliced.clear();
        core_adapter.flush_retired_buffers();
        EXPECT_GE(core::MeshCoreTestAccess::arena_statistics(core_adapter.core()).available_slots, available_before);
    }

    // Descriptor released after NativeMeshCore destruction must retire without segfaulting.
    EXPECT_NE(leaked_past_core_destruction->wire_pointer(), nullptr);
    leaked_past_core_destruction.reset();
}

/**
 * @brief Verify header-only TransportServices accessors and simulated atomic clock advancement.
 */
TEST(QueueAndDescriptorsSuite, TransportServicesAccessorsAndSimulatedClock)
{
    std::filesystem::path const config_path = create_test_configuration("qt_services.yaml", 35102);
    Configuration const configuration(config_path);
    NativeMeshCore mesh_core(configuration, test_node_identifier);
    NetworkReactor reactor;
    std::unique_ptr<SharedMemoryManager> shared_memory_manager = nullptr;
    std::unique_ptr<SharedMemorySignalChannel> signal_channel = nullptr;
    std::atomic<int64_t> clock_offset_milliseconds(0);
    NodeIdentifier const boot_identifier = get_machine_boot_identifier();

    TransportServices services(configuration, mesh_core, &reactor, shared_memory_manager, &clock_offset_milliseconds, boot_identifier, &signal_channel);
    EXPECT_EQ(&services.configuration(), &configuration);
    EXPECT_EQ(&services.mesh_core(), &mesh_core);
    EXPECT_EQ(services.reactor_pointer(), &reactor);
    EXPECT_EQ(services.node_identifier_bytes(), test_node_identifier);
    EXPECT_EQ(services.machine_boot_identifier(), boot_identifier);
    EXPECT_EQ(services.shared_memory_manager(), nullptr);
    EXPECT_EQ(services.shared_memory_signal_channel(), nullptr);

    std::chrono::steady_clock::time_point const time_before = services.now();
    clock_offset_milliseconds.fetch_add(1500LL, std::memory_order_relaxed);
    std::chrono::steady_clock::time_point const time_after = services.now();
    EXPECT_GE(std::chrono::duration_cast<std::chrono::milliseconds>((time_after - time_before)).count(), 1400LL);
}
