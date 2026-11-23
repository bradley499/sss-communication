#pragma once

#include "memory/memory_arena.hpp"
#include "memory/object_pool.hpp"
#include "messaging/message_descriptor.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

namespace sss::communication
{
    /**
     * @brief Default preallocated descriptor capacity.
     */
    constexpr std::size_t DEFAULT_MESSAGE_DESCRIPTOR_POOL_CAPACITY = 4096;

    /**
     * @brief Preallocated object pool managing MessageDescriptor instances to prevent runtime heap allocations.
     */
    class MessageDescriptorPool : public std::enable_shared_from_this<MessageDescriptorPool>
    {
    private:
        /**
         * @brief Generic object pool managing MessageDescriptor instances.
         */
        ObjectPool<MessageDescriptor> m_pool;

    public:
        /**
         * @brief Construct a MessageDescriptorPool with preallocated capacity.
         * @param arena Memory arena managing the heap overflow budget.
         * @param capacity Total preallocated descriptor count.
         */
        explicit MessageDescriptorPool(MemoryArena &arena, std::size_t const capacity = DEFAULT_MESSAGE_DESCRIPTOR_POOL_CAPACITY);

        /**
         * @brief Destroy the descriptor pool and free all owned instances.
         */
        ~MessageDescriptorPool() = default;

        /**
         * @brief Deleted copy constructor.
         */
        MessageDescriptorPool(MessageDescriptorPool const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        MessageDescriptorPool &operator=(MessageDescriptorPool const &) = delete;

        /**
         * @brief Acquire a managed shared pointer to an initialized MessageDescriptor.
         * @param slot Acquired slot descriptor.
         * @param storage_reference Shared reference wrapper.
         * @param wire_offset Offset to varint start.
         * @param wire_length Total wire length.
         * @param varint_length Varint prefix length.
         * @param frame_payload_length Serialized protobuf frame size.
         * @param sequence_number Sequence counter.
         * @param chunk_index Chunk index.
         * @param total_chunks Total chunks.
         * @param reliability_mode Reliability mode.
         * @param creation_time Creation time point.
         * @param is_terminal_chunk Terminal chunk flag.
         * @param subject Subject string (Chunk zero only).
         * @param source_node_identifier Source node identifier.
         * @returns Shared pointer to initialized MessageDescriptor recycling back to this pool upon destruction.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> acquire_descriptor(SlotDescriptor &&slot, std::shared_ptr<uint8_t const[]> storage_reference, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, std::size_t const frame_payload_length, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier);

        /**
         * @brief Release a MessageDescriptor back to the free list or delete if overflow.
         * @param descriptor Pointer to the descriptor being released.
         */
        void release_descriptor(MessageDescriptor *descriptor) noexcept;

        /**
         * @brief Get the count of currently available free descriptors in the pool.
         * @returns Available descriptors count.
         */
        [[nodiscard]] std::size_t available_descriptors_count() const noexcept;

        /**
         * @brief Get the maximum preallocated capacity of the pool.
         * @returns Preallocated descriptor capacity.
         */
        [[nodiscard]] std::size_t capacity() const noexcept;
    };
} // namespace sss::communication
