#include "messaging/message_descriptor_pool.hpp"

namespace sss::communication
{
    MessageDescriptorPool::MessageDescriptorPool(MemoryArena &arena, std::size_t const capacity)
        : m_pool(arena, capacity)
    {
    }

    std::shared_ptr<MessageDescriptor> MessageDescriptorPool::acquire_descriptor(SlotDescriptor &&slot, std::shared_ptr<uint8_t const[]> storage_reference, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, std::size_t const frame_payload_length, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier)
    {
        MessageDescriptor *descriptor = this->m_pool.acquire_raw();
        if (descriptor == nullptr)
            return nullptr;

        descriptor->reset(std::move(slot), std::move(storage_reference), wire_offset, wire_length, varint_length, frame_payload_length, sequence_number, chunk_index, total_chunks, reliability_mode, creation_time, is_terminal_chunk, subject, source_node_identifier);

        std::shared_ptr<MessageDescriptorPool> self = this->shared_from_this();
        return std::shared_ptr<MessageDescriptor>(descriptor,
                                                  [self](MessageDescriptor *pointer)
                                                  {
                                                      if (pointer != nullptr)
                                                          self->release_descriptor(pointer);
                                                  });
    }

    void MessageDescriptorPool::release_descriptor(MessageDescriptor *descriptor) noexcept
    {
        if (descriptor == nullptr)
            return;

        descriptor->release();
        this->m_pool.release_raw(descriptor);
    }

    std::size_t MessageDescriptorPool::available_descriptors_count() const noexcept
    {
        return this->m_pool.available_count();
    }

    std::size_t MessageDescriptorPool::capacity() const noexcept
    {
        return this->m_pool.capacity();
    }
} // namespace sss::communication
