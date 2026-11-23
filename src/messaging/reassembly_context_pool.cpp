#include "messaging/reassembly_context_pool.hpp"

namespace sss::communication
{
    ReassemblyContextPool::ReassemblyContextPool(MemoryArena &arena, std::size_t const capacity)
        : m_pool(arena, capacity)
    {
    }

    ReassemblyContext *ReassemblyContextPool::acquire_context(ReassemblyChunkPool *chunk_pool, uint64_t const sequence_number, uint32_t const total_chunks, ReliabilityMode const reliability_mode, struct lws *stream_websocket_instance, uint32_t const inline_chunk_threshold, std::size_t const maximum_message_size_bytes, std::chrono::steady_clock::time_point const creation_time)
    {
        ReassemblyContext *context = this->m_pool.acquire_raw();
        if (context == nullptr)
            return nullptr;

        context->reset(chunk_pool, sequence_number, total_chunks, reliability_mode, stream_websocket_instance, inline_chunk_threshold, maximum_message_size_bytes, creation_time);
        return context;
    }

    void ReassemblyContextPool::release_context(ReassemblyContext *context) noexcept
    {
        if (context == nullptr)
            return;

        context->release_slots();
        this->m_pool.release_raw(context);
    }

    std::size_t ReassemblyContextPool::available_contexts_count() const noexcept
    {
        return this->m_pool.available_count();
    }

    std::size_t ReassemblyContextPool::capacity() const noexcept
    {
        return this->m_pool.capacity();
    }
} // namespace sss::communication
