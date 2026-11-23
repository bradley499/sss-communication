#pragma once

#include "memory/memory_arena.hpp"
#include "memory/object_pool.hpp"
#include "messaging/reassembly_context.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace sss::communication
{
    /**
     * @brief Default preallocated context capacity.
     */
    constexpr std::size_t DEFAULT_REASSEMBLY_CONTEXT_POOL_CAPACITY = 256;

    /**
     * @brief Preallocated object pool managing ReassemblyContext lifecycles to avoid runtime allocations.
     */
    class ReassemblyContextPool
    {
    private:
        /**
         * @brief Generic object pool managing ReassemblyContext instances.
         */
        ObjectPool<ReassemblyContext> m_pool;

    public:
        /**
         * @brief Construct a ReassemblyContextPool with preallocated capacity.
         * @param arena Memory arena managing the heap overflow budget.
         * @param capacity Total preallocated context instances count.
         */
        explicit ReassemblyContextPool(MemoryArena &arena, std::size_t const capacity = DEFAULT_REASSEMBLY_CONTEXT_POOL_CAPACITY);

        /**
         * @brief Destroy the context pool and free all preallocated contexts.
         */
        ~ReassemblyContextPool() = default;

        /**
         * @brief Deleted copy constructor.
         */
        ReassemblyContextPool(ReassemblyContextPool const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        ReassemblyContextPool &operator=(ReassemblyContextPool const &) = delete;

        /**
         * @brief Move constructor.
         * @param other Target pool to move from.
         */
        ReassemblyContextPool(ReassemblyContextPool &&other) noexcept = default;

        /**
         * @brief Move assignment operator.
         * @param other Target pool to move from.
         * @returns Reference to this pool.
         */
        ReassemblyContextPool &operator=(ReassemblyContextPool &&other) noexcept = default;

        /**
         * @brief Acquire an initialized ReassemblyContext from the pool or fallback allocator.
         * @param chunk_pool Pointer to the preallocated chunk buffer pool.
         * @param sequence_number Logical sequence counter.
         * @param total_chunks Total expected chunk count.
         * @param reliability_mode Reliability mode.
         * @param stream_websocket_instance Associated stream pointer.
         * @param inline_chunk_threshold Configured threshold for inline storage.
         * @param maximum_message_size_bytes Maximum allowed cumulative payload size in bytes.
         * @param creation_time Monotonic clock creation timestamp.
         * @returns Pointer to an initialized ReassemblyContext, or nullptr if exhausted.
         */
        [[nodiscard]] ReassemblyContext *acquire_context(ReassemblyChunkPool *chunk_pool, uint64_t const sequence_number, uint32_t const total_chunks, ReliabilityMode const reliability_mode, struct lws *stream_websocket_instance, uint32_t const inline_chunk_threshold, std::size_t const maximum_message_size_bytes = DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES, std::chrono::steady_clock::time_point const creation_time = std::chrono::steady_clock::now());

        /**
         * @brief Release a ReassemblyContext back to the free list or delete if overflow.
         * @param context Pointer to the context being released.
         */
        void release_context(ReassemblyContext *context) noexcept;

        /**
         * @brief Get the count of currently available free contexts in the pool.
         * @returns Available contexts count.
         */
        [[nodiscard]] std::size_t available_contexts_count() const noexcept;

        /**
         * @brief Get the maximum preallocated capacity of the pool.
         * @returns Preallocated context capacity.
         */
        [[nodiscard]] std::size_t capacity() const noexcept;
    };
} // namespace sss::communication
