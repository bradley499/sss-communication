#pragma once

#include <sss/communication/communication.hpp>

#include "arena/memory_arena.hpp"
#include "arena/slot_descriptor.hpp"
#include "public/core_types.hpp"
#include "reassembly/reassembly_chunk_pool.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Maximum supported inline chunk slots for small-vector optimization.
     */
    constexpr std::size_t MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY = 64;

    /**
     * @brief Default maximum logical message size in bytes (32 MB).
     */
    constexpr std::size_t DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES = (32ULL * 1024ULL * 1024ULL);

    /**
     * @brief Structure maintaining an individual received frame chunk buffer and metadata.
     */
    struct BufferedChunk
    {
        /**
         * @brief Memory slot borrowed from the chunk pool.
         */
        ChunkSlot chunk_slot{};

        /**
         * @brief Size of payload bytes in this chunk.
         */
        std::size_t payload_size{0};

        /**
         * @brief Flag indicating if this chunk has been received.
         */
        bool received{false};
    };

    /**
     * @brief Context maintaining incomplete frame chunks during reassembly.
     */
    class ReassemblyContext
    {
    private:
        /**
         * @brief Pointer to the preallocated chunk buffer pool.
         */
        ReassemblyChunkPool *m_chunk_pool;

        /**
         * @brief Logical sequence number of the message being reassembled.
         */
        uint64_t m_sequence_number;

        /**
         * @brief Total expected chunk count for the sequence.
         */
        uint32_t m_total_chunks;

        /**
         * @brief Inline topic subject buffer extracted strictly from Chunk zero.
         */
        std::array<char, MAXIMUM_SUBJECT_LENGTH> m_subject_storage;

        /**
         * @brief Length in bytes of the stored Chunk zero subject string.
         */
        std::size_t m_subject_length;

        /**
         * @brief Flag indicating if Chunk zero has been received.
         */
        bool m_has_chunk_zero;

        /**
         * @brief Delivery reliability mode of the frame sequence.
         */
        ReliabilityMode m_reliability_mode;

        /**
         * @brief Creation timestamp in milliseconds carried by the frame.
         */
        int64_t m_timestamp_milliseconds;

        /**
         * @brief Monotonic clock time point when context was created.
         */
        std::chrono::steady_clock::time_point m_creation_time;

        /**
         * @brief Monotonic clock time point when the most recent unique chunk was accepted.
         */
        std::chrono::steady_clock::time_point m_last_activity_time;

        /**
         * @brief Associated transport child stream handle.
         */
        TransportHandle m_stream_handle;

        /**
         * @brief Threshold for inline chunk allocation before spilling to vector.
         */
        uint32_t m_inline_chunk_threshold;

        /**
         * @brief Maximum allowed cumulative message payload size in bytes.
         */
        std::size_t m_maximum_message_size_bytes;

        /**
         * @brief Fallback invalid chunk storage returned when indexing out of bounds.
         */
        BufferedChunk m_fallback_chunk;

        /**
         * @brief Inline chunk buffers for small-vector optimization.
         */
        std::array<BufferedChunk, MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY> m_inline_chunks;

        /**
         * @brief Vector storing received chunk buffers when chunk count exceeds inline capacity.
         */
        std::vector<BufferedChunk> m_overflow_chunks;

        /**
         * @brief Flag indicating if overflow vector storage is active.
         */
        bool m_use_overflow_storage;

        /**
         * @brief Flag indicating whether overflow vector storage may allocate dynamically beyond preallocated capacity.
         */
        bool m_allow_dynamic_chunk_growth;

        /**
         * @brief Total payload size accumulated from received chunks.
         */
        std::size_t m_total_payload_size;

        /**
         * @brief Count of unique chunks received so far.
         */
        std::size_t m_received_chunks_count;

        /**
         * @brief Flag indicating if this context is managed by an object pool.
         */
        bool m_is_pooled;

        /**
         * @brief Retrieve reference to buffered chunk at specified index.
         * @param index Chunk index.
         * @returns Reference to BufferedChunk.
         */
        [[nodiscard]] BufferedChunk &get_buffered_chunk(std::size_t const index) noexcept;

        /**
         * @brief Retrieve constant reference to buffered chunk at specified index.
         * @param index Chunk index.
         * @returns Constant reference to BufferedChunk.
         */
        [[nodiscard]] BufferedChunk const &get_buffered_chunk(std::size_t const index) const noexcept;

    public:
        /**
         * @brief Construct an empty ReassemblyContext.
         */
        ReassemblyContext();

        /**
         * @brief Construct a ReassemblyContext for a specific sequence.
         * @param chunk_pool Pointer to the preallocated chunk pool.
         * @param sequence_number Logical sequence counter.
         * @param total_chunks Total chunk count.
         * @param reliability_mode Reliability mode.
         * @param stream_handle Associated stream transport handle.
         * @param inline_chunk_threshold Configured threshold for inline storage.
         * @param maximum_message_size_bytes Maximum allowed cumulative payload size in bytes.
         * @param creation_time Monotonic clock creation timestamp.
         */
        explicit ReassemblyContext(ReassemblyChunkPool *chunk_pool, uint64_t sequence_number, uint32_t total_chunks, ReliabilityMode reliability_mode, TransportHandle stream_handle, uint32_t inline_chunk_threshold = MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, std::size_t maximum_message_size_bytes = DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES, std::chrono::steady_clock::time_point creation_time = std::chrono::steady_clock::now());

        /**
         * @brief Destroy context and release all buffered slots.
         */
        ~ReassemblyContext();

        /**
         * @brief Move constructor.
         * @param other Source context to move from.
         */
        ReassemblyContext(ReassemblyContext &&other) noexcept;

        /**
         * @brief Move assignment operator.
         * @param other Source context to move from.
         * @returns Reference to this context.
         */
        ReassemblyContext &operator=(ReassemblyContext &&other) noexcept;

        /**
         * @brief Deleted copy constructor.
         */
        ReassemblyContext(ReassemblyContext const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        ReassemblyContext &operator=(ReassemblyContext const &) = delete;

        /**
         * @brief Add a received chunk payload pointer to the reassembly buffer.
         * @param chunk_index Zero-based chunk index.
         * @param payload_data Pointer to binary payload bytes.
         * @param payload_size Size of binary payload in bytes.
         * @param subject Subject string view (if Chunk zero).
         * @param timestamp_milliseconds Creation timestamp.
         * @returns True if chunk was accepted, false if invalid.
         */
        bool add_chunk(uint32_t const chunk_index, uint8_t const *payload_data, std::size_t const payload_size, std::optional<std::string_view> subject, int64_t const timestamp_milliseconds);

        /**
         * @brief Release all attached slots back to their owning arenas.
         */
        void release_slots() noexcept;

        /**
         * @brief Preallocate overflow chunk vector capacity and configure runtime growth policy.
         * @param preallocated_chunk_capacity Minimum chunk entry capacity reserved in overflow storage.
         * @param allow_dynamic_growth True to allow dynamic heap growth beyond reserved capacity, false to reject overflow.
         */
        void reserve_chunk_capacity(uint32_t const preallocated_chunk_capacity, bool const allow_dynamic_growth);

        /**
         * @brief Get currently reserved overflow chunk vector capacity.
         * @returns Reserved capacity in number of BufferedChunk entries.
         */
        [[nodiscard]] std::size_t overflow_chunk_capacity() const noexcept;

        /**
         * @brief Reset this context for reuse with a new sequence.
         * @param chunk_pool Pointer to the preallocated chunk pool.
         * @param sequence_number Logical sequence counter.
         * @param total_chunks Total chunk count.
         * @param reliability_mode Reliability mode.
         * @param stream_handle Associated stream transport handle.
         * @param inline_chunk_threshold Configured threshold for inline storage.
         * @param maximum_message_size_bytes Maximum allowed cumulative payload size in bytes.
         * @param creation_time Monotonic clock creation timestamp.
         * @returns True if context initialized within chunk storage bounds, false if overflow growth is disallowed and capacity is exceeded.
         */
        [[nodiscard]] bool reset(ReassemblyChunkPool *chunk_pool, uint64_t sequence_number, uint32_t total_chunks, ReliabilityMode reliability_mode, TransportHandle stream_handle, uint32_t inline_chunk_threshold = MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY, std::size_t maximum_message_size_bytes = DEFAULT_REASSEMBLY_MAXIMUM_MESSAGE_SIZE_BYTES, std::chrono::steady_clock::time_point creation_time = std::chrono::steady_clock::now());

        /**
         * @brief Check whether this context is owned by an object pool.
         * @returns True if managed by an object pool.
         */
        [[nodiscard]] bool is_pooled() const noexcept;

        /**
         * @brief Set whether this context is owned by an object pool.
         * @param pooled Pool ownership flag.
         */
        void set_pooled(bool const pooled) noexcept;

        /**
         * @brief Check whether all declared chunks have been received.
         * @returns True if all chunks are buffered.
         */
        [[nodiscard]] bool is_complete() const noexcept;

        /**
         * @brief Check whether Chunk zero has arrived.
         * @returns True if Chunk zero is received.
         */
        [[nodiscard]] bool has_chunk_zero() const noexcept;

        /**
         * @brief Get the topic subject string view.
         * @returns String view of the Chunk zero subject.
         */
        [[nodiscard]] std::string_view subject() const noexcept;

        /**
         * @brief Get the declared total chunk count.
         * @returns Total chunks count.
         */
        [[nodiscard]] uint32_t total_chunks() const noexcept;

        /**
         * @brief Get the count of received chunks.
         * @returns Received chunks count.
         */
        [[nodiscard]] std::size_t received_chunks_count() const noexcept;

        /**
         * @brief Get the total accumulated payload size in bytes.
         * @returns Accumulated payload size in bytes.
         */
        [[nodiscard]] std::size_t total_payload_size() const noexcept;

        /**
         * @brief Check whether the chunk at the specified index has already been received.
         * @param chunk_index Zero-based chunk index.
         * @returns True if the chunk has already been received.
         */
        [[nodiscard]] bool has_received_chunk(uint32_t const chunk_index) const noexcept;

        /**
         * @brief Get the reliability mode.
         * @returns Reliability mode enum.
         */
        [[nodiscard]] ReliabilityMode reliability_mode() const noexcept;

        /**
         * @brief Get the creation monotonic time point.
         * @returns Monotonic time point.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point creation_time() const noexcept;

        /**
         * @brief Retrieve the monotonic clock timestamp of the most recent accepted chunk.
         * @returns Monotonic timestamp of the latest chunk activity.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point last_activity_time() const noexcept;

        /**
         * @brief Advance the latest chunk activity timestamp when forward progress occurs.
         * @param activity_time Monotonic clock timestamp of the newly accepted chunk.
         */
        void update_last_activity_time(std::chrono::steady_clock::time_point const activity_time) noexcept;

        /**
         * @brief Get the associated stream transport handle.
         * @returns Stream transport handle.
         */
        [[nodiscard]] TransportHandle stream_handle() const noexcept;

        /**
         * @brief Assemble buffered chunks into a caller-owned slot descriptor without wrapping a shared pointer.
         * @param arena Memory arena to acquire assembled payload storage from.
         * @param[out] output_slot Slot descriptor receiving assembled payload bytes (invalid when payload size is zero).
         * @param[out] payload_size_output Total assembled payload size in bytes.
         * @param[out] timestamp_milliseconds_output Origin creation timestamp in milliseconds.
         * @returns True if complete and assembled, false if incomplete or slot acquisition failed.
         */
        [[nodiscard]] bool assemble_into_slot(MemoryArena &arena, SlotDescriptor &output_slot, std::size_t &payload_size_output, int64_t &timestamp_milliseconds_output) noexcept;

        /**
         * @brief Assemble topic subject and buffered chunks into a caller-provided destination buffer.
         * @param destination_buffer Preallocated destination byte buffer receiving subject then payload.
         * @param destination_capacity Total byte capacity of destination_buffer.
         * @param[out] payload_index_output Byte index within destination_buffer where payload bytes begin.
         * @param[out] payload_size_output Total assembled payload size in bytes.
         * @param[out] timestamp_milliseconds_output Creation timestamp in milliseconds.
         * @returns True if message was complete and copied cleanly, false if incomplete or capacity insufficient.
         */
        [[nodiscard]] bool assemble_into_buffer(uint8_t *destination_buffer, std::size_t const destination_capacity, std::size_t &payload_index_output, std::size_t &payload_size_output, int64_t &timestamp_milliseconds_output) noexcept;
    };
} // namespace sss::communication::core
