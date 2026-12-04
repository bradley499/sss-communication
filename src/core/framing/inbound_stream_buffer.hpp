#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Cursor-tracked inbound stream buffer providing O(1) frame draining without memory shifts.
     */
    class InboundStreamBuffer
    {
    public:
        /**
         * @brief Default constructor.
         */
        explicit InboundStreamBuffer();

        /**
         * @brief Destructor.
         */
        ~InboundStreamBuffer() = default;

        InboundStreamBuffer(InboundStreamBuffer const &) = delete;
        InboundStreamBuffer &operator=(InboundStreamBuffer const &) = delete;

        /**
         * @brief Move constructor.
         * @param other Stream buffer to move from.
         */
        InboundStreamBuffer(InboundStreamBuffer &&other) noexcept;

        /**
         * @brief Move assignment operator.
         * @param other Stream buffer to move from.
         * @returns Reference to this instance.
         */
        InboundStreamBuffer &operator=(InboundStreamBuffer &&other) noexcept;

        /**
         * @brief Check whether any unconsumed bytes remain.
         * @returns True if no bytes remain.
         */
        [[nodiscard]] bool empty() const noexcept;

        /**
         * @brief Get the count of unconsumed bytes in the buffer.
         * @returns Number of available unconsumed bytes.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Access pointer to the unconsumed bytes.
         * @returns Pointer to start of unconsumed byte sequence.
         */
        [[nodiscard]] uint8_t const *data() const noexcept;

        /**
         * @brief Default upper limit on accumulated bytes in a stream buffer (16 MiB).
         */
        static constexpr std::size_t DEFAULT_MAXIMUM_BUFFER_CAPACITY_BYTES = (16 * 1024 * 1024);

        /**
         * @brief Append new bytes to the buffer, compacting if necessary.
         * @param source_bytes Pointer to incoming byte array.
         * @param byte_length Number of bytes to append.
         * @param maximum_capacity Upper bound ceiling on buffer size.
         * @returns True if bytes were appended or byte_length is zero, false on null input or capacity overflow.
         */
        [[nodiscard]] bool append(uint8_t const *source_bytes, std::size_t const byte_length, std::size_t const maximum_capacity = DEFAULT_MAXIMUM_BUFFER_CAPACITY_BYTES) noexcept;

        /**
         * @brief Consume bytes without memory shifting.
         * @param byte_length Number of bytes consumed.
         */
        void consume(std::size_t const byte_length) noexcept;

        /**
         * @brief Clear all bytes and reset read cursor.
         */
        void clear() noexcept;

        /**
         * @brief Preallocate underlying byte capacity and configure runtime growth policy.
         * @param capacity_bytes Minimum byte capacity to reserve.
         * @param allow_dynamic_growth True to permit dynamic growth up to maximum_capacity, false to cap strictly at reserved capacity.
         */
        void reserve(std::size_t const capacity_bytes, bool const allow_dynamic_growth = true);

        /**
         * @brief Get currently reserved underlying byte capacity.
         * @returns Reserved capacity in bytes.
         */
        [[nodiscard]] std::size_t capacity() const noexcept;

    private:
        /**
         * @brief Underlying raw storage buffer.
         */
        std::vector<uint8_t> m_storage;

        /**
         * @brief Cursor offset where unconsumed data begins.
         */
        std::size_t m_read_offset;

        /**
         * @brief Flag indicating whether storage may grow dynamically beyond preallocated capacity.
         */
        bool m_allow_dynamic_growth;
    };
} // namespace sss::communication::core
