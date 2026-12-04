#pragma once

#include <sss/communication/communication.hpp>

#include "common/retired_buffer_token_queue.hpp"
#include "core_types.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace sss::communication
{
    /**
     * @brief Descriptor owning a reference-counted wire frame buffer lease and routing metadata.
     */
    class MessageDescriptor
    {
    public:
        /**
         * @brief Construct an empty descriptor.
         */
        explicit MessageDescriptor();

        /**
         * @brief Construct a descriptor adopting an encoded wire frame buffer lease from core::MeshCore.
         * @param leased_buffer Leased core buffer transferring storage pin, data pointer, and buffer token.
         * @param wire_offset Byte offset of serialized wire frame inside leased buffer storage.
         * @param wire_length Total serialized wire byte length (varint header + frame payload).
         * @param varint_length Length prefix varint size in bytes.
         * @param retired_tokens Thread-safe token queue receiving the buffer token upon release.
         * @param sequence_number Logical sequence counter.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total chunk count in sequence.
         * @param reliability_mode Delivery reliability mode.
         * @param creation_time Monotonic descriptor creation timestamp.
         * @param is_terminal_chunk Flag indicating whether this chunk completes the sequence.
         * @param subject Topic subject string (present on chunk zero or relayed first chunk).
         * @param source_node_identifier Originating node binary identifier.
         */
        explicit MessageDescriptor(core::LeasedBuffer &&leased_buffer, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, std::shared_ptr<RetiredBufferTokenQueue> retired_tokens, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier);

        /**
         * @brief Destroy descriptor and retire any leased buffer token.
         */
        ~MessageDescriptor();

        MessageDescriptor(MessageDescriptor const &) = delete;
        MessageDescriptor &operator=(MessageDescriptor const &) = delete;

        /**
         * @brief Move-construct a descriptor transferring buffer ownership.
         * @param other Source descriptor to move from.
         */
        MessageDescriptor(MessageDescriptor &&other) noexcept;

        /**
         * @brief Move-assign a descriptor transferring buffer ownership.
         * @param other Source descriptor to move from.
         * @returns Reference to this descriptor.
         */
        MessageDescriptor &operator=(MessageDescriptor &&other) noexcept;

        /**
         * @brief Access base pointer of underlying storage block.
         * @returns Mutable base pointer, or nullptr if released.
         */
        [[nodiscard]] uint8_t *buffer_pointer() const noexcept;

        /**
         * @brief Access starting byte pointer of serialized wire frame (varint header + frame payload).
         * @returns Pointer to serialized wire bytes, or nullptr if unbacked.
         */
        [[nodiscard]] uint8_t *wire_pointer() const noexcept;

        /**
         * @brief Access starting byte pointer of frame payload excluding length varint prefix.
         * @returns Pointer to frame payload bytes, or nullptr if unbacked.
         */
        [[nodiscard]] uint8_t *frame_payload_pointer() const noexcept;

        /**
         * @brief Query total byte length of serialized wire frame (varint header + frame payload).
         * @returns Wire byte length.
         */
        [[nodiscard]] std::size_t wire_length() const noexcept;

        /**
         * @brief Query payload byte length excluding varint framing header.
         * @returns Frame payload byte length.
         */
        [[nodiscard]] std::size_t frame_payload_length() const noexcept;

        /**
         * @brief Query logical sequence number of the parent message.
         * @returns Sequence number (zero for control handshake frames).
         */
        [[nodiscard]] uint64_t sequence_number() const noexcept;

        /**
         * @brief Query zero-based chunk index inside the sequence.
         * @returns Chunk index.
         */
        [[nodiscard]] uint32_t chunk_index() const noexcept;

        /**
         * @brief Query total chunk count in the parent sequence.
         * @returns Total chunks.
         */
        [[nodiscard]] uint32_t total_chunks() const noexcept;

        /**
         * @brief Query delivery reliability mode.
         * @returns ReliabilityMode value.
         */
        [[nodiscard]] ReliabilityMode reliability_mode() const noexcept;

        /**
         * @brief Query monotonic creation timestamp for stagnation checks.
         * @returns Steady clock creation time point.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point creation_time() const noexcept;

        /**
         * @brief Check whether this chunk completes the logical message sequence.
         * @returns True if this is the final chunk in sequence.
         */
        [[nodiscard]] bool is_terminal_chunk() const noexcept;

        /**
         * @brief Query topic subject string stored on this descriptor.
         * @returns Const reference to subject string.
         */
        [[nodiscard]] std::string const &subject() const noexcept;

        /**
         * @brief Set topic subject string and update cached FNV-1a hash.
         * @param subject Topic subject string.
         */
        void set_subject(std::string const &subject);

        /**
         * @brief Query cached FNV-1a 64-bit hash of the subject used for stream lane affinity.
         * @returns Subject hash, or zero if unset.
         */
        [[nodiscard]] uint64_t subject_hash() const noexcept;

        /**
         * @brief Assign precomputed FNV-1a subject hash directly without allocating subject string.
         * @param subject_hash Precomputed 64-bit FNV-1a hash.
         */
        void set_subject_hash(uint64_t const subject_hash) noexcept;

        /**
         * @brief Compute and assign cached FNV-1a hash from a string view without string copy.
         * @param subject Subject string view to hash.
         */
        void update_subject_hash(std::string_view const subject) noexcept;

        /**
         * @brief Query binary identifier of the originating source node.
         * @returns Const reference to source NodeIdentifier.
         */
        [[nodiscard]] NodeIdentifier const &source_node_identifier() const noexcept;

        /**
         * @brief Check whether this descriptor instance is managed by a pool free list.
         * @returns True if pooled.
         */
        [[nodiscard]] bool is_pooled() const noexcept;

        /**
         * @brief Mark whether this descriptor belongs to a pool free list.
         * @param pooled Pool ownership flag.
         */
        void set_pooled(bool const pooled) noexcept;

        /**
         * @brief Release buffer storage lease and return leased buffer token to retired token queue.
         */
        void release() noexcept;

        /**
         * @brief Reset descriptor metadata and bind a newly leased wire frame buffer.
         * @param leased_buffer New leased buffer transferring storage pin, data pointer, and buffer token.
         * @param wire_offset Byte offset of serialized wire frame inside leased buffer storage.
         * @param wire_length Total serialized wire byte length (varint header + frame payload).
         * @param varint_length Length prefix varint size in bytes.
         * @param retired_tokens Retired buffer token queue.
         * @param sequence_number Logical sequence counter.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total chunks in sequence.
         * @param reliability_mode Delivery reliability mode.
         * @param creation_time Monotonic descriptor creation timestamp.
         * @param is_terminal_chunk Flag indicating terminal chunk.
         * @param subject Topic subject string.
         * @param source_node_identifier Originating node binary identifier.
         */
        void reset(core::LeasedBuffer &&leased_buffer, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, std::shared_ptr<RetiredBufferTokenQueue> retired_tokens, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier);

    private:
        /**
         * @brief Base pointer to leased wire buffer storage.
         */
        uint8_t *m_buffer_pointer;

        /**
         * @brief Byte offset of serialized wire frame inside leased buffer storage.
         */
        std::size_t m_wire_offset;

        /**
         * @brief Total serialized wire byte length (varint header + frame payload).
         */
        std::size_t m_wire_length;

        /**
         * @brief Length prefix varint size in bytes.
         */
        std::size_t m_varint_length;

        /**
         * @brief Frame payload length excluding length varint prefix.
         */
        std::size_t m_frame_payload_length;

        /**
         * @brief Token identifying buffer slot in core::MeshCore.
         */
        uint64_t m_buffer_token;

        /**
         * @brief Shared backing storage pin extending buffer validity across asynchronous writes.
         */
        std::shared_ptr<void> m_backing_storage_pin;

        /**
         * @brief Queue accepting retired buffer tokens on off-thread destruction or reset.
         */
        std::shared_ptr<RetiredBufferTokenQueue> m_retired_tokens;

        /**
         * @brief Logical sequence number of parent message.
         */
        uint64_t m_sequence_number;

        /**
         * @brief Zero-based chunk index inside parent sequence.
         */
        uint32_t m_chunk_index;

        /**
         * @brief Total chunk count in parent sequence.
         */
        uint32_t m_total_chunks;

        /**
         * @brief Delivery reliability mode.
         */
        ReliabilityMode m_reliability_mode;

        /**
         * @brief Monotonic timestamp recording creation time.
         */
        std::chrono::steady_clock::time_point m_creation_time;

        /**
         * @brief True if this chunk finishes its logical sequence.
         */
        bool m_is_terminal_chunk;

        /**
         * @brief Topic subject string carried for routing and filter checks.
         */
        std::string m_subject;

        /**
         * @brief Binary identifier of originating source node.
         */
        NodeIdentifier m_source_node_identifier;

        /**
         * @brief Cached 64-bit FNV-1a hash of topic subject used for stream lane affinity.
         */
        uint64_t m_subject_hash;

        /**
         * @brief Flag indicating whether this descriptor is owned by a descriptor pool free list.
         */
        bool m_is_pooled;
    };
} // namespace sss::communication
