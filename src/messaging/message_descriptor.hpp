#pragma once

#include <sss/communication/communication.hpp>

#include "memory/slot_descriptor.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Descriptor holding a wire-framed chunk ready for transmission.
     */
    class MessageDescriptor
    {
    private:
        /**
         * @brief Underlying allocated memory slot holding the wire frame.
         */
        SlotDescriptor m_slot_descriptor;

        /**
         * @brief Shared pointer holding lifetime reference to payload storage.
         */
        std::shared_ptr<uint8_t const[]> m_storage_reference;

        /**
         * @brief Byte offset where wire framing begins (after LWS_PRE padding).
         */
        std::size_t m_wire_offset;

        /**
         * @brief Total length of the serialized wire payload including varint prefix.
         */
        std::size_t m_wire_length;

        /**
         * @brief Length of the varint prefix in bytes.
         */
        std::size_t m_varint_length;

        /**
         * @brief Length of the serialized protobuf frame payload in bytes.
         */
        std::size_t m_frame_payload_length;

        /**
         * @brief Logical sequence number of the broadcast message.
         */
        uint64_t m_sequence_number;

        /**
         * @brief Zero-based index of this chunk within the sequence.
         */
        uint32_t m_chunk_index;

        /**
         * @brief Total chunk count constituting the full logical message.
         */
        uint32_t m_total_chunks;

        /**
         * @brief Transmission reliability mode.
         */
        ReliabilityMode m_reliability_mode;

        /**
         * @brief Monotonic timestamp recorded at descriptor creation.
         */
        std::chrono::steady_clock::time_point m_creation_time;

        /**
         * @brief Flag indicating if this is the final chunk in the sequence.
         */
        bool m_is_terminal_chunk;

        /**
         * @brief Optional subject string carried strictly by Chunk zero.
         */
        std::string m_subject;

        /**
         * @brief Binary representation of the originating source node identifier.
         */
        NodeIdentifier m_source_node_identifier;

        /**
         * @brief Deterministic 64-bit hash of the message subject for stream lane affinity.
         */
        uint64_t m_subject_hash;

    public:
        /**
         * @brief Peer filtering directive for dual-dispatch routing.
         */
        enum class TargetFilter : uint8_t
        {
            /**
             * @brief Dispatch frame to all connected peers.
             */
            ALL = 0,

            /**
             * @brief Dispatch frame strictly to local peers through shared memory.
             */
            LOCAL_SHARED_MEMORY_ONLY = 1,

            /**
             * @brief Dispatch frame strictly to remote peers through network transport.
             */
            REMOTE_ONLY = 2
        };

    private:
        /**
         * @brief Target dispatch filter directive for this descriptor.
         */
        TargetFilter m_target_filter;

        /**
         * @brief Flag indicating if this descriptor is managed by an object pool.
         */
        bool m_is_pooled;

    public:
        /**
         * @brief Construct an empty invalid MessageDescriptor.
         */
        MessageDescriptor();

        /**
         * @brief Construct a MessageDescriptor with initialized attributes.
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
         */
        explicit MessageDescriptor(SlotDescriptor &&slot, std::shared_ptr<uint8_t const[]> storage_reference, std::size_t wire_offset, std::size_t wire_length, std::size_t varint_length, std::size_t frame_payload_length, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, ReliabilityMode reliability_mode, std::chrono::steady_clock::time_point creation_time, bool is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier);

        /**
         * @brief Destroy the message descriptor.
         */
        ~MessageDescriptor();

        /**
         * @brief Move constructor.
         * @param other Source descriptor to move from.
         */
        MessageDescriptor(MessageDescriptor &&other) noexcept;

        /**
         * @brief Move assignment operator.
         * @param other Source descriptor to move from.
         * @returns Reference to this descriptor.
         */
        MessageDescriptor &operator=(MessageDescriptor &&other) noexcept;

        /**
         * @brief Deleted copy constructor.
         */
        MessageDescriptor(MessageDescriptor const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        MessageDescriptor &operator=(MessageDescriptor const &) = delete;

        /**
         * @brief Get pointer to the start of the buffer including LWS_PRE padding.
         * @returns Pointer to the raw slot buffer.
         */
        [[nodiscard]] uint8_t *buffer_pointer() const noexcept;

        /**
         * @brief Get pointer to the beginning of the wire bytes (after LWS_PRE padding).
         * @returns Pointer to the wire payload.
         */
        [[nodiscard]] uint8_t *wire_pointer() const noexcept;

        /**
         * @brief Get pointer to the raw serialized protobuf frame payload.
         * @returns Pointer to the protobuf frame.
         */
        [[nodiscard]] uint8_t *frame_payload_pointer() const noexcept;

        /**
         * @brief Get the total wire length in bytes.
         * @returns Total wire length.
         */
        [[nodiscard]] std::size_t wire_length() const noexcept;

        /**
         * @brief Get the frame payload length in bytes.
         * @returns Frame payload length.
         */
        [[nodiscard]] std::size_t frame_payload_length() const noexcept;

        /**
         * @brief Get the sequence number.
         * @returns Sequence number.
         */
        [[nodiscard]] uint64_t sequence_number() const noexcept;

        /**
         * @brief Get the chunk index.
         * @returns Chunk index.
         */
        [[nodiscard]] uint32_t chunk_index() const noexcept;

        /**
         * @brief Get the total chunk count.
         * @returns Total chunk count.
         */
        [[nodiscard]] uint32_t total_chunks() const noexcept;

        /**
         * @brief Get the reliability mode.
         * @returns Reliability mode enum.
         */
        [[nodiscard]] ReliabilityMode reliability_mode() const noexcept;

        /**
         * @brief Get the descriptor creation time point.
         * @returns Monotonic time point.
         */
        [[nodiscard]] std::chrono::steady_clock::time_point creation_time() const noexcept;

        /**
         * @brief Check whether this is the terminal chunk in the sequence.
         * @returns True if terminal chunk.
         */
        [[nodiscard]] bool is_terminal_chunk() const noexcept;

        /**
         * @brief Get the subject string (present only on Chunk zero).
         * @returns Subject string.
         */
        [[nodiscard]] std::string const &subject() const noexcept;

        /**
         * @brief Set the subject string for in-memory routing evaluation.
         * @param subject Subject string to assign.
         */
        void set_subject(std::string const &subject);

        /**
         * @brief Get the deterministic 64-bit subject hash used for stream lane selection.
         * @returns Subject hash, or zero if unset.
         */
        [[nodiscard]] uint64_t subject_hash() const noexcept;

        /**
         * @brief Set the deterministic 64-bit subject hash for stream lane selection.
         * @param subject_hash Precomputed 64-bit subject hash value.
         */
        void set_subject_hash(uint64_t const subject_hash) noexcept;

        /**
         * @brief Get the binary source node identifier.
         * @returns Binary node identifier array reference.
         */
        [[nodiscard]] NodeIdentifier const &source_node_identifier() const noexcept;

        /**
         * @brief Get the dispatch target filter for this descriptor.
         * @returns TargetFilter enum value.
         */
        [[nodiscard]] TargetFilter target_filter() const noexcept;

        /**
         * @brief Set the dispatch target filter for this descriptor.
         * @param filter TargetFilter enum value.
         */
        void set_target_filter(TargetFilter filter) noexcept;

        /**
         * @brief Check whether this descriptor is managed by an object pool.
         * @returns True if managed by an object pool.
         */
        [[nodiscard]] bool is_pooled() const noexcept;

        /**
         * @brief Set whether this descriptor is managed by an object pool.
         * @param pooled Pool management flag.
         */
        void set_pooled(bool const pooled) noexcept;

        /**
         * @brief Release internal resources and reset state to empty.
         */
        void release() noexcept;

        /**
         * @brief Reset this descriptor with updated attributes for pool reuse.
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
         */
        void reset(SlotDescriptor &&slot, std::shared_ptr<uint8_t const[]> storage_reference, std::size_t wire_offset, std::size_t wire_length, std::size_t varint_length, std::size_t frame_payload_length, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, ReliabilityMode reliability_mode, std::chrono::steady_clock::time_point creation_time, bool is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier);
    };
} // namespace sss::communication
