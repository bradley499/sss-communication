#pragma once

#include <sss/communication/communication.hpp>

#include "common/configuration.hpp"
#include "common/message_descriptor.hpp"
#include "common/retired_buffer_token_queue.hpp"
#include "mesh_core.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Completed inbound native message and delivery metadata popped from NativeMeshCore.
     */
    struct PoppedNativeMessage
    {
        /**
         * @brief Completed inbound Message retaining payload ownership.
         */
        Message message{};

        /**
         * @brief Logical sequence number of the completed message.
         */
        uint64_t sequence_number{0ULL};

        /**
         * @brief Delivery reliability mode of the completed message.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Ingress stream transport handle on which completion occurred (TransportHandle::INVALID for datagrams).
         */
        core::TransportHandle stream_handle{core::TransportHandle::INVALID};
    };

    /**
     * @brief Single-threaded native host adapter owning core::MeshCore,
     *        retired-token batching, and preallocated MessageDescriptor pooling.
     */
    class NativeMeshCore
    {
        friend class CommunicationTestAccess;

    public:
        /**
         * @brief Construct NativeMeshCore from native configuration and host node identity.
         * @param configuration Parsed configuration settings sizing core arena, caches, and pools.
         * @param local_node_identifier Permanent 16-byte local peer binary identifier.
         */
        explicit NativeMeshCore(Configuration const &configuration, NodeIdentifier const &local_node_identifier);

        /**
         * @brief Destroy NativeMeshCore, releasing remaining retired tokens cleanly.
         */
        ~NativeMeshCore();

        NativeMeshCore(NativeMeshCore const &) = delete;
        NativeMeshCore &operator=(NativeMeshCore const &) = delete;
        NativeMeshCore(NativeMeshCore &&) = delete;
        NativeMeshCore &operator=(NativeMeshCore &&) = delete;

        /**
         * @brief Access the owned single-threaded core::MeshCore instance directly.
         * @returns Mutable reference to core::MeshCore.
         */
        [[nodiscard]] core::MeshCore &core() noexcept;

        /**
         * @brief Access the owned single-threaded core::MeshCore instance directly (const overload).
         * @returns Const reference to core::MeshCore.
         */
        [[nodiscard]] core::MeshCore const &core() const noexcept;

        /**
         * @brief Drain all off-thread retired buffer tokens and return their storage slots to MeshCore.
         */
        void flush_retired_buffers() noexcept;

        /**
         * @brief Wrap an inbound zero-copy AssembledMessageBuffer into a public Message with retired-token cleanup.
         * @param assembled_buffer Zero-copy buffer lease emitted by MeshCore.
         * @param subject_override Optional topic subject string view overriding assembled_buffer.subject.
         * @returns Public Message retaining payload ownership independently of MeshCore lifetime.
         */
        [[nodiscard]] Message wrap_assembled_message(core::AssembledMessageBuffer &&assembled_buffer, std::string_view const subject_override = {}) const;

        /**
         * @brief Wrap an outbound leased core buffer into a pooled MessageDescriptor.
         * @param leased_buffer Leased core buffer transferring storage pin, data pointer, and buffer token.
         * @param wire_offset Byte offset of serialized wire frame inside leased buffer storage.
         * @param wire_length Total serialized wire byte length (varint header + frame payload).
         * @param varint_length Length prefix varint size in bytes.
         * @param sequence_number Logical sequence counter.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total chunk count in sequence.
         * @param reliability_mode Transmission reliability mode.
         * @param creation_time Monotonic descriptor creation timestamp.
         * @param is_terminal_chunk Terminal chunk flag.
         * @param subject Topic subject string (Chunk zero only).
         * @param source_node_identifier Originating node binary identifier.
         * @returns Shared pointer to initialized MessageDescriptor, or nullptr if wire buffer is invalid.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> wrap_leased_wire_frame(core::LeasedBuffer &&leased_buffer, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier);

        /**
         * @brief Retrieve the configured permanent local node binary identifier.
         * @returns Const reference to stored local node identifier.
         */
        [[nodiscard]] NodeIdentifier const &local_node_identifier() const noexcept;

        /**
         * @brief Override the stored local node binary identifier.
         * @param node_identifier New 16-byte local node identifier.
         */
        void set_local_node_identifier(NodeIdentifier const &node_identifier) noexcept;

        /**
         * @brief Encode a peer handshake frame into a pooled MessageDescriptor.
         * @param listen_port Local listening network port advertised during handshake.
         * @param creation_time Local monotonic creation timestamp for the descriptor.
         * @returns Shared pointer to initialized MessageDescriptor, or nullptr on allocation failure.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> encode_handshake_frame(uint16_t const listen_port, std::chrono::steady_clock::time_point const creation_time);

        /**
         * @brief Wrap already length-prefixed inbound wire bytes into a pooled MessageDescriptor for relay forwarding.
         * @param raw_wire_bytes Pointer to complete varint-prefixed wire bytes.
         * @param raw_wire_length Total byte length of varint prefix plus frame payload.
         * @param wire_prefix_length Byte length of leading varint length prefix.
         * @param source_identifier Originating node binary identifier.
         * @param sequence_number Logical message sequence number.
         * @param chunk_index Zero-based chunk index.
         * @param total_chunks Total chunk count in sequence.
         * @param reliability_mode Reliability mode of relayed chunk.
         * @param effective_subject Resolved topic subject string.
         * @param creation_time Local monotonic creation timestamp.
         * @returns Shared pointer to initialized MessageDescriptor, or nullptr on failure.
         */
        [[nodiscard]] std::shared_ptr<MessageDescriptor> wrap_relayed_wire_frame(uint8_t const *raw_wire_bytes, std::size_t const raw_wire_length, std::size_t const wire_prefix_length, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::string_view const effective_subject, std::chrono::steady_clock::time_point const creation_time);

        /**
         * @brief Partition and encode a message payload into pooled MessageDescriptors with an explicit origin timestamp.
         * @param subject Topic subject string view.
         * @param payload_data Binary payload data pointer.
         * @param payload_size Binary payload length in bytes.
         * @param reliability_mode Target reliability mode.
         * @param sequence_number Logical message sequence number.
         * @param origin_timestamp_milliseconds Origin creation timestamp in milliseconds written on the wire.
         * @param local_creation_time Monotonic creation time assigned to emitted descriptors.
         * @param source_identifier_override Optional source node identifier overriding stored local node identifier.
         * @returns Vector of pooled MessageDescriptors, or empty vector on validation or allocation failure.
         */
        [[nodiscard]] std::vector<std::shared_ptr<MessageDescriptor>> slice_data_frames(std::string_view const subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode, uint64_t const sequence_number, int64_t const origin_timestamp_milliseconds, std::chrono::steady_clock::time_point const local_creation_time, std::optional<NodeIdentifier> const &source_identifier_override = std::nullopt);

        /**
         * @brief Partition and encode a message payload into pooled MessageDescriptors using current system wall time.
         * @param subject Topic subject string view.
         * @param payload_data Binary payload data pointer.
         * @param payload_size Binary payload length in bytes.
         * @param reliability_mode Target reliability mode.
         * @param sequence_number Logical message sequence number.
         * @param local_creation_time Monotonic creation time assigned to emitted descriptors.
         * @param source_identifier_override Optional source node identifier overriding stored local node identifier.
         * @returns Vector of pooled MessageDescriptors, or empty vector on validation or allocation failure.
         */
        [[nodiscard]] std::vector<std::shared_ptr<MessageDescriptor>> slice_data_frames(std::string_view const subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode, uint64_t const sequence_number, std::chrono::steady_clock::time_point const local_creation_time, std::optional<NodeIdentifier> const &source_identifier_override = std::nullopt);

        /**
         * @brief Pop the next queued completed assembly wrapped as a Message with delivery metadata.
         * @returns Optional PoppedNativeMessage, or std::nullopt if empty or waiting on arena capacity.
         */
        [[nodiscard]] std::optional<PoppedNativeMessage> pop_completed_message();

    private:
        /**
         * @brief Query count of currently available pooled MessageDescriptor objects (for test inspection).
         * @returns Available pooled descriptor count.
         */
        [[nodiscard]] std::size_t available_descriptors_count() const noexcept;

        /**
         * @brief Query configured preallocated MessageDescriptor pool capacity (for test inspection).
         * @returns Pooled descriptor capacity.
         */
        [[nodiscard]] std::size_t descriptor_pool_capacity() const noexcept;

        /**
         * @brief Shared free list managing preallocated pooled MessageDescriptor instances on the reactor thread.
         */
        struct DescriptorPoolState
        {
            /**
             * @brief Configured preallocated pool capacity.
             */
            std::size_t capacity{0U};

            /**
             * @brief Free list of idle preallocated MessageDescriptor raw pointers.
             */
            std::vector<MessageDescriptor *> free_list{};

            /**
             * @brief Destroy pooled free-list descriptors when last shared reference releases.
             */
            ~DescriptorPoolState()
            {
                for (MessageDescriptor *descriptor : this->free_list)
                    delete descriptor;
                this->free_list.clear();
            }
        };

        /**
         * @brief Lockable queue accumulating retired core lease tokens from off-thread destructors.
         */
        std::shared_ptr<RetiredBufferTokenQueue> m_retired_tokens;

        /**
         * @brief Preallocated MessageDescriptor object pool state shared safely with active descriptors.
         */
        std::shared_ptr<DescriptorPoolState> m_descriptor_pool_state;

        /**
         * @brief Owned single-threaded Sans-I/O protocol core holding private arena, identities, and pipelines.
         */
        core::MeshCore m_core;

        /**
         * @brief Immutable snapshot of the local node identifier returned by reference.
         */
        NodeIdentifier m_cached_local_node_identifier;
    };
} // namespace sss::communication
