#include "messaging/message_slicer.hpp"

#include "memory/memory_arena.hpp"
#include "memory/slot_descriptor.hpp"
#include "utility/hash_utility.hpp"
#include "utility/variable_length_integer_codec.hpp"

#include "communication.pb.h"
#include <libwebsockets.h>

#include <limits>
#include <utility>

#include <linux/ipv6.h>
#include <netinet/ip6.h>
#include <netinet/udp.h>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Zero-copy leading pre-padding required by libwebsockets for framing.
         */
        constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = LWS_PRE;

        /**
         * @brief Standard IPv6 minimum Maximum Transmission Unit per RFC 8200 (1280 bytes).
         */
        constexpr std::size_t IPV6_MINIMUM_MAXIMUM_TRANSMISSION_UNIT = IPV6_MIN_MTU;

        /**
         * @brief Byte size of standard IPv6 fixed header (40 bytes).
         */
        constexpr std::size_t IPV6_HEADER_SIZE = sizeof(struct ip6_hdr);

        /**
         * @brief Byte size of standard UDP datagram header (8 bytes).
         */
        constexpr std::size_t UDP_HEADER_SIZE = sizeof(struct udphdr);

        /**
         * @brief Conservative byte overhead estimate for QUIC short header and AEAD authentication tag (32 bytes).
         */
        constexpr std::size_t QUIC_TRANSPORT_OVERHEAD = 32;

        /**
         * @brief Target maximum datagram frame boundary ensuring UDP packets avoid IP fragmentation (1200 bytes).
         */
        constexpr std::size_t TARGET_DATAGRAM_MAXIMUM_TRANSMISSION_UNIT = (((IPV6_MINIMUM_MAXIMUM_TRANSMISSION_UNIT - IPV6_HEADER_SIZE) - UDP_HEADER_SIZE) - QUIC_TRANSPORT_OVERHEAD);

        /**
         * @brief Estimated base wire overhead for Protocol Buffers message framing (64 bytes).
         */
        constexpr std::size_t PROTOBUF_BASE_OVERHEAD = 64;

        /**
         * @brief Conservative buffer allowance for variable length framing overheads (512 bytes).
         */
        constexpr std::size_t FRAME_OVERHEAD_ALLOWANCE = 512;
    } // namespace

    namespace message_slicer
    {
        std::size_t calculate_chunk_payload_size(MemoryArena const &arena, ReliabilityMode reliability_mode) noexcept
        {
            std::size_t const slot_size = arena.slot_size_bytes();

            // Unreliable messages transmit as datagrams bounded by the calculated network MTU and slot size
            if (reliability_mode == ReliabilityMode::UNRELIABLE)
            {
                std::size_t const slot_wire_budget = ((slot_size > LIBWEBSOCKETS_PRE_PADDING) ? (slot_size - LIBWEBSOCKETS_PRE_PADDING) : 0);
                std::size_t const effective_datagram_budget = std::min(TARGET_DATAGRAM_MAXIMUM_TRANSMISSION_UNIT, slot_wire_budget);
                if (effective_datagram_budget > PROTOBUF_BASE_OVERHEAD)
                    return (effective_datagram_budget - PROTOBUF_BASE_OVERHEAD);
                return 1;
            }

            // Reliable streams transmit over stream frames using memory arena slot capacity
            if (slot_size > FRAME_OVERHEAD_ALLOWANCE)
                return (slot_size - FRAME_OVERHEAD_ALLOWANCE);

            if (slot_size > (LIBWEBSOCKETS_PRE_PADDING + PROTOBUF_BASE_OVERHEAD))
                return (slot_size - (LIBWEBSOCKETS_PRE_PADDING + PROTOBUF_BASE_OVERHEAD));

            return 1;
        }

        std::size_t calculate_initial_chunk_payload_size(MemoryArena const &arena, std::string_view subject, ReliabilityMode reliability_mode) noexcept
        {
            std::size_t const slot_size = arena.slot_size_bytes();
            if (reliability_mode == ReliabilityMode::UNRELIABLE)
            {
                std::size_t const slot_wire_budget = ((slot_size > LIBWEBSOCKETS_PRE_PADDING) ? (slot_size - LIBWEBSOCKETS_PRE_PADDING) : 0);
                std::size_t const effective_datagram_budget = std::min(TARGET_DATAGRAM_MAXIMUM_TRANSMISSION_UNIT, slot_wire_budget);
                std::size_t const initial_chunk_metadata = (PROTOBUF_BASE_OVERHEAD + subject.size());
                if (effective_datagram_budget > initial_chunk_metadata)
                    return (effective_datagram_budget - initial_chunk_metadata);
                return 0;
            }

            std::size_t const default_chunk_capacity = calculate_chunk_payload_size(arena, reliability_mode);
            std::size_t const initial_slot_overhead = (LIBWEBSOCKETS_PRE_PADDING + PROTOBUF_BASE_OVERHEAD + subject.size());
            std::size_t const maximum_slot_initial_payload = ((slot_size > initial_slot_overhead) ? (slot_size - initial_slot_overhead) : 0);
            return std::min(default_chunk_capacity, maximum_slot_initial_payload);
        }

        uint32_t calculate_total_chunks(MemoryArena const &arena, std::string_view subject, std::size_t payload_size, ReliabilityMode reliability_mode) noexcept
        {
            std::size_t const default_chunk_capacity = calculate_chunk_payload_size(arena, reliability_mode);
            std::size_t const initial_chunk_capacity = calculate_initial_chunk_payload_size(arena, subject, reliability_mode);

            // Determine total chunks dynamically based on chunk 0 capacity and continuation capacities
            std::size_t total_chunks_count = 1;
            if (payload_size > initial_chunk_capacity)
            {
                std::size_t const remaining_payload_size = (payload_size - initial_chunk_capacity);
                std::size_t const continuation_chunk_capacity = ((default_chunk_capacity > 0) ? default_chunk_capacity : 1);
                total_chunks_count = (1 + ((remaining_payload_size - 1) / continuation_chunk_capacity) + 1);
            }
            if (total_chunks_count > static_cast<std::size_t>(std::numeric_limits<uint32_t>::max()))
                return std::numeric_limits<uint32_t>::max();
            return static_cast<uint32_t>(total_chunks_count);
        }

        std::vector<std::shared_ptr<MessageDescriptor>> slice(MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, std::string_view subject, uint8_t const *payload_data, std::size_t payload_size, ReliabilityMode reliability_mode, uint64_t sequence_number, int64_t origin_timestamp_milliseconds, std::chrono::steady_clock::time_point local_creation_time, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool)
        {
            if (subject.empty() || (subject.size() > MAXIMUM_SUBJECT_LENGTH))
                return {};

            if ((payload_size > 0) && (payload_data == nullptr))
                return {};

            std::size_t const default_chunk_capacity = calculate_chunk_payload_size(arena, reliability_mode);
            std::size_t const initial_chunk_capacity = calculate_initial_chunk_payload_size(arena, subject, reliability_mode);

            // Determine total chunks dynamically based on chunk 0 capacity and continuation capacities
            uint32_t const total_chunks = calculate_total_chunks(arena, subject, payload_size, reliability_mode);
            if ((total_chunks == 0) || (total_chunks > MAXIMUM_SLICER_CHUNKS_PER_SEQUENCE))
                return {};

            std::vector<std::shared_ptr<MessageDescriptor>> descriptors;
            descriptors.reserve(total_chunks);
            uint64_t const subject_hash = hash_utility::compute_fnv1a_64(subject);

            proto::MeshFrame mesh_frame;
            mesh_frame.set_mode(((reliability_mode == ReliabilityMode::RELIABLE) ? proto::ReliabilityMode::RELIABLE : proto::ReliabilityMode::UNRELIABLE));
            mesh_frame.set_source_universally_unique_identifier(node_identifier_bytes.data(), node_identifier_bytes.size());

            auto *data_frame = mesh_frame.mutable_data();
            data_frame->set_sequence_number(sequence_number);
            data_frame->set_total_chunks(total_chunks);
            data_frame->set_timestamp_milliseconds(origin_timestamp_milliseconds);

            std::size_t current_payload_offset = 0;

            for (uint32_t chunk_index = 0; chunk_index < total_chunks; ++chunk_index)
            {
                std::size_t const capacity_for_chunk = ((chunk_index == 0) ? initial_chunk_capacity : default_chunk_capacity);
                std::size_t const remaining_payload = ((payload_size > current_payload_offset) ? (payload_size - current_payload_offset) : 0);
                std::size_t const current_chunk_size = ((capacity_for_chunk > remaining_payload) ? remaining_payload : capacity_for_chunk);

                data_frame->set_chunk_index(chunk_index);
                if ((current_chunk_size > 0) && (payload_data != nullptr))
                    data_frame->set_payload((payload_data + current_payload_offset), current_chunk_size);
                else
                    data_frame->clear_payload();

                // Chunk zero carries the subject; continuation chunks omit subject
                if (chunk_index == 0)
                    data_frame->set_subject(subject.data(), subject.size());
                else
                    data_frame->clear_subject();

                std::size_t const protobuf_size = mesh_frame.ByteSizeLong();
                std::size_t const varint_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
                std::size_t const total_wire_length = (varint_length + protobuf_size);

                SlotDescriptor allocated_slot = arena.acquire_slot(total_wire_length + LIBWEBSOCKETS_PRE_PADDING);
                if (!allocated_slot.is_valid())
                    // Rollback: descriptors vector will deallocate partially acquired slots through custom deleters
                    return {};

                current_payload_offset += current_chunk_size;

                uint8_t *slot_buffer = allocated_slot.buffer_pointer();
                uint8_t *wire_destination = (slot_buffer + LIBWEBSOCKETS_PRE_PADDING);
                variable_length_integer_codec::encode_uint32(wire_destination, static_cast<uint32_t>(protobuf_size));

                uint8_t *protobuf_destination = (wire_destination + varint_length);
                mesh_frame.SerializeToArray(protobuf_destination, static_cast<int>(protobuf_size));

                bool const is_terminal = (chunk_index == (total_chunks - 1));

                std::string const chunk_descriptor_subject = ((chunk_index == 0) ? std::string(subject) : std::string{});

                std::shared_ptr<MessageDescriptor> descriptor;
                if (descriptor_pool != nullptr)
                    descriptor = descriptor_pool->acquire_descriptor(std::move(allocated_slot), nullptr, LIBWEBSOCKETS_PRE_PADDING, total_wire_length, varint_length, protobuf_size, sequence_number, chunk_index, total_chunks, reliability_mode, local_creation_time, is_terminal, chunk_descriptor_subject, node_identifier_bytes);
                else
                    descriptor = std::make_shared<MessageDescriptor>(std::move(allocated_slot), nullptr, LIBWEBSOCKETS_PRE_PADDING, total_wire_length, varint_length, protobuf_size, sequence_number, chunk_index, total_chunks, reliability_mode, local_creation_time, is_terminal, chunk_descriptor_subject, node_identifier_bytes);

                if (!descriptor)
                    return {};

                descriptor->set_subject_hash(subject_hash);
                descriptors.push_back(std::move(descriptor));
            }

            return descriptors;
        }

        std::vector<std::shared_ptr<MessageDescriptor>> slice(MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, std::string_view subject, uint8_t const *payload_data, std::size_t payload_size, ReliabilityMode reliability_mode, uint64_t sequence_number, std::chrono::steady_clock::time_point timestamp, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool)
        {
            int64_t const origin_timestamp_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
            return slice(arena, node_identifier_bytes, subject, payload_data, payload_size, reliability_mode, sequence_number, origin_timestamp_milliseconds, timestamp, descriptor_pool);
        }

        std::vector<std::shared_ptr<MessageDescriptor>> slice(MemoryArena &arena, NodeIdentifier const &node_identifier_bytes, std::string_view subject, std::vector<uint8_t> const &payload, ReliabilityMode reliability_mode, uint64_t sequence_number, std::chrono::steady_clock::time_point timestamp, std::shared_ptr<MessageDescriptorPool> const &descriptor_pool)
        {
            return slice(arena, node_identifier_bytes, subject, payload.data(), payload.size(), reliability_mode, sequence_number, timestamp, descriptor_pool);
        }
    } // namespace message_slicer
} // namespace sss::communication
