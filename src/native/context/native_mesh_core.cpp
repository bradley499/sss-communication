#include "context/native_mesh_core.hpp"
#include "hash_utility.hpp"

#include <libwebsockets.h>

#include <algorithm>
#include <cstring>
#include <mutex>
#include <utility>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Zero-copy leading pre-padding bytes required by libwebsockets ahead of payload data.
         */
        constexpr std::size_t LIBWEBSOCKETS_PRE_PADDING = LWS_PRE;

        /**
         * @brief Minimum leased buffer table preallocation capacity for native operation.
         */
        constexpr std::size_t MINIMUM_NATIVE_LEASE_CAPACITY = 256U;

        /**
         * @brief Minimum single frame length bound used for handshake frames during stream defragmentation.
         */
        constexpr std::size_t MINIMUM_HANDSHAKE_FRAME_BOUND_BYTES = 1024U;

        /**
         * @brief Translate native YAML Configuration into a core::MeshCoreConfiguration structure.
         * @param configuration Validated native runtime configuration object.
         * @returns Populated core::MeshCoreConfiguration structure.
         */
        [[nodiscard]] core::MeshCoreConfiguration build_native_mesh_core_configuration(Configuration const &configuration) noexcept
        {
            core::MeshCoreConfiguration core_configuration;
            core_configuration.arena_size_bytes = configuration.arena_size_bytes();
            core_configuration.arena_slot_size_bytes = configuration.buffer_size_bytes();
            core_configuration.arena_maximum_heap_overflow_bytes = configuration.maximum_heap_overflow_bytes();
            core_configuration.maximum_message_size_bytes = configuration.maximum_message_size_bytes();
            core_configuration.maximum_frame_payload_bytes = (std::max<std::size_t>(configuration.buffer_size_bytes(), MINIMUM_HANDSHAKE_FRAME_BOUND_BYTES) + core::MESH_CORE_DEFAULT_STREAM_SAFETY_MARGIN_BYTES);
            core_configuration.drop_cache_capacity = configuration.dropped_message_cache_size();
            core_configuration.deduplication_cache_capacity = configuration.deduplication_cache_size();
            core_configuration.maximum_orphaned_packets_per_peer = configuration.maximum_orphaned_packets_per_peer();
            core_configuration.unreliable_reassembly_timeout_milliseconds = configuration.unreliable_reassembly_timeout_milliseconds();
            core_configuration.reliable_reassembly_timeout_milliseconds = configuration.reliable_reassembly_timeout_milliseconds();
            core_configuration.reassembly_inline_chunk_capacity = configuration.reassembly_inline_chunk_capacity();
            core_configuration.reassembly_context_pool_capacity = configuration.reassembly_context_pool_capacity();
            core_configuration.enable_ingress_saturation_drop = configuration.enable_ingress_saturation_drop();
            core_configuration.ingress_saturation_drop_threshold = configuration.ingress_saturation_drop_threshold();
            core_configuration.wire_headroom_bytes = LIBWEBSOCKETS_PRE_PADDING;
            core_configuration.leased_message_buffer_capacity = std::max<std::size_t>(MINIMUM_NATIVE_LEASE_CAPACITY, configuration.message_descriptor_pool_capacity());
            core_configuration.maximum_active_reassembly_contexts = 0U;
            core_configuration.reassembly_small_chunk_slot_count = configuration.reassembly_small_chunk_slot_count();
            core_configuration.reassembly_large_chunk_slot_count = configuration.reassembly_large_chunk_slot_count();
            core_configuration.reassembly_preallocated_chunk_capacity = configuration.reassembly_preallocated_chunk_capacity();
            core_configuration.stream_decoder_buffer_capacity = configuration.stream_decoder_buffer_capacity();
            return core_configuration;
        }
    } // namespace

    NativeMeshCore::NativeMeshCore(Configuration const &configuration, NodeIdentifier const &local_node_identifier)
        : m_retired_tokens(std::make_shared<RetiredBufferTokenQueue>()),
          m_descriptor_pool_state(std::make_shared<DescriptorPoolState>()),
          m_core(build_native_mesh_core_configuration(configuration)),
          m_cached_local_node_identifier(local_node_identifier)
    {
        this->m_core.set_local_node_identifier(local_node_identifier);

        std::size_t const pool_capacity = configuration.message_descriptor_pool_capacity();
        this->m_descriptor_pool_state->capacity = pool_capacity;
        this->m_descriptor_pool_state->free_list.reserve(pool_capacity);
        for (std::size_t descriptor_index = 0U; descriptor_index < pool_capacity; ++descriptor_index)
        {
            MessageDescriptor *const descriptor = new MessageDescriptor();
            descriptor->set_pooled(true);
            this->m_descriptor_pool_state->free_list.push_back(descriptor);
        }
    }

    NativeMeshCore::~NativeMeshCore()
    {
        this->flush_retired_buffers();
    }

    void NativeMeshCore::flush_retired_buffers() noexcept
    {
        if (this->m_retired_tokens == nullptr)
            return;

        std::vector<uint64_t> tokens_to_release;
        {
            std::lock_guard<std::mutex> retired_lock(this->m_retired_tokens->mutex);
            if (this->m_retired_tokens->tokens.empty())
                return;
            tokens_to_release.swap(this->m_retired_tokens->tokens);
        }

        for (uint64_t const buffer_token : tokens_to_release)
            (void)this->m_core.release_buffer(buffer_token);
    }

    core::MeshCore &NativeMeshCore::core() noexcept
    {
        return this->m_core;
    }

    core::MeshCore const &NativeMeshCore::core() const noexcept
    {
        return this->m_core;
    }

    Message NativeMeshCore::wrap_assembled_message(core::AssembledMessageBuffer &&assembled_buffer, std::string_view const subject_override) const
    {
        std::string subject_string(!subject_override.empty() ? subject_override : assembled_buffer.subject);
        if ((assembled_buffer.payload_size == 0U) || (assembled_buffer.payload_buffer.data == nullptr))
            return Message{std::move(subject_string), assembled_buffer.source_node_identifier, assembled_buffer.timestamp_milliseconds, nullptr, 0U};

        uint64_t const buffer_token = assembled_buffer.payload_buffer.token;
        std::shared_ptr<void> backing_pin = std::move(assembled_buffer.payload_buffer.storage_pin);
        std::shared_ptr<RetiredBufferTokenQueue> const retired_tokens = this->m_retired_tokens;
        uint8_t const *const payload_pointer = assembled_buffer.payload_buffer.data;

        std::shared_ptr<uint8_t const[]> payload_storage(payload_pointer,
                                                         [buffer_token, backing_pin = std::move(backing_pin), retired_tokens](uint8_t const *) mutable noexcept
                                                         {
                                                             backing_pin.reset();
                                                             if ((buffer_token != core::INVALID_BUFFER_TOKEN) && (retired_tokens != nullptr))
                                                             {
                                                                 std::lock_guard<std::mutex> retired_lock(retired_tokens->mutex);
                                                                 retired_tokens->tokens.push_back(buffer_token);
                                                             }
                                                         });

        return Message{std::move(subject_string), assembled_buffer.source_node_identifier, assembled_buffer.timestamp_milliseconds, std::move(payload_storage), assembled_buffer.payload_size};
    }

    std::shared_ptr<MessageDescriptor> NativeMeshCore::wrap_leased_wire_frame(core::LeasedBuffer &&leased_buffer, std::size_t const wire_offset, std::size_t const wire_length, std::size_t const varint_length, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::chrono::steady_clock::time_point const creation_time, bool const is_terminal_chunk, std::string const &subject, NodeIdentifier const &source_node_identifier)
    {
        if ((leased_buffer.data == nullptr) || (wire_length == 0U))
        {
            if (leased_buffer.token != core::INVALID_BUFFER_TOKEN)
                (void)this->m_core.release_buffer(leased_buffer.token);
            return nullptr;
        }

        MessageDescriptor *raw_descriptor = nullptr;
        if (!this->m_descriptor_pool_state->free_list.empty())
        {
            raw_descriptor = this->m_descriptor_pool_state->free_list.back();
            this->m_descriptor_pool_state->free_list.pop_back();
        }

        if (raw_descriptor != nullptr)
        {
            raw_descriptor->reset(std::move(leased_buffer), wire_offset, wire_length, varint_length, this->m_retired_tokens, sequence_number, chunk_index, total_chunks, reliability_mode, creation_time, is_terminal_chunk, subject, source_node_identifier);
        }
        else
        {
            raw_descriptor = new MessageDescriptor(std::move(leased_buffer), wire_offset, wire_length, varint_length, this->m_retired_tokens, sequence_number, chunk_index, total_chunks, reliability_mode, creation_time, is_terminal_chunk, subject, source_node_identifier);
            raw_descriptor->set_pooled(false);
        }

        std::shared_ptr<DescriptorPoolState> pool_state = this->m_descriptor_pool_state;
        return std::shared_ptr<MessageDescriptor>(raw_descriptor,
                                                  [pool_state = std::move(pool_state)](MessageDescriptor *const pointer) noexcept
                                                  {
                                                      if (pointer == nullptr)
                                                          return;

                                                      pointer->release();
                                                      if (pointer->is_pooled() && (pool_state != nullptr))
                                                      {
                                                          pool_state->free_list.push_back(pointer);
                                                          return;
                                                      }
                                                      delete pointer;
                                                  });
    }

    NodeIdentifier const &NativeMeshCore::local_node_identifier() const noexcept
    {
        return this->m_cached_local_node_identifier;
    }

    void NativeMeshCore::set_local_node_identifier(NodeIdentifier const &node_identifier) noexcept
    {
        this->m_cached_local_node_identifier = node_identifier;
        this->m_core.set_local_node_identifier(node_identifier);
    }

    std::size_t NativeMeshCore::available_descriptors_count() const noexcept
    {
        return this->m_descriptor_pool_state->free_list.size();
    }

    std::size_t NativeMeshCore::descriptor_pool_capacity() const noexcept
    {
        return this->m_descriptor_pool_state->capacity;
    }

    std::shared_ptr<MessageDescriptor> NativeMeshCore::encode_handshake_frame(uint16_t const listen_port, std::chrono::steady_clock::time_point const creation_time)
    {
        this->flush_retired_buffers();
        std::size_t varint_length = 0U;
        std::size_t const wire_length = this->m_core.encode_handshake_into(nullptr, 0U, listen_port, &varint_length);
        if ((wire_length == 0U) || (varint_length == 0U))
            return nullptr;

        core::LeasedBuffer leased_buffer = this->m_core.acquire_buffer((LIBWEBSOCKETS_PRE_PADDING + wire_length));
        if ((leased_buffer.data == nullptr) || (leased_buffer.capacity < (LIBWEBSOCKETS_PRE_PADDING + wire_length)))
        {
            if (leased_buffer.token != core::INVALID_BUFFER_TOKEN)
                (void)this->m_core.release_buffer(leased_buffer.token);
            return nullptr;
        }

        std::size_t const encoded_bytes = this->m_core.encode_handshake_into((leased_buffer.data + LIBWEBSOCKETS_PRE_PADDING), (leased_buffer.capacity - LIBWEBSOCKETS_PRE_PADDING), listen_port, &varint_length);
        if (encoded_bytes != wire_length)
        {
            if (leased_buffer.token != core::INVALID_BUFFER_TOKEN)
                (void)this->m_core.release_buffer(leased_buffer.token);
            return nullptr;
        }

        NodeIdentifier const source_identifier = this->m_core.local_node_identifier();
        return this->wrap_leased_wire_frame(std::move(leased_buffer), LIBWEBSOCKETS_PRE_PADDING, wire_length, varint_length, 0ULL, 0U, 1U, ReliabilityMode::RELIABLE, creation_time, false, "", source_identifier);
    }

    std::shared_ptr<MessageDescriptor> NativeMeshCore::wrap_relayed_wire_frame(uint8_t const *raw_wire_bytes, std::size_t const raw_wire_length, std::size_t const wire_prefix_length, NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, std::string_view const effective_subject, std::chrono::steady_clock::time_point const creation_time)
    {
        if ((raw_wire_bytes == nullptr) || (raw_wire_length == 0U) || (wire_prefix_length == 0U) || (raw_wire_length <= wire_prefix_length) || (total_chunks == 0U))
            return nullptr;

        this->flush_retired_buffers();
        core::LeasedBuffer leased_buffer = this->m_core.acquire_buffer((LIBWEBSOCKETS_PRE_PADDING + raw_wire_length));
        if ((leased_buffer.data == nullptr) || (leased_buffer.capacity < (LIBWEBSOCKETS_PRE_PADDING + raw_wire_length)))
        {
            if (leased_buffer.token != core::INVALID_BUFFER_TOKEN)
                (void)this->m_core.release_buffer(leased_buffer.token);
            return nullptr;
        }

        std::memcpy((leased_buffer.data + LIBWEBSOCKETS_PRE_PADDING), raw_wire_bytes, raw_wire_length);
        return this->wrap_leased_wire_frame(std::move(leased_buffer), LIBWEBSOCKETS_PRE_PADDING, raw_wire_length, wire_prefix_length, sequence_number, chunk_index, total_chunks, reliability_mode, creation_time, (chunk_index == (total_chunks - 1U)), std::string(effective_subject), source_identifier);
    }

    std::vector<std::shared_ptr<MessageDescriptor>> NativeMeshCore::slice_data_frames(std::string_view const subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode, uint64_t const sequence_number, int64_t const origin_timestamp_milliseconds, std::chrono::steady_clock::time_point const local_creation_time, std::optional<NodeIdentifier> const &source_identifier_override)
    {
        if ((payload_size > 0U) && (payload_data == nullptr))
            return {};

        this->flush_retired_buffers();
        std::optional<core::OutboundChunkPlan> const outbound_plan = this->m_core.calculate_outbound_plan(subject, payload_size, reliability_mode);
        if (!outbound_plan.has_value() || (outbound_plan.value().total_chunks == 0U))
            return {};

        NodeIdentifier const effective_source = (source_identifier_override.has_value() ? source_identifier_override.value() : this->m_core.local_node_identifier());
        uint32_t const total_chunks = outbound_plan.value().total_chunks;
        uint64_t const subject_hash = core::hash_utility::compute_fnv1a_64(subject);
        std::vector<std::shared_ptr<MessageDescriptor>> descriptors;
        descriptors.reserve(total_chunks);

        std::size_t payload_offset = 0U;
        for (uint32_t chunk_index = 0U; chunk_index < total_chunks; ++chunk_index)
        {
            uint32_t const chunk_capacity = ((chunk_index == 0U) ? outbound_plan.value().chunk_zero_capacity : outbound_plan.value().continuation_capacity);
            std::size_t const remaining_bytes = (payload_size - payload_offset);
            std::size_t const slice_length = ((chunk_capacity == 0U) ? 0U : std::min<std::size_t>(remaining_bytes, static_cast<std::size_t>(chunk_capacity)));
            uint8_t const *const slice_pointer = ((slice_length > 0U) ? (payload_data + payload_offset) : nullptr);
            payload_offset += slice_length;

            std::string_view const chunk_subject_view = ((chunk_index == 0U) ? subject : std::string_view{});
            std::size_t varint_length = 0U;
            std::size_t const wire_length = this->m_core.encode_data_chunk_into(chunk_subject_view, sequence_number, chunk_index, total_chunks, reliability_mode, origin_timestamp_milliseconds, slice_pointer, slice_length, nullptr, 0U, source_identifier_override, &varint_length);
            if ((wire_length == 0U) || (varint_length == 0U))
            {
                descriptors.clear();
                this->flush_retired_buffers();
                return {};
            }

            core::LeasedBuffer leased_buffer = this->m_core.acquire_buffer((LIBWEBSOCKETS_PRE_PADDING + wire_length));
            if ((leased_buffer.data == nullptr) || (leased_buffer.capacity < (LIBWEBSOCKETS_PRE_PADDING + wire_length)))
            {
                if (leased_buffer.token != core::INVALID_BUFFER_TOKEN)
                    (void)this->m_core.release_buffer(leased_buffer.token);
                descriptors.clear();
                this->flush_retired_buffers();
                return {};
            }

            std::size_t const encoded_bytes = this->m_core.encode_data_chunk_into(chunk_subject_view, sequence_number, chunk_index, total_chunks, reliability_mode, origin_timestamp_milliseconds, slice_pointer, slice_length, (leased_buffer.data + LIBWEBSOCKETS_PRE_PADDING), (leased_buffer.capacity - LIBWEBSOCKETS_PRE_PADDING), source_identifier_override, &varint_length);
            if (encoded_bytes != wire_length)
            {
                if (leased_buffer.token != core::INVALID_BUFFER_TOKEN)
                    (void)this->m_core.release_buffer(leased_buffer.token);
                descriptors.clear();
                this->flush_retired_buffers();
                return {};
            }

            bool const is_terminal = (chunk_index == (total_chunks - 1U));
            std::shared_ptr<MessageDescriptor> descriptor = this->wrap_leased_wire_frame(std::move(leased_buffer), LIBWEBSOCKETS_PRE_PADDING, wire_length, varint_length, sequence_number, chunk_index, total_chunks, reliability_mode, local_creation_time, is_terminal, std::string(chunk_subject_view), effective_source);
            if (descriptor == nullptr)
            {
                descriptors.clear();
                this->flush_retired_buffers();
                return {};
            }

            descriptor->set_subject_hash(subject_hash);
            descriptors.push_back(std::move(descriptor));
        }

        return descriptors;
    }

    std::vector<std::shared_ptr<MessageDescriptor>> NativeMeshCore::slice_data_frames(std::string_view const subject, uint8_t const *payload_data, std::size_t const payload_size, ReliabilityMode const reliability_mode, uint64_t const sequence_number, std::chrono::steady_clock::time_point const local_creation_time, std::optional<NodeIdentifier> const &source_identifier_override)
    {
        int64_t const origin_timestamp_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        return this->slice_data_frames(subject, payload_data, payload_size, reliability_mode, sequence_number, origin_timestamp_milliseconds, local_creation_time, source_identifier_override);
    }

    std::optional<PoppedNativeMessage> NativeMeshCore::pop_completed_message()
    {
        this->flush_retired_buffers();

        core::AssembledMessageBuffer assembled_buffer;
        std::string subject_storage;
        if (!this->m_core.pop_completed_message(assembled_buffer, subject_storage))
            return std::nullopt;

        PoppedNativeMessage popped;
        popped.sequence_number = assembled_buffer.sequence_number;
        popped.reliability_mode = assembled_buffer.reliability_mode;
        popped.stream_handle = assembled_buffer.stream_handle;
        popped.message = this->wrap_assembled_message(std::move(assembled_buffer), std::string_view(subject_storage));
        return popped;
    }
} // namespace sss::communication
