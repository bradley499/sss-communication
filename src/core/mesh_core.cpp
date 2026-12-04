#include "public/mesh_core.hpp"

#include "arena/slot_descriptor.hpp"
#include "framing/variable_length_integer_codec.hpp"
#include "framing/wire_codec.hpp"

#include <cstdlib>
#include <limits>
#include <utility>

namespace sss::communication::core
{
    namespace
    {
        /**
         * @brief Bit shift count moving a 32-bit generation counter into the upper half of a 64-bit buffer token.
         */
        constexpr uint32_t BUFFER_TOKEN_GENERATION_SHIFT = 32U;

        /**
         * @brief Bitmask isolating the 32-bit lease table slot index from a 64-bit buffer token.
         */
        constexpr uint64_t BUFFER_TOKEN_INDEX_MASK = 0xFFFFFFFFULL;

        /**
         * @brief Initial non-zero outbound logical sequence counter assigned after construction or reset.
         */
        constexpr uint64_t INITIAL_OUTBOUND_SEQUENCE_NUMBER = 1ULL;

        /**
         * @brief Translate top-level MeshCoreConfiguration fields into an InboundProtocolConfiguration instance.
         * @param configuration Top-level MeshCore configuration values.
         * @returns Populated InboundProtocolConfiguration instance.
         */
        [[nodiscard]] InboundProtocolConfiguration build_inbound_protocol_configuration(MeshCoreConfiguration const &configuration) noexcept
        {
            InboundProtocolConfiguration protocol_configuration;
            protocol_configuration.drop_cache_capacity = configuration.drop_cache_capacity;
            protocol_configuration.deduplication_cache_capacity = configuration.deduplication_cache_capacity;
            protocol_configuration.maximum_orphaned_packets_per_peer = configuration.maximum_orphaned_packets_per_peer;
            protocol_configuration.unreliable_reassembly_timeout_milliseconds = configuration.unreliable_reassembly_timeout_milliseconds;
            protocol_configuration.reliable_reassembly_timeout_milliseconds = configuration.reliable_reassembly_timeout_milliseconds;
            protocol_configuration.reassembly_inline_chunk_capacity = configuration.reassembly_inline_chunk_capacity;
            protocol_configuration.reassembly_context_pool_capacity = configuration.reassembly_context_pool_capacity;
            protocol_configuration.maximum_message_size_bytes = configuration.maximum_message_size_bytes;
            protocol_configuration.enable_ingress_saturation_drop = configuration.enable_ingress_saturation_drop;
            protocol_configuration.ingress_saturation_drop_threshold = configuration.ingress_saturation_drop_threshold;
            protocol_configuration.wire_headroom_bytes = configuration.wire_headroom_bytes;
            protocol_configuration.maximum_active_reassembly_contexts = configuration.maximum_active_reassembly_contexts;
            protocol_configuration.maximum_frame_payload_bytes = configuration.maximum_frame_payload_bytes;
            protocol_configuration.reassembly_small_chunk_slot_count = configuration.reassembly_small_chunk_slot_count;
            protocol_configuration.reassembly_large_chunk_slot_count = configuration.reassembly_large_chunk_slot_count;
            protocol_configuration.reassembly_preallocated_chunk_capacity = configuration.reassembly_preallocated_chunk_capacity;
            protocol_configuration.stream_decoder_buffer_capacity = configuration.stream_decoder_buffer_capacity;
            return protocol_configuration;
        }

        /**
         * @brief Serialize one frame with a leading varint length prefix using an arbitrary encoder functor.
         * @tparam EncoderFunctor Callable accepting `(uint8_t *destination_buffer, std::size_t destination_capacity)` and returning bytes written.
         * @param protobuf_size Pre-measured byte length of the serialized protobuf payload.
         * @param destination_buffer Target output byte buffer.
         * @param destination_capacity Total byte capacity of destination_buffer.
         * @param encoder Encoder functor writing the protobuf payload into destination storage.
         * @returns Total serialized wire bytes written (varint + protobuf), or zero on overflow or encoding failure.
         */
        template <typename EncoderFunctor> [[nodiscard]] std::size_t encode_frame_with_varint_into(std::size_t const protobuf_size, uint8_t *destination_buffer, std::size_t const destination_capacity, EncoderFunctor &&encoder) noexcept
        {
            if ((destination_buffer == nullptr) || (protobuf_size == 0U) || (protobuf_size > static_cast<std::size_t>(std::numeric_limits<int>::max())))
                return 0U;

            std::size_t const varint_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
            if ((protobuf_size > destination_capacity) || (varint_length > (destination_capacity - protobuf_size)))
                return 0U;

            variable_length_integer_codec::encode_uint32(destination_buffer, static_cast<uint32_t>(protobuf_size));
            std::size_t const written_bytes = encoder((destination_buffer + varint_length), protobuf_size);
            if (written_bytes != protobuf_size)
                return 0U;

            return (varint_length + protobuf_size);
        }
    } // namespace

    MeshCore::MeshCore(MeshCoreConfiguration const &configuration)
        : m_configuration(configuration),
          m_arena(configuration.arena_size_bytes, configuration.arena_slot_size_bytes, configuration.arena_maximum_heap_overflow_bytes),
          m_protocol_engine(this->m_arena, build_inbound_protocol_configuration(configuration)),
          m_local_node_identifier{},
          m_has_local_node_identifier(false),
          m_next_outbound_sequence_number(INITIAL_OUTBOUND_SEQUENCE_NUMBER),
          m_leased_message_buffers(configuration.leased_message_buffer_capacity),
          m_free_lease_indices(),
          m_active_leased_buffers_count(0U)
    {
        this->m_free_lease_indices.reserve(this->m_leased_message_buffers.size());
        for (std::size_t countdown = this->m_leased_message_buffers.size(); countdown > 0U; --countdown)
            this->m_free_lease_indices.push_back(static_cast<uint32_t>((countdown - 1U)));
    }

    MeshCore::~MeshCore()
    {
        this->release_all_leased_buffers();
    }

    void MeshCore::release_lease_entry_at(std::size_t const entry_index) noexcept
    {
        LeasedMessageBufferEntry &entry = this->m_leased_message_buffers[entry_index];
        if (entry.is_heap_fallback)
        {
            entry.heap_pin.reset();
            this->m_arena.release_heap_overflow(entry.allocation_size);
        }
        else
        {
            this->m_arena.return_slot(entry.slab_pointer, entry.slot_index, entry.allocation_size, false);
        }

        entry.occupied = false;
        entry.is_heap_fallback = false;
        entry.slot_index = 0U;
        entry.allocation_size = 0U;
        entry.slab_pointer = nullptr;
        ++entry.generation;
        if (entry.generation == 0U)
            entry.generation = INITIAL_LEASE_GENERATION;
        this->m_free_lease_indices.push_back(static_cast<uint32_t>(entry_index));
        if (this->m_active_leased_buffers_count > 0U)
            --this->m_active_leased_buffers_count;
    }

    void MeshCore::release_all_leased_buffers() noexcept
    {
        for (std::size_t entry_index = 0U; entry_index < this->m_leased_message_buffers.size(); ++entry_index)
            if (this->m_leased_message_buffers[entry_index].occupied)
                this->release_lease_entry_at(entry_index);
        this->m_active_leased_buffers_count = 0U;
    }

    uint8_t *MeshCore::acquire_lease_entry(SlotDescriptor &slot, std::shared_ptr<void> &backing_pin_output, uint64_t &buffer_token_output, std::size_t &buffer_capacity_output)
    {
        backing_pin_output.reset();
        buffer_token_output = INVALID_BUFFER_TOKEN;
        buffer_capacity_output = 0U;
        if (!slot.is_valid())
            return nullptr;

        if (this->m_free_lease_indices.empty())
        {
            if ((this->m_configuration.arena_maximum_heap_overflow_bytes == 0U) || (this->m_leased_message_buffers.size() >= static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())))
            {
                slot.reset();
                return nullptr;
            }
            std::size_t const appended_index = this->m_leased_message_buffers.size();
            this->m_leased_message_buffers.emplace_back();
            this->m_free_lease_indices.push_back(static_cast<uint32_t>(appended_index));
        }

        uint32_t const table_index = this->m_free_lease_indices.back();
        this->m_free_lease_indices.pop_back();

        LeasedMessageBufferEntry &entry = this->m_leased_message_buffers[static_cast<std::size_t>(table_index)];
        if (entry.generation == 0U)
            entry.generation = INITIAL_LEASE_GENERATION;

        bool const is_heap_fallback = slot.is_heap_fallback();
        std::size_t const slot_index = slot.slot_index();
        std::size_t const allocation_size = slot.allocation_size();
        uint8_t *const raw_pointer = slot.release();

        entry.occupied = true;
        entry.is_heap_fallback = is_heap_fallback;
        entry.slot_index = (is_heap_fallback ? 0U : slot_index);
        entry.allocation_size = allocation_size;

        if (is_heap_fallback)
        {
            entry.slab_pointer = nullptr;
            entry.heap_pin = std::shared_ptr<void>(raw_pointer,
                                                   [](void *pointer) noexcept
                                                   {
                                                       std::free(pointer);
                                                   });
            backing_pin_output = entry.heap_pin;
        }
        else
        {
            entry.slab_pointer = raw_pointer;
            entry.heap_pin.reset();
            backing_pin_output = this->m_arena.base_storage_pin();
        }

        buffer_token_output = ((static_cast<uint64_t>(entry.generation) << BUFFER_TOKEN_GENERATION_SHIFT) | static_cast<uint64_t>(table_index));
        buffer_capacity_output = allocation_size;
        ++this->m_active_leased_buffers_count;
        return raw_pointer;
    }

    AssembledMessageBuffer MeshCore::lease_assembled_slot(AssembledSlotMessage &assembled_slot, std::string_view const subject_view)
    {
        AssembledMessageBuffer result;
        result.subject = subject_view;
        result.source_node_identifier = assembled_slot.source_node_identifier;
        result.timestamp_milliseconds = assembled_slot.timestamp_milliseconds;
        result.payload_size = assembled_slot.payload_size;

        if ((assembled_slot.payload_size == 0U) || !assembled_slot.payload_slot.is_valid())
        {
            assembled_slot.payload_slot.reset();
            result.payload_buffer = LeasedBuffer{};
            return result;
        }

        std::shared_ptr<void> backing_pin;
        uint64_t buffer_token = INVALID_BUFFER_TOKEN;
        std::size_t buffer_capacity = 0U;
        uint8_t *const raw_pointer = this->acquire_lease_entry(assembled_slot.payload_slot, backing_pin, buffer_token, buffer_capacity);
        if (raw_pointer == nullptr)
            return AssembledMessageBuffer{};

        result.payload_buffer.data = raw_pointer;
        result.payload_buffer.capacity = buffer_capacity;
        result.payload_buffer.token = buffer_token;
        result.payload_buffer.storage_pin = std::move(backing_pin);
        return result;
    }

    SlotBufferLeaseCallback MeshCore::make_slot_lease_callback() noexcept
    {
        return [this](AssembledSlotMessage &&slot_message) -> AssembledMessageBuffer
        {
            return this->lease_assembled_slot(slot_message, slot_message.subject_view());
        };
    }

    void MeshCore::reset() noexcept
    {
        this->release_all_leased_buffers();
        this->m_protocol_engine.reset();
        this->m_next_outbound_sequence_number = INITIAL_OUTBOUND_SEQUENCE_NUMBER;
    }

    void MeshCore::set_local_node_identifier(NodeIdentifier const &node_identifier) noexcept
    {
        this->m_local_node_identifier = node_identifier;
        this->m_has_local_node_identifier = !is_node_identifier_empty(node_identifier);
    }

    NodeIdentifier const &MeshCore::local_node_identifier() const noexcept
    {
        return this->m_local_node_identifier;
    }

    bool MeshCore::has_local_node_identifier() const noexcept
    {
        return this->m_has_local_node_identifier;
    }

    std::size_t MeshCore::active_leased_message_buffers() const noexcept
    {
        return this->m_active_leased_buffers_count;
    }

    LeasedBuffer MeshCore::acquire_buffer(std::size_t const required_bytes)
    {
        SlotDescriptor allocated_slot = this->m_arena.acquire_slot(required_bytes);
        if (!allocated_slot.is_valid())
            return LeasedBuffer{};

        std::shared_ptr<void> backing_pin;
        uint64_t buffer_token = INVALID_BUFFER_TOKEN;
        std::size_t buffer_capacity = 0U;
        uint8_t *const leased_pointer = this->acquire_lease_entry(allocated_slot, backing_pin, buffer_token, buffer_capacity);
        if (leased_pointer == nullptr)
            return LeasedBuffer{};

        return LeasedBuffer{leased_pointer, buffer_capacity, buffer_token, std::move(backing_pin)};
    }

    bool MeshCore::release_buffer(uint64_t const buffer_token) noexcept
    {
        if (buffer_token == INVALID_BUFFER_TOKEN)
            return false;

        std::size_t const table_index = static_cast<std::size_t>((buffer_token & BUFFER_TOKEN_INDEX_MASK));
        uint32_t const expected_generation = static_cast<uint32_t>((buffer_token >> BUFFER_TOKEN_GENERATION_SHIFT));
        if (table_index >= this->m_leased_message_buffers.size())
            return false;

        LeasedMessageBufferEntry const &entry = this->m_leased_message_buffers[table_index];
        if (!entry.occupied || (entry.generation != expected_generation))
            return false;

        this->release_lease_entry_at(table_index);
        return true;
    }

    double MeshCore::arena_saturation_ratio() const noexcept
    {
        return this->m_arena.saturation_ratio();
    }

    uint64_t MeshCore::allocate_sequence_number() noexcept
    {
        uint64_t const assigned_sequence = this->m_next_outbound_sequence_number;
        ++this->m_next_outbound_sequence_number;
        if (this->m_next_outbound_sequence_number == 0ULL)
            ++this->m_next_outbound_sequence_number;
        return assigned_sequence;
    }

    std::optional<OutboundChunkPlan> MeshCore::calculate_outbound_plan(std::string_view const subject, std::size_t const total_payload_size, ReliabilityMode const reliability_mode) const noexcept
    {
        if (subject.empty() || (subject.size() > MAXIMUM_SUBJECT_LENGTH))
            return std::nullopt;

        if (total_payload_size > this->m_configuration.maximum_message_size_bytes)
            return std::nullopt;

        std::size_t const slot_size_bytes = this->m_arena.slot_size_bytes();
        std::size_t const wire_headroom_bytes = this->m_configuration.wire_headroom_bytes;
        std::size_t const chunk_zero_capacity = wire_codec::calculate_initial_chunk_payload_size(slot_size_bytes, subject, reliability_mode, wire_headroom_bytes);
        std::size_t const continuation_capacity = wire_codec::calculate_chunk_payload_size(slot_size_bytes, reliability_mode, wire_headroom_bytes);
        uint32_t const total_chunks = wire_codec::calculate_total_chunks(slot_size_bytes, subject, total_payload_size, reliability_mode, wire_headroom_bytes);
        if ((total_chunks == 0U) || (total_chunks > MESH_CORE_MAXIMUM_CHUNKS_PER_SEQUENCE))
            return std::nullopt;

        OutboundChunkPlan plan;
        plan.total_chunks = total_chunks;
        plan.chunk_zero_capacity = static_cast<uint32_t>(chunk_zero_capacity);
        plan.continuation_capacity = static_cast<uint32_t>(continuation_capacity);
        return plan;
    }

    std::size_t MeshCore::encode_handshake_into(uint8_t *destination_buffer, std::size_t const destination_capacity, std::optional<uint16_t> const listen_port, std::size_t *const prefix_length_output) const noexcept
    {
        if (prefix_length_output != nullptr)
            *prefix_length_output = 0U;

        if (!this->m_has_local_node_identifier)
            return 0U;

        NodeIdentifier const &source_identifier = this->m_local_node_identifier;
        std::size_t const protobuf_size = wire_codec::measure_handshake_frame(source_identifier, listen_port);
        if ((protobuf_size == 0U) || (protobuf_size > static_cast<std::size_t>(std::numeric_limits<int>::max())))
            return 0U;

        std::size_t const varint_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
        if (destination_buffer == nullptr)
        {
            if (prefix_length_output != nullptr)
                *prefix_length_output = varint_length;
            return (varint_length + protobuf_size);
        }

        std::size_t const written_wire_bytes = encode_frame_with_varint_into(protobuf_size, destination_buffer, destination_capacity,
                                                                             [&source_identifier, listen_port](uint8_t *const target_buffer, std::size_t const target_capacity) noexcept
                                                                             {
                                                                                 return wire_codec::encode_handshake_frame(target_buffer, target_capacity, source_identifier, listen_port);
                                                                             });
        if ((written_wire_bytes > 0U) && (prefix_length_output != nullptr))
            *prefix_length_output = varint_length;
        return written_wire_bytes;
    }

    std::size_t MeshCore::encode_data_chunk_into(std::string_view const subject, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, uint8_t const *chunk_payload_pointer, std::size_t const chunk_payload_length, uint8_t *destination_buffer, std::size_t const destination_capacity, std::optional<NodeIdentifier> const &source_identifier_override, std::size_t *const prefix_length_output) const noexcept
    {
        if (prefix_length_output != nullptr)
            *prefix_length_output = 0U;

        NodeIdentifier const &source_identifier = (source_identifier_override.has_value() ? source_identifier_override.value() : this->m_local_node_identifier);
        if (!source_identifier_override.has_value() && !this->m_has_local_node_identifier)
            return 0U;

        if ((sequence_number == 0ULL) || (total_chunks == 0U) || (chunk_index >= total_chunks) || (total_chunks > MESH_CORE_MAXIMUM_CHUNKS_PER_SEQUENCE))
            return 0U;

        if ((chunk_payload_length > 0U) && (chunk_payload_pointer == nullptr))
            return 0U;

        if ((chunk_index == 0U) && (subject.empty() || (subject.size() > MAXIMUM_SUBJECT_LENGTH)))
            return 0U;

        std::optional<std::string_view> const optional_subject = ((chunk_index == 0U) ? std::optional<std::string_view>(subject) : std::nullopt);
        std::size_t const protobuf_size = wire_codec::measure_data_frame(reliability_mode, source_identifier, sequence_number, chunk_index, total_chunks, timestamp_milliseconds, optional_subject, chunk_payload_pointer, chunk_payload_length);
        if ((protobuf_size == 0U) || (protobuf_size > static_cast<std::size_t>(std::numeric_limits<int>::max())))
            return 0U;

        std::size_t const varint_length = variable_length_integer_codec::encoded_size_uint32(static_cast<uint32_t>(protobuf_size));
        if (destination_buffer == nullptr)
        {
            if (prefix_length_output != nullptr)
                *prefix_length_output = varint_length;
            return (varint_length + protobuf_size);
        }

        std::size_t const written_wire_bytes = encode_frame_with_varint_into(protobuf_size, destination_buffer, destination_capacity,
                                                                             [reliability_mode, &source_identifier, sequence_number, chunk_index, total_chunks, timestamp_milliseconds, optional_subject, chunk_payload_pointer, chunk_payload_length](uint8_t *const target_buffer, std::size_t const target_capacity) noexcept
                                                                             {
                                                                                 return wire_codec::encode_data_frame(target_buffer, target_capacity, reliability_mode, source_identifier, sequence_number, chunk_index, total_chunks, timestamp_milliseconds, optional_subject, chunk_payload_pointer, chunk_payload_length);
                                                                             });
        if ((written_wire_bytes > 0U) && (prefix_length_output != nullptr))
            *prefix_length_output = varint_length;
        return written_wire_bytes;
    }

    bool MeshCore::ingest_stream_bytes(TransportHandle const stream_handle, uint8_t const *inbound_data, std::size_t const payload_length, EndpointIdentifier const ingress_endpoint, std::chrono::steady_clock::time_point const current_time, MeshCoreInboundObserver &observer)
    {
        return this->m_protocol_engine.ingest_stream_bytes(stream_handle, inbound_data, payload_length, this->m_configuration.maximum_frame_payload_bytes, ingress_endpoint, current_time, observer, this->make_slot_lease_callback());
    }

    bool MeshCore::pop_completed_message(AssembledMessageBuffer &message_output, std::string &subject_output)
    {
        AssembledSlotMessage slot_message;
        uint64_t sequence_number = 0ULL;
        ReliabilityMode reliability_mode = ReliabilityMode::RELIABLE;
        TransportHandle stream_handle = TransportHandle::INVALID;
        if (!this->m_protocol_engine.reassembly_manager().pop_completed_slot_message(slot_message, sequence_number, reliability_mode, stream_handle))
            return false;

        std::size_t const expected_payload_size = slot_message.payload_size;
        subject_output.assign(slot_message.subject_storage.data(), slot_message.subject_length);
        message_output = this->lease_assembled_slot(slot_message, std::string_view(subject_output));
        if ((expected_payload_size > 0U) && (message_output.payload_buffer.data == nullptr))
            return false;

        message_output.sequence_number = sequence_number;
        message_output.reliability_mode = reliability_mode;
        message_output.stream_handle = stream_handle;
        return true;
    }

    bool MeshCore::pop_completed_message(uint8_t *destination_buffer, std::size_t const destination_capacity, CompletedMessageMetadata &metadata_output) noexcept
    {
        return this->m_protocol_engine.pop_completed_message_into(destination_buffer, destination_capacity, metadata_output);
    }

    std::optional<std::string_view> MeshCore::get_active_sequence_subject(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        return this->m_protocol_engine.get_subject(source_identifier, sequence_number);
    }

    void MeshCore::record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number)
    {
        this->m_protocol_engine.record_dropped_sequence(source_identifier, sequence_number);
    }

    bool MeshCore::is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        return this->m_protocol_engine.is_sequence_dropped(source_identifier, sequence_number);
    }

    bool MeshCore::check_and_mark_deduplication(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index)
    {
        return this->m_protocol_engine.check_and_mark_deduplication(source_identifier, sequence_number, chunk_index);
    }

    void MeshCore::evict_expired(std::chrono::steady_clock::time_point const current_time, std::vector<TransportHandle> *const expired_streams)
    {
        this->m_protocol_engine.evict_expired(current_time, expired_streams);
    }

    bool MeshCore::has_pending_assemblies() const noexcept
    {
        return this->m_protocol_engine.has_pending_assemblies();
    }

    void MeshCore::purge_stream(TransportHandle const stream_handle) noexcept
    {
        this->m_protocol_engine.purge_stream(stream_handle);
    }

    void MeshCore::purge_strict_by_ingress_handle(std::function<bool(TransportHandle)> const &matcher)
    {
        this->m_protocol_engine.purge_strict_by_ingress_handle(matcher);
    }

    MeshCore::ArenaStatistics MeshCore::arena_statistics() const noexcept
    {
        ArenaStatistics statistics;
        statistics.available_slots = this->m_arena.available_slots();
        statistics.total_slots = this->m_arena.total_slots();
        statistics.slot_size_bytes = this->m_arena.slot_size_bytes();
        statistics.current_heap_overflow_bytes = this->m_arena.current_heap_overflow_bytes();
        statistics.maximum_heap_overflow_bytes = this->m_arena.maximum_heap_overflow_bytes();
        statistics.saturation_ratio = this->m_arena.saturation_ratio();
        return statistics;
    }

    bool MeshCore::has_active_reassembly_context(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        return this->m_protocol_engine.reassembly_manager().has_context(source_identifier, sequence_number);
    }

    std::size_t MeshCore::active_reassembly_context_count() const noexcept
    {
        return this->m_protocol_engine.reassembly_manager().active_context_count();
    }

    std::size_t MeshCore::strict_pending_sequence_count() const noexcept
    {
        return this->m_protocol_engine.strict_pending_sequence_count();
    }

    std::size_t MeshCore::active_stream_buffers_count() const noexcept
    {
        return this->m_protocol_engine.active_stream_buffers_count();
    }

    std::optional<AssembledMessageBuffer> MeshCore::process_chunk_direct(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, uint8_t const *payload_data, std::size_t const payload_size, std::optional<std::string_view> const subject, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, TransportHandle const stream_handle, bool &accepted, std::chrono::steady_clock::time_point const current_time, std::string &assembled_subject_output, bool const can_accept_completed)
    {
        std::optional<AssembledSlotMessage> slot_result = this->m_protocol_engine.reassembly_manager().process_chunk_into_slot(source_identifier, sequence_number, chunk_index, total_chunks, payload_data, payload_size, subject, reliability_mode, timestamp_milliseconds, stream_handle, accepted, current_time, can_accept_completed);
        if (!slot_result.has_value())
            return std::nullopt;

        assembled_subject_output.assign(slot_result->subject_storage.data(), slot_result->subject_length);
        AssembledMessageBuffer leased_message = this->lease_assembled_slot(slot_result.value(), std::string_view(assembled_subject_output));
        leased_message.sequence_number = sequence_number;
        leased_message.reliability_mode = reliability_mode;
        leased_message.stream_handle = stream_handle;
        return leased_message;
    }
} // namespace sss::communication::core
