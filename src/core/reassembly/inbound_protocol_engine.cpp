#include "reassembly/inbound_protocol_engine.hpp"

#include "framing/wire_codec.hpp"

#include <algorithm>
#include <cstring>
#include <utility>

namespace sss::communication::core
{
    namespace
    {
        /**
         * @brief Single-pointer context captured cleanly within std::function small-buffer storage during stream ingest.
         */
        struct IngestDispatchContext
        {
            /**
             * @brief Owning InboundProtocolEngine instance pointer.
             */
            InboundProtocolEngine *engine{nullptr};

            /**
             * @brief Active ingress transport stream or connection handle.
             */
            TransportHandle stream_handle{TransportHandle::INVALID};

            /**
             * @brief Endpoint identifier of the ingress session.
             */
            EndpointIdentifier ingress_endpoint{EndpointIdentifier::INVALID};

            /**
             * @brief Monotonic timestamp captured for the ingest call.
             */
            std::chrono::steady_clock::time_point current_time{};

            /**
             * @brief Non-owning reference to host observer driving policy callbacks.
             */
            MeshCoreInboundObserver *observer{nullptr};

            /**
             * @brief Non-owning reference to lease conversion callback.
             */
            SlotBufferLeaseCallback const *lease_callback{nullptr};
        };

        /**
         * @brief Decode one serialized wire frame and validate its 16-byte non-zero source node identifier.
         * @param raw_frame_bytes Pointer to serialized protobuf frame payload bytes.
         * @param frame_length Byte length of serialized protobuf frame payload.
         * @param[out] decoded_frame Populated decoded frame view structure.
         * @param[out] source_identifier Extracted 16-byte binary source node identifier.
         * @returns True if decoded cleanly with valid non-zero source identifier, false otherwise.
         */
        [[nodiscard]] bool decode_and_validate_frame_envelope(uint8_t const *raw_frame_bytes, std::size_t const frame_length, wire_codec::DecodedWireFrame &decoded_frame, NodeIdentifier &source_identifier) noexcept
        {
            if ((raw_frame_bytes == nullptr) || (frame_length == 0U) || (frame_length > static_cast<std::size_t>(std::numeric_limits<int>::max())))
                return false;

            if (!wire_codec::decode_mesh_frame(raw_frame_bytes, frame_length, decoded_frame))
                return false;

            if ((decoded_frame.source_identifier_pointer == nullptr) || (decoded_frame.source_identifier_length != NODE_IDENTIFIER_BYTE_LENGTH))
                return false;

            std::memcpy(source_identifier.data(), decoded_frame.source_identifier_pointer, NODE_IDENTIFIER_BYTE_LENGTH);
            return !is_node_identifier_empty(source_identifier);
        }

        /**
         * @brief Decode, validate, deduplicate, strict-buffer, relay, and reassemble one inbound wire frame payload.
         * @param configuration Protocol bounds configuration.
         * @param arena Memory arena backing strict wire buffer slots.
         * @param drop_sequence_cache Global drop suppression table.
         * @param deduplication_sequence_cache Deduplication cache table.
         * @param reassembly_manager Active sequence reassembly manager.
         * @param strict_buffer Strict mode continuation chunk buffer.
         * @param stream_handle Active connection or child stream handle, or TransportHandle::INVALID for datagrams.
         * @param ingress_endpoint Endpoint identifier of ingress session.
         * @param raw_frame_bytes Pointer to serialized protobuf frame bytes.
         * @param frame_length Length of serialized protobuf frame bytes.
         * @param raw_wire_bytes Pointer to varint-prefixed wire bytes.
         * @param wire_bytes_length Total varint-prefixed wire length.
         * @param wire_prefix_length Byte length of leading varint prefix.
         * @param current_time Current monotonic clock timestamp.
         * @param observer MeshCore observer handling policy callbacks and assembled message delivery.
         * @param lease_callback Callback converting assembled slot results into generational leased buffers.
         * @returns True if processed or safely ignored, false on protocol violation.
         */
        bool execute_process_raw_frame(InboundProtocolConfiguration const &configuration, MemoryArena &arena, SequenceCacheTable &drop_sequence_cache, SequenceCacheTable &deduplication_sequence_cache, ReassemblyManager &reassembly_manager, StrictSequenceBuffer &strict_buffer, TransportHandle const stream_handle, EndpointIdentifier const ingress_endpoint, uint8_t const *raw_frame_bytes, std::size_t const frame_length, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const wire_prefix_length, std::chrono::steady_clock::time_point const current_time, MeshCoreInboundObserver &observer, SlotBufferLeaseCallback const &lease_callback)
        {
            wire_codec::DecodedWireFrame decoded_frame;
            NodeIdentifier source_identifier{};
            if (!decode_and_validate_frame_envelope(raw_frame_bytes, frame_length, decoded_frame, source_identifier))
            {
                observer.on_protocol_violation();
                return false;
            }

            if (decoded_frame.kind == wire_codec::WireFrameKind::HANDSHAKE)
            {
                wire_codec::WireHandshakeView const &handshake = decoded_frame.handshake;
                DecodedHandshakeFrame decoded_handshake;
                decoded_handshake.source_identifier = source_identifier;
                decoded_handshake.is_supported_protocol_version = handshake.is_supported_protocol_version;
                decoded_handshake.has_listen_port = handshake.has_listen_port;
                decoded_handshake.listen_port = handshake.listen_port;
                decoded_handshake.wire_bytes_length = wire_bytes_length;
                return observer.on_handshake_frame(decoded_handshake);
            }

            // Non-handshake frames require completed handshake
            if (!observer.is_handshake_completed())
            {
                observer.on_protocol_violation();
                return false;
            }

            if (decoded_frame.kind == wire_codec::WireFrameKind::DATA)
            {
                wire_codec::WireDataView const &data_frame = decoded_frame.data;
                uint64_t const sequence_number = data_frame.sequence_number;
                uint32_t const chunk_index = data_frame.chunk_index;
                uint32_t const total_chunks = data_frame.total_chunks;
                ReliabilityMode const chunk_mode = decoded_frame.reliability_mode;

                if ((sequence_number == 0) || (total_chunks == 0) || (chunk_index >= total_chunks) || (total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE))
                    return true;

                if (chunk_index == 0)
                {
                    if (!data_frame.has_subject || data_frame.subject.empty() || (data_frame.subject.size() > MAXIMUM_SUBJECT_LENGTH))
                    {
                        if (chunk_mode == ReliabilityMode::UNRELIABLE)
                            drop_sequence_cache.insert(source_identifier, sequence_number);
                        reassembly_manager.evict_sequence(source_identifier, sequence_number);
                        strict_buffer.purge_sequence(source_identifier, sequence_number);
                        return true;
                    }
                }
                else if (data_frame.has_subject)
                {
                    return true;
                }

                if (drop_sequence_cache.contains(source_identifier, sequence_number) || observer.is_sequence_dropped_on_session(source_identifier, sequence_number))
                {
                    strict_buffer.purge_sequence(source_identifier, sequence_number);
                    return true;
                }

                std::optional<std::string_view> resolved_subject_view;
                if (chunk_index == 0)
                    resolved_subject_view = data_frame.subject;
                else
                    resolved_subject_view = reassembly_manager.get_subject(source_identifier, sequence_number);

                IncomingSubjectFilterAction const filter_action = observer.evaluate_incoming_subject_filter(source_identifier, sequence_number, resolved_subject_view, chunk_index);
                if (filter_action != IncomingSubjectFilterAction::ALLOW)
                {
                    if (filter_action == IncomingSubjectFilterAction::DROP_GLOBAL)
                    {
                        drop_sequence_cache.insert(source_identifier, sequence_number);
                        reassembly_manager.evict_sequence(source_identifier, sequence_number);
                        strict_buffer.purge_sequence(source_identifier, sequence_number);
                    }
                    return true;
                }

                // Under arena saturation, discard unassociated or unallocatable unreliable chunks before touching reassembly state.
                if ((chunk_mode == ReliabilityMode::UNRELIABLE) && configuration.enable_ingress_saturation_drop && (arena.saturation_ratio() >= configuration.ingress_saturation_drop_threshold))
                {
                    if ((chunk_index > 0) && !reassembly_manager.has_context(source_identifier, sequence_number))
                        return true;
                    if ((chunk_index == 0) && (arena.available_slots() == 0) && (arena.current_heap_overflow_bytes() >= arena.maximum_heap_overflow_bytes()))
                    {
                        drop_sequence_cache.insert(source_identifier, sequence_number);
                        strict_buffer.purge_sequence(source_identifier, sequence_number);
                        return true;
                    }
                }

                if (!reassembly_manager.validate_chunk_consistency(source_identifier, sequence_number, chunk_index, total_chunks, data_frame.payload_length, chunk_mode))
                {
                    drop_sequence_cache.insert(source_identifier, sequence_number);
                    strict_buffer.purge_sequence(source_identifier, sequence_number);
                    return true;
                }

                if (deduplication_sequence_cache.contains_or_insert(source_identifier, sequence_number, chunk_index))
                    return true;

                bool const is_strict_active = observer.is_strict_passing_active();
                bool const has_known_subject = ((chunk_index == 0) || resolved_subject_view.has_value());

                // In strict passing mode, hold continuation chunks until chunk 0 arrives and reveals the message subject.
                if ((chunk_index > 0) && is_strict_active && !has_known_subject)
                {
                    if ((raw_wire_bytes == nullptr) || (wire_bytes_length == 0) || (wire_prefix_length >= wire_bytes_length))
                        return false;

                    StrictPendingChunk pending_chunk;
                    pending_chunk.chunk_index = chunk_index;
                    pending_chunk.total_chunks = total_chunks;
                    pending_chunk.raw_wire_length = wire_bytes_length;
                    pending_chunk.frame_length = frame_length;
                    pending_chunk.bytes_consumed = wire_prefix_length;
                    pending_chunk.ingress_handle = stream_handle;
                    pending_chunk.ingress_endpoint = ingress_endpoint;
                    pending_chunk.arrival_time = current_time;
                    pending_chunk.chunk_mode = chunk_mode;

                    SlotDescriptor slot = arena.acquire_slot(wire_bytes_length + configuration.wire_headroom_bytes);
                    if (slot.is_valid())
                    {
                        uint8_t *const slot_buffer = slot.buffer_pointer();
                        uint8_t *const wire_destination = (slot_buffer + configuration.wire_headroom_bytes);
                        std::memcpy(wire_destination, raw_wire_bytes, wire_bytes_length);
                        pending_chunk.wire_slot = std::move(slot);
                    }
                    else
                    {
                        pending_chunk.fallback_wire_storage.assign(raw_wire_bytes, (raw_wire_bytes + wire_bytes_length));
                    }

                    StrictBufferResult const buffer_result = strict_buffer.buffer_chunk(source_identifier, sequence_number, std::move(pending_chunk));

                    if (buffer_result == StrictBufferResult::BUFFERED_WITH_BACKPRESSURE)
                    {
                        if (chunk_mode == ReliabilityMode::RELIABLE)
                            observer.on_backpressure_pause_requested(stream_handle);
                    }
                    else if (buffer_result == StrictBufferResult::INCONSISTENT_SEQUENCE)
                    {
                        drop_sequence_cache.insert(source_identifier, sequence_number);
                        reassembly_manager.evict_sequence(source_identifier, sequence_number);
                        strict_buffer.purge_sequence(source_identifier, sequence_number);
                        return true;
                    }
                    else if (buffer_result == StrictBufferResult::CAPACITY_EXCEEDED)
                    {
                        if (chunk_mode == ReliabilityMode::UNRELIABLE)
                            drop_sequence_cache.insert(source_identifier, sequence_number);
                        return true;
                    }
                }

                DecodedDataFrame decoded_data;
                decoded_data.source_identifier = source_identifier;
                decoded_data.reliability_mode = chunk_mode;
                decoded_data.sequence_number = sequence_number;
                decoded_data.chunk_index = chunk_index;
                decoded_data.total_chunks = total_chunks;
                decoded_data.has_subject = data_frame.has_subject;
                decoded_data.subject = data_frame.subject;
                decoded_data.timestamp_milliseconds = data_frame.timestamp_milliseconds;
                decoded_data.payload_pointer = data_frame.payload_pointer;
                decoded_data.payload_length = data_frame.payload_length;
                decoded_data.raw_wire_pointer = raw_wire_bytes;
                decoded_data.raw_wire_length = wire_bytes_length;
                decoded_data.wire_prefix_length = wire_prefix_length;

                std::string_view const resolved_subject_for_relay = (resolved_subject_view.has_value() ? resolved_subject_view.value() : std::string_view{});
                bool const has_relay_targets = observer.on_relay_data_frame(decoded_data, ingress_endpoint, stream_handle, false, resolved_subject_for_relay);

                // Once chunk 0 establishes the subject, either purge or sort-and-release any buffered strict continuation chunks.
                if ((chunk_index == 0) && data_frame.has_subject)
                {
                    bool const subject_allowed_on_strict_peer = observer.is_strict_subject_allowed_on_any_peer(source_identifier, data_frame.subject, ingress_endpoint);

                    if (!subject_allowed_on_strict_peer && observer.is_strict_passing_active())
                    {
                        strict_buffer.purge_sequence(source_identifier, sequence_number);
                    }
                    else
                    {
                        std::vector<StrictPendingChunk> buffered_chunks = strict_buffer.take_sequence(source_identifier, sequence_number);
                        if (!buffered_chunks.empty())
                        {
                            std::sort(buffered_chunks.begin(), buffered_chunks.end(),
                                      [](StrictPendingChunk const &first, StrictPendingChunk const &second)
                                      {
                                          return (first.chunk_index < second.chunk_index);
                                      });

                            for (StrictPendingChunk const &buffered_chunk : buffered_chunks)
                            {
                                uint8_t const *const wire_data = (buffered_chunk.wire_slot.is_valid() ? (buffered_chunk.wire_slot.buffer_pointer() + configuration.wire_headroom_bytes) : buffered_chunk.fallback_wire_storage.data());

                                if ((wire_data == nullptr) || (buffered_chunk.raw_wire_length <= buffered_chunk.bytes_consumed))
                                    continue;

                                wire_codec::DecodedWireFrame buffered_frame;
                                std::size_t const buffered_protobuf_offset = buffered_chunk.bytes_consumed;
                                std::size_t const buffered_protobuf_length = (buffered_chunk.raw_wire_length - buffered_chunk.bytes_consumed);
                                if (wire_codec::decode_mesh_frame((wire_data + buffered_protobuf_offset), buffered_protobuf_length, buffered_frame) && (buffered_frame.kind == wire_codec::WireFrameKind::DATA))
                                {
                                    wire_codec::WireDataView const &buffered_data = buffered_frame.data;
                                    DecodedDataFrame buffered_decoded_data;
                                    buffered_decoded_data.source_identifier = source_identifier;
                                    buffered_decoded_data.reliability_mode = buffered_frame.reliability_mode;
                                    buffered_decoded_data.sequence_number = buffered_data.sequence_number;
                                    buffered_decoded_data.chunk_index = buffered_data.chunk_index;
                                    buffered_decoded_data.total_chunks = buffered_data.total_chunks;
                                    buffered_decoded_data.has_subject = buffered_data.has_subject;
                                    buffered_decoded_data.subject = buffered_data.subject;
                                    buffered_decoded_data.timestamp_milliseconds = buffered_data.timestamp_milliseconds;
                                    buffered_decoded_data.payload_pointer = buffered_data.payload_pointer;
                                    buffered_decoded_data.payload_length = buffered_data.payload_length;
                                    buffered_decoded_data.raw_wire_pointer = wire_data;
                                    buffered_decoded_data.raw_wire_length = buffered_chunk.raw_wire_length;
                                    buffered_decoded_data.wire_prefix_length = buffered_chunk.bytes_consumed;

                                    (void)observer.on_relay_data_frame(buffered_decoded_data, buffered_chunk.ingress_endpoint, buffered_chunk.ingress_handle, true, data_frame.subject);
                                }
                            }
                        }
                    }
                }

                std::optional<std::string_view> optional_subject;
                if ((chunk_index == 0) && data_frame.has_subject)
                    optional_subject = data_frame.subject;

                bool const can_accept = observer.has_inbound_delivery_capacity();
                bool accepted = false;
                std::optional<AssembledSlotMessage> slot_result = reassembly_manager.process_chunk_into_slot(source_identifier, sequence_number, chunk_index, total_chunks, data_frame.payload_pointer, data_frame.payload_length, optional_subject, chunk_mode, data_frame.timestamp_milliseconds, stream_handle, accepted, current_time, can_accept);
                bool assembled_and_delivered = false;
                if (slot_result.has_value())
                {
                    AssembledMessageBuffer leased_buffer = lease_callback(std::move(slot_result.value()));
                    leased_buffer.sequence_number = sequence_number;
                    leased_buffer.reliability_mode = chunk_mode;
                    leased_buffer.stream_handle = stream_handle;
                    observer.on_message_assembled(std::move(leased_buffer));
                    assembled_and_delivered = true;
                }

                if (!assembled_and_delivered)
                {
                    if ((chunk_mode == ReliabilityMode::RELIABLE) && reassembly_manager.has_pending_assemblies())
                    {
                        observer.on_backpressure_pause_requested(stream_handle);
                    }
                    else if (!accepted)
                    {
                        if (chunk_mode == ReliabilityMode::UNRELIABLE)
                            drop_sequence_cache.insert(source_identifier, sequence_number);
                        if (!has_relay_targets)
                            deduplication_sequence_cache.remove(source_identifier, sequence_number, chunk_index);
                    }
                }
            }

            return true;
        }
    } // namespace

    InboundProtocolEngine::InboundProtocolEngine(MemoryArena &arena, InboundProtocolConfiguration const &configuration)
        : m_arena(arena),
          m_configuration(configuration),
          m_stream_frame_decoder(configuration.stream_decoder_buffer_capacity, ((arena.maximum_heap_overflow_bytes() == 0U) ? (configuration.maximum_frame_payload_bytes + StreamFrameDecoder::DEFAULT_SAFETY_MARGIN_BYTES) : 0U), (arena.maximum_heap_overflow_bytes() > 0U)),
          m_drop_sequence_cache(configuration.drop_cache_capacity),
          m_deduplication_sequence_cache(configuration.deduplication_cache_capacity),
          m_reassembly_manager(arena, configuration.maximum_orphaned_packets_per_peer, configuration.unreliable_reassembly_timeout_milliseconds, configuration.reliable_reassembly_timeout_milliseconds, configuration.reassembly_inline_chunk_capacity, configuration.reassembly_context_pool_capacity, configuration.maximum_message_size_bytes, &this->m_drop_sequence_cache, configuration.reassembly_small_chunk_slot_count, configuration.reassembly_large_chunk_slot_count, configuration.reassembly_preallocated_chunk_capacity, configuration.wire_headroom_bytes, configuration.maximum_active_reassembly_contexts),
          m_strict_buffer(configuration.reassembly_context_pool_capacity)
    {
        this->m_strict_buffer.set_drop_sequence_cache(&this->m_drop_sequence_cache);
    }

    void InboundProtocolEngine::reset() noexcept
    {
        this->m_stream_frame_decoder.purge_buffers_matching(
            [](TransportHandle) noexcept
            {
                return true;
            });
        this->m_drop_sequence_cache.clear();
        this->m_deduplication_sequence_cache.clear();
        this->m_reassembly_manager.clear();
        this->m_strict_buffer.clear();
    }

    bool InboundProtocolEngine::pop_completed_message_into(uint8_t *destination_buffer, std::size_t const destination_capacity, CompletedMessageMetadata &metadata_output) noexcept
    {
        return this->m_reassembly_manager.pop_completed_message_into(destination_buffer, destination_capacity, metadata_output);
    }

    bool InboundProtocolEngine::ingest_stream_bytes(TransportHandle const stream_handle, uint8_t const *inbound_data, std::size_t const payload_length, std::size_t const maximum_allowed_frame_bytes, EndpointIdentifier const ingress_endpoint, std::chrono::steady_clock::time_point const current_time, MeshCoreInboundObserver &observer, SlotBufferLeaseCallback const &lease_callback)
    {
        IngestDispatchContext dispatch_context{this, stream_handle, ingress_endpoint, current_time, &observer, &lease_callback};
        IngestDispatchContext *const context_pointer = &dispatch_context;

        return this->m_stream_frame_decoder.decode_payload(
            stream_handle, inbound_data, payload_length, maximum_allowed_frame_bytes,
            [context_pointer](uint8_t const *frame_payload_pointer, std::size_t const frame_payload_length, uint8_t const *raw_wire_pointer, std::size_t const raw_wire_length, std::size_t const prefix_bytes) -> bool
            {
                if (!context_pointer->engine->process_raw_frame(context_pointer->stream_handle, context_pointer->ingress_endpoint, frame_payload_pointer, frame_payload_length, raw_wire_pointer, raw_wire_length, prefix_bytes, context_pointer->current_time, *context_pointer->observer, *context_pointer->lease_callback))
                    return false;

                return context_pointer->observer->is_session_valid();
            },
            [context_pointer]()
            {
                context_pointer->observer->on_protocol_violation();
            });
    }

    bool InboundProtocolEngine::process_raw_frame(TransportHandle const stream_handle, EndpointIdentifier const ingress_endpoint, uint8_t const *raw_frame_bytes, std::size_t const frame_length, uint8_t const *raw_wire_bytes, std::size_t const wire_bytes_length, std::size_t const wire_prefix_length, std::chrono::steady_clock::time_point const current_time, MeshCoreInboundObserver &observer, SlotBufferLeaseCallback const &lease_callback)
    {
        return execute_process_raw_frame(this->m_configuration, this->m_arena, this->m_drop_sequence_cache, this->m_deduplication_sequence_cache, this->m_reassembly_manager, this->m_strict_buffer, stream_handle, ingress_endpoint, raw_frame_bytes, frame_length, raw_wire_bytes, wire_bytes_length, wire_prefix_length, current_time, observer, lease_callback);
    }

    std::optional<std::string_view> InboundProtocolEngine::get_subject(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        return this->m_reassembly_manager.get_subject(source_identifier, sequence_number);
    }

    void InboundProtocolEngine::record_dropped_sequence(NodeIdentifier const &source_identifier, uint64_t const sequence_number)
    {
        this->m_drop_sequence_cache.insert(source_identifier, sequence_number);
    }

    bool InboundProtocolEngine::is_sequence_dropped(NodeIdentifier const &source_identifier, uint64_t const sequence_number) const noexcept
    {
        return this->m_drop_sequence_cache.contains(source_identifier, sequence_number);
    }

    bool InboundProtocolEngine::check_and_mark_deduplication(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index)
    {
        return this->m_deduplication_sequence_cache.contains_or_insert(source_identifier, sequence_number, chunk_index);
    }

    void InboundProtocolEngine::evict_expired(std::chrono::steady_clock::time_point const current_time, std::vector<TransportHandle> *const expired_streams)
    {
        this->m_reassembly_manager.evict_expired(current_time, expired_streams);
        this->m_strict_buffer.evict_expired(current_time, this->m_configuration.reliable_reassembly_timeout_milliseconds, this->m_configuration.unreliable_reassembly_timeout_milliseconds);
        if (expired_streams != nullptr)
            for (TransportHandle const stream_instance : *expired_streams)
                if (stream_instance != TransportHandle::INVALID)
                    this->m_stream_frame_decoder.erase_stream_buffer(stream_instance);
    }

    bool InboundProtocolEngine::has_pending_assemblies() const noexcept
    {
        return this->m_reassembly_manager.has_pending_assemblies();
    }

    void InboundProtocolEngine::purge_stream(TransportHandle const stream_handle) noexcept
    {
        this->m_reassembly_manager.purge_stream(stream_handle);
        if (stream_handle != TransportHandle::INVALID)
            this->m_stream_frame_decoder.erase_stream_buffer(stream_handle);
    }

    void InboundProtocolEngine::purge_strict_by_ingress_handle(std::function<bool(TransportHandle)> const &matcher)
    {
        if (!matcher)
            return;

        this->m_strict_buffer.purge_by_ingress_handle(matcher);
        this->m_stream_frame_decoder.purge_buffers_matching(matcher);
    }

    std::size_t InboundProtocolEngine::strict_pending_sequence_count() const noexcept
    {
        return this->m_strict_buffer.sequence_count();
    }

    std::size_t InboundProtocolEngine::active_stream_buffers_count() const noexcept
    {
        return this->m_stream_frame_decoder.active_stream_buffers_count();
    }

    ReassemblyManager &InboundProtocolEngine::reassembly_manager() noexcept
    {
        return this->m_reassembly_manager;
    }

    ReassemblyManager const &InboundProtocolEngine::reassembly_manager() const noexcept
    {
        return this->m_reassembly_manager;
    }

    SequenceCacheTable &InboundProtocolEngine::drop_sequence_cache() noexcept
    {
        return this->m_drop_sequence_cache;
    }

    SequenceCacheTable &InboundProtocolEngine::deduplication_sequence_cache() noexcept
    {
        return this->m_deduplication_sequence_cache;
    }

    StreamFrameDecoder &InboundProtocolEngine::stream_frame_decoder() noexcept
    {
        return this->m_stream_frame_decoder;
    }
} // namespace sss::communication::core
