#include "reassembly/reassembly_manager.hpp"

#include <algorithm>
#include <cstring>

namespace sss::communication::core
{
    bool operator<(ReassemblyKey const &left, ReassemblyKey const &right) noexcept
    {
        if (left.source_identifier < right.source_identifier)
            return true;
        if (right.source_identifier < left.source_identifier)
            return false;
        return (left.sequence_number < right.sequence_number);
    }

    bool operator==(ReassemblyKey const &left, ReassemblyKey const &right) noexcept
    {
        return ((left.sequence_number == right.sequence_number) && (left.source_identifier == right.source_identifier));
    }

    ReassemblyManager::ReassemblyManager(MemoryArena &arena, uint32_t maximum_orphaned_chunks, uint32_t unreliable_timeout_milliseconds, uint32_t reliable_timeout_milliseconds, uint32_t inline_chunk_threshold, uint32_t context_pool_capacity, std::size_t maximum_message_size_bytes, SequenceCacheTable *drop_table, std::size_t const small_chunk_slot_count, std::size_t const large_chunk_slot_count, uint32_t const preallocated_chunk_capacity, std::size_t const wire_headroom_bytes, std::size_t const maximum_active_contexts)
        : m_arena(arena),
          m_maximum_orphaned_chunks_per_peer(maximum_orphaned_chunks),
          m_unreliable_reassembly_timeout_milliseconds(unreliable_timeout_milliseconds),
          m_reliable_reassembly_timeout_milliseconds(reliable_timeout_milliseconds),
          m_inline_chunk_threshold(inline_chunk_threshold),
          m_maximum_message_size_bytes(maximum_message_size_bytes),
          m_drop_sequence_cache(drop_table),
          m_chunk_pool(arena, arena.slot_size_bytes(), small_chunk_slot_count, large_chunk_slot_count),
          m_context_pool(arena, context_pool_capacity),
          m_maximum_active_contexts(maximum_active_contexts),
          m_active_contexts(),
          m_completed_contexts(std::max<std::size_t>(1U, static_cast<std::size_t>(context_pool_capacity))),
          m_completed_head(0U),
          m_completed_tail(0U),
          m_completed_count(0U)
    {
        this->m_active_contexts.reserve(context_pool_capacity);

        bool const allow_dynamic_chunk_growth = (arena.maximum_heap_overflow_bytes() > 0U);
        uint32_t const effective_inline_threshold = std::min<uint32_t>(inline_chunk_threshold, static_cast<uint32_t>(MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY));
        uint32_t effective_preallocated_chunk_capacity = preallocated_chunk_capacity;
        if ((effective_preallocated_chunk_capacity == 0U) && !allow_dynamic_chunk_growth)
        {
            std::array<char, MAXIMUM_SUBJECT_LENGTH> maximum_subject_placeholder{};
            maximum_subject_placeholder.fill('s');
            std::string_view const maximum_subject_view(maximum_subject_placeholder.data(), maximum_subject_placeholder.size());
            uint32_t const worst_case_reliable_chunks = wire_codec::calculate_total_chunks(arena.slot_size_bytes(), maximum_subject_view, maximum_message_size_bytes, ReliabilityMode::RELIABLE, wire_headroom_bytes);
            std::size_t const single_slot_unreliable_payload_bytes = std::min<std::size_t>(maximum_message_size_bytes, arena.slot_size_bytes());
            uint32_t const raw_unreliable_chunks = wire_codec::calculate_total_chunks(arena.slot_size_bytes(), maximum_subject_view, single_slot_unreliable_payload_bytes, ReliabilityMode::UNRELIABLE, wire_headroom_bytes);
            std::size_t const total_chunk_pool_slots = (small_chunk_slot_count + large_chunk_slot_count);
            uint32_t const capped_pool_slots = static_cast<uint32_t>(std::min<std::size_t>(total_chunk_pool_slots, MAXIMUM_CHUNKS_PER_SEQUENCE));
            uint32_t const worst_case_unreliable_chunks = ((capped_pool_slots > 0U) ? std::min<uint32_t>(raw_unreliable_chunks, capped_pool_slots) : raw_unreliable_chunks);
            uint32_t const derived_chunks = std::min<uint32_t>(std::max<uint32_t>(worst_case_reliable_chunks, worst_case_unreliable_chunks), MAXIMUM_CHUNKS_PER_SEQUENCE);
            if (derived_chunks > effective_inline_threshold)
                effective_preallocated_chunk_capacity = derived_chunks;
        }

        this->m_context_pool.for_each_preallocated(
            [effective_preallocated_chunk_capacity, allow_dynamic_chunk_growth](ReassemblyContext &context)
            {
                context.reserve_chunk_capacity(effective_preallocated_chunk_capacity, allow_dynamic_chunk_growth);
            });
    }

    ReassemblyContext *ReassemblyManager::acquire_context(uint64_t const sequence_number, uint32_t const total_chunks, ReliabilityMode const reliability_mode, TransportHandle const stream_handle, uint32_t const inline_chunk_threshold, std::size_t const maximum_message_size_bytes, std::chrono::steady_clock::time_point const creation_time)
    {
        ReassemblyContext *const context = this->m_context_pool.acquire_raw();
        if (context == nullptr)
            return nullptr;

        if (!context->reset(&this->m_chunk_pool, sequence_number, total_chunks, reliability_mode, stream_handle, inline_chunk_threshold, maximum_message_size_bytes, creation_time))
        {
            this->m_context_pool.release_raw(context);
            return nullptr;
        }
        return context;
    }

    void ReassemblyManager::release_context(ReassemblyContext *context) noexcept
    {
        if (context == nullptr)
            return;

        context->release_slots();
        this->m_context_pool.release_raw(context);
    }

    ReassemblyManager::~ReassemblyManager()
    {
        this->clear();
    }

    std::size_t ReassemblyManager::find_context_index_locked(ReassemblyKey const &target_key) const noexcept
    {
        for (std::size_t entry_index = 0; entry_index < this->m_active_contexts.size(); ++entry_index)
            if (this->m_active_contexts[entry_index].key == target_key)
                return entry_index;
        return this->m_active_contexts.size();
    }

    void ReassemblyManager::erase_context_at_locked(std::size_t const entry_index) noexcept
    {
        if (entry_index >= this->m_active_contexts.size())
            return;

        std::size_t const last_index = (this->m_active_contexts.size() - 1);
        if (entry_index != last_index)
            this->m_active_contexts[entry_index] = this->m_active_contexts[last_index];
        this->m_active_contexts.pop_back();
    }

    std::size_t ReassemblyManager::count_orphaned_chunks(NodeIdentifier const &source_identifier) const noexcept
    {
        return this->count_orphaned_chunks_locked(source_identifier);
    }

    std::size_t ReassemblyManager::count_orphaned_chunks_locked(NodeIdentifier const &source_identifier) const noexcept
    {
        std::size_t orphan_count = 0;
        for (ActiveReassemblyEntry const &entry : this->m_active_contexts)
            if ((entry.key.source_identifier == source_identifier) && (entry.context != nullptr) && !entry.context->has_chunk_zero())
                orphan_count += entry.context->received_chunks_count();
        return orphan_count;
    }

    void ReassemblyManager::evict_oldest_for_peer(NodeIdentifier const &source_identifier)
    {
        std::size_t oldest_unreliable_index = this->m_active_contexts.size();
        std::chrono::steady_clock::time_point earliest_unreliable_time = std::chrono::steady_clock::time_point::max();
        std::size_t oldest_reliable_index = this->m_active_contexts.size();
        std::chrono::steady_clock::time_point earliest_reliable_time = std::chrono::steady_clock::time_point::max();

        for (std::size_t entry_index = 0; entry_index < this->m_active_contexts.size(); ++entry_index)
        {
            ActiveReassemblyEntry const &entry = this->m_active_contexts[entry_index];
            if ((entry.key.source_identifier == source_identifier) && (entry.context != nullptr) && !entry.context->has_chunk_zero())
            {
                if (entry.context->reliability_mode() == ReliabilityMode::UNRELIABLE)
                {
                    if (entry.context->creation_time() < earliest_unreliable_time)
                    {
                        earliest_unreliable_time = entry.context->creation_time();
                        oldest_unreliable_index = entry_index;
                    }
                }
                else if (entry.context->creation_time() < earliest_reliable_time)
                {
                    earliest_reliable_time = entry.context->creation_time();
                    oldest_reliable_index = entry_index;
                }
            }
        }

        std::size_t const target_index = ((oldest_unreliable_index < this->m_active_contexts.size()) ? oldest_unreliable_index : oldest_reliable_index);

        if (target_index < this->m_active_contexts.size())
        {
            if (this->m_drop_sequence_cache != nullptr)
                this->m_drop_sequence_cache->insert(source_identifier, this->m_active_contexts[target_index].key.sequence_number);
            this->release_context(this->m_active_contexts[target_index].context);
            this->erase_context_at_locked(target_index);
        }
    }

    void ReassemblyManager::evict_oldest_active_context() noexcept
    {
        if (this->m_active_contexts.empty())
            return;

        std::size_t oldest_incomplete_index = this->m_active_contexts.size();
        std::chrono::steady_clock::time_point earliest_incomplete_time = std::chrono::steady_clock::time_point::max();
        std::size_t oldest_overall_index = 0U;
        std::chrono::steady_clock::time_point earliest_overall_time = std::chrono::steady_clock::time_point::max();

        for (std::size_t entry_index = 0U; entry_index < this->m_active_contexts.size(); ++entry_index)
        {
            ReassemblyContext *const context = this->m_active_contexts[entry_index].context;
            if (context == nullptr)
            {
                this->erase_context_at_locked(entry_index);
                return;
            }

            std::chrono::steady_clock::time_point const creation_time = context->creation_time();
            if (creation_time < earliest_overall_time)
            {
                earliest_overall_time = creation_time;
                oldest_overall_index = entry_index;
            }
            if (!context->is_complete() && (creation_time < earliest_incomplete_time))
            {
                earliest_incomplete_time = creation_time;
                oldest_incomplete_index = entry_index;
            }
        }

        std::size_t const eviction_index = ((oldest_incomplete_index < this->m_active_contexts.size()) ? oldest_incomplete_index : oldest_overall_index);
        this->release_context(this->m_active_contexts[eviction_index].context);
        this->erase_context_at_locked(eviction_index);
    }

    std::size_t ReassemblyManager::ingest_chunk_into_active_table(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, uint8_t const *payload_data, std::size_t const payload_size, std::optional<std::string_view> const subject, ReliabilityMode const reliability_mode, int64_t const timestamp_milliseconds, TransportHandle const stream_handle, bool &accepted, std::chrono::steady_clock::time_point const current_time) noexcept
    {
        accepted = false;

        if ((total_chunks == 0U) || (chunk_index >= total_chunks) || (total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE))
            return this->m_active_contexts.size();

        ReassemblyKey const reassembly_key{source_identifier, sequence_number};
        std::size_t entry_index = this->find_context_index_locked(reassembly_key);

        if (entry_index < this->m_active_contexts.size())
        {
            ReassemblyContext *const existing_context = this->m_active_contexts[entry_index].context;
            if ((existing_context == nullptr) || (existing_context->total_chunks() != total_chunks) || (existing_context->reliability_mode() != reliability_mode))
            {
                this->release_context(existing_context);
                this->erase_context_at_locked(entry_index);
                return this->m_active_contexts.size();
            }
        }

        if (chunk_index == 0U)
        {
            if (!subject.has_value() || subject.value().empty() || (subject.value().size() > MAXIMUM_SUBJECT_LENGTH))
            {
                if (entry_index < this->m_active_contexts.size())
                {
                    this->release_context(this->m_active_contexts[entry_index].context);
                    this->erase_context_at_locked(entry_index);
                }
                return this->m_active_contexts.size();
            }
        }
        else if (subject.has_value())
        {
            return this->m_active_contexts.size();
        }

        if (entry_index >= this->m_active_contexts.size())
        {
            if (this->m_maximum_active_contexts > 0U)
            {
                if (this->m_active_contexts.size() >= this->m_maximum_active_contexts)
                    this->evict_oldest_active_context();
            }
            else if (chunk_index > 0U)
            {
                std::size_t const current_orphans = this->count_orphaned_chunks_locked(source_identifier);
                if (current_orphans >= this->m_maximum_orphaned_chunks_per_peer)
                    this->evict_oldest_for_peer(source_identifier);
            }

            ReassemblyContext *const new_context = this->acquire_context(sequence_number, total_chunks, reliability_mode, stream_handle, this->m_inline_chunk_threshold, this->m_maximum_message_size_bytes, current_time);
            if (new_context == nullptr)
                return this->m_active_contexts.size();
            this->m_active_contexts.push_back(ActiveReassemblyEntry{reassembly_key, new_context});
            entry_index = (this->m_active_contexts.size() - 1U);
        }

        ReassemblyContext *const target_context = this->m_active_contexts[entry_index].context;
        std::size_t const previous_received_count = target_context->received_chunks_count();
        bool const chunk_valid = target_context->add_chunk(chunk_index, payload_data, payload_size, subject, timestamp_milliseconds);
        if (!chunk_valid)
        {
            this->release_context(target_context);
            this->erase_context_at_locked(entry_index);
            return this->m_active_contexts.size();
        }

        if (target_context->received_chunks_count() > previous_received_count)
            target_context->update_last_activity_time(current_time);

        accepted = true;
        return entry_index;
    }

    bool ReassemblyManager::push_completed_context(ReassemblyContext *const context, NodeIdentifier const &source_identifier, uint64_t const sequence_number) noexcept
    {
        std::size_t const queue_capacity = this->m_completed_contexts.size();
        if ((context == nullptr) || (queue_capacity == 0U) || (this->m_completed_count >= queue_capacity))
            return false;

        this->m_completed_contexts[this->m_completed_tail] = CompletedContextEntry{context, source_identifier, sequence_number};
        this->m_completed_tail = ((this->m_completed_tail + 1U) % queue_capacity);
        ++this->m_completed_count;
        return true;
    }

    void ReassemblyManager::release_completed_contexts() noexcept
    {
        std::size_t const queue_capacity = this->m_completed_contexts.size();
        if (queue_capacity > 0U)
        {
            while (this->m_completed_count > 0U)
            {
                CompletedContextEntry const completed_entry = this->m_completed_contexts[this->m_completed_head];
                this->m_completed_contexts[this->m_completed_head] = CompletedContextEntry{};
                this->m_completed_head = ((this->m_completed_head + 1U) % queue_capacity);
                --this->m_completed_count;
                if (completed_entry.context != nullptr)
                    this->release_context(completed_entry.context);
            }
        }
        this->m_completed_head = 0U;
        this->m_completed_tail = 0U;
        this->m_completed_count = 0U;
    }

    std::optional<AssembledSlotMessage> ReassemblyManager::process_chunk_into_slot(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, uint8_t const *payload_data, std::size_t payload_size, std::optional<std::string_view> subject, ReliabilityMode reliability_mode, int64_t timestamp_milliseconds, TransportHandle stream_handle, bool &accepted, std::chrono::steady_clock::time_point current_time, bool const can_accept_completed)
    {
        std::size_t const entry_index = this->ingest_chunk_into_active_table(source_identifier, sequence_number, chunk_index, total_chunks, payload_data, payload_size, subject, reliability_mode, timestamp_milliseconds, stream_handle, accepted, current_time);
        if (entry_index >= this->m_active_contexts.size())
            return std::nullopt;

        ReassemblyContext *const target_context = this->m_active_contexts[entry_index].context;
        if (!target_context->is_complete())
            return std::nullopt;

        if (!can_accept_completed)
        {
            this->erase_context_at_locked(entry_index);
            if (!this->push_completed_context(target_context, source_identifier, sequence_number))
                this->release_context(target_context);
            return std::nullopt;
        }

        SlotDescriptor assembled_slot;
        std::size_t assembled_payload_size = 0;
        int64_t assembled_timestamp_milliseconds = 0;
        if (!target_context->assemble_into_slot(this->m_arena, assembled_slot, assembled_payload_size, assembled_timestamp_milliseconds))
        {
            this->erase_context_at_locked(entry_index);
            if (reliability_mode == ReliabilityMode::RELIABLE)
            {
                if (!this->push_completed_context(target_context, source_identifier, sequence_number))
                    this->release_context(target_context);
                return std::nullopt;
            }
            this->release_context(target_context);
            accepted = false;
            return std::nullopt;
        }

        AssembledSlotMessage slot_message;
        std::string_view const context_subject = target_context->subject();
        std::size_t const copy_length = std::min<std::size_t>(context_subject.size(), MAXIMUM_SUBJECT_LENGTH);
        if (copy_length > 0U)
            std::memcpy(slot_message.subject_storage.data(), context_subject.data(), copy_length);
        slot_message.subject_length = copy_length;
        slot_message.source_node_identifier = source_identifier;
        slot_message.timestamp_milliseconds = assembled_timestamp_milliseconds;
        slot_message.payload_slot = std::move(assembled_slot);
        slot_message.payload_size = assembled_payload_size;

        this->release_context(target_context);
        this->erase_context_at_locked(entry_index);
        return slot_message;
    }

    std::optional<Message> ReassemblyManager::process_chunk(NodeIdentifier const &source_identifier, uint64_t sequence_number, uint32_t chunk_index, uint32_t total_chunks, uint8_t const *payload_data, std::size_t payload_size, std::optional<std::string_view> subject, ReliabilityMode reliability_mode, int64_t timestamp_milliseconds, TransportHandle stream_handle, bool &accepted, std::chrono::steady_clock::time_point current_time, bool const can_accept_completed)
    {
        std::optional<AssembledSlotMessage> slot_result = this->process_chunk_into_slot(source_identifier, sequence_number, chunk_index, total_chunks, payload_data, payload_size, subject, reliability_mode, timestamp_milliseconds, stream_handle, accepted, current_time, can_accept_completed);
        if (!slot_result.has_value())
            return std::nullopt;

        if (slot_result->payload_size == 0)
            return Message{std::string(slot_result->subject_view()), slot_result->source_node_identifier, slot_result->timestamp_milliseconds, nullptr, 0};

        std::shared_ptr<uint8_t const[]> storage = this->m_arena.create_shared_buffer(std::move(slot_result->payload_slot));
        return Message{std::string(slot_result->subject_view()), slot_result->source_node_identifier, slot_result->timestamp_milliseconds, std::move(storage), slot_result->payload_size};
    }

    void ReassemblyManager::evict_expired(std::chrono::steady_clock::time_point const current_time, std::vector<TransportHandle> *const expired_streams) noexcept
    {
        std::size_t entry_index = 0U;

        while (entry_index < this->m_active_contexts.size())
        {
            ActiveReassemblyEntry const entry = this->m_active_contexts[entry_index];
            ReassemblyContext *const reassembly_context = entry.context;
            if ((reassembly_context != nullptr) && (current_time >= reassembly_context->last_activity_time()))
            {
                ReliabilityMode const mode = reassembly_context->reliability_mode();
                int64_t const timeout_milliseconds = static_cast<int64_t>(((mode == ReliabilityMode::RELIABLE) ? this->m_reliable_reassembly_timeout_milliseconds : this->m_unreliable_reassembly_timeout_milliseconds));
                auto const elapsed_milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(current_time - reassembly_context->last_activity_time()).count();

                if (elapsed_milliseconds >= timeout_milliseconds)
                {
                    if (this->m_drop_sequence_cache != nullptr)
                        this->m_drop_sequence_cache->insert(entry.key.source_identifier, entry.key.sequence_number);
                    if ((expired_streams != nullptr) && (mode == ReliabilityMode::RELIABLE) && (reassembly_context->stream_handle() != TransportHandle::INVALID))
                    {
                        TransportHandle const stream_instance = reassembly_context->stream_handle();
                        if (std::find(expired_streams->begin(), expired_streams->end(), stream_instance) == expired_streams->end())
                            expired_streams->push_back(stream_instance);
                    }
                    this->release_context(reassembly_context);
                    this->erase_context_at_locked(entry_index);
                    continue;
                }
            }
            ++entry_index;
        }
    }

    bool ReassemblyManager::pop_completed_slot_message(AssembledSlotMessage &slot_message_output, uint64_t &sequence_number_output, ReliabilityMode &reliability_mode_output, TransportHandle &stream_handle_output) noexcept
    {
        std::size_t const queue_capacity = this->m_completed_contexts.size();
        if (queue_capacity == 0U)
            return false;

        while (this->m_completed_count > 0U)
        {
            CompletedContextEntry const completed_entry = this->m_completed_contexts[this->m_completed_head];
            ReassemblyContext *const reassembly_context = completed_entry.context;
            if (reassembly_context == nullptr)
            {
                this->m_completed_contexts[this->m_completed_head] = CompletedContextEntry{};
                this->m_completed_head = ((this->m_completed_head + 1U) % queue_capacity);
                --this->m_completed_count;
                continue;
            }

            ReliabilityMode const reliability_mode = reassembly_context->reliability_mode();
            TransportHandle const context_stream_handle = reassembly_context->stream_handle();
            std::string_view const context_subject = reassembly_context->subject();
            std::size_t const copy_length = std::min<std::size_t>(context_subject.size(), MAXIMUM_SUBJECT_LENGTH);

            AssembledSlotMessage assembled_message;
            if (copy_length > 0U)
                std::memcpy(assembled_message.subject_storage.data(), context_subject.data(), copy_length);
            assembled_message.subject_length = copy_length;
            assembled_message.source_node_identifier = completed_entry.source_identifier;

            SlotDescriptor assembled_slot;
            std::size_t assembled_payload_size = 0U;
            int64_t assembled_timestamp_milliseconds = 0;
            if (reassembly_context->assemble_into_slot(this->m_arena, assembled_slot, assembled_payload_size, assembled_timestamp_milliseconds))
            {
                this->m_completed_contexts[this->m_completed_head] = CompletedContextEntry{};
                this->m_completed_head = ((this->m_completed_head + 1U) % queue_capacity);
                --this->m_completed_count;
                this->release_context(reassembly_context);

                assembled_message.timestamp_milliseconds = assembled_timestamp_milliseconds;
                assembled_message.payload_slot = std::move(assembled_slot);
                assembled_message.payload_size = assembled_payload_size;
                slot_message_output = std::move(assembled_message);
                sequence_number_output = completed_entry.sequence_number;
                reliability_mode_output = reliability_mode;
                stream_handle_output = context_stream_handle;
                return true;
            }

            if (reliability_mode == ReliabilityMode::UNRELIABLE)
            {
                this->m_completed_contexts[this->m_completed_head] = CompletedContextEntry{};
                this->m_completed_head = ((this->m_completed_head + 1U) % queue_capacity);
                --this->m_completed_count;
                this->release_context(reassembly_context);
                continue;
            }

            return false;
        }

        return false;
    }

    bool ReassemblyManager::pop_completed_message_into(uint8_t *destination_buffer, std::size_t const destination_capacity, CompletedMessageMetadata &metadata_output) noexcept
    {
        if (destination_buffer == nullptr)
            return false;

        std::size_t const queue_capacity = this->m_completed_contexts.size();
        if (queue_capacity == 0U)
            return false;

        while (this->m_completed_count > 0U)
        {
            CompletedContextEntry const completed_entry = this->m_completed_contexts[this->m_completed_head];
            this->m_completed_contexts[this->m_completed_head] = CompletedContextEntry{};
            this->m_completed_head = ((this->m_completed_head + 1U) % queue_capacity);
            --this->m_completed_count;

            if (completed_entry.context == nullptr)
                continue;

            ReliabilityMode const reliability_mode = completed_entry.context->reliability_mode();
            TransportHandle const context_stream_handle = completed_entry.context->stream_handle();
            std::size_t subject_length = 0U;
            std::size_t payload_size = 0U;
            int64_t timestamp_milliseconds = 0;
            bool const assembled = completed_entry.context->assemble_into_buffer(destination_buffer, destination_capacity, subject_length, payload_size, timestamp_milliseconds);
            this->release_context(completed_entry.context);
            if (assembled)
            {
                metadata_output.source_node_identifier = completed_entry.source_identifier;
                metadata_output.subject_length = subject_length;
                metadata_output.payload_size = payload_size;
                metadata_output.timestamp_milliseconds = timestamp_milliseconds;
                metadata_output.sequence_number = completed_entry.sequence_number;
                metadata_output.reliability_mode = reliability_mode;
                metadata_output.stream_handle = context_stream_handle;
                return true;
            }
        }

        return false;
    }

    bool ReassemblyManager::has_pending_assemblies() const noexcept
    {
        return (this->m_completed_count > 0U);
    }

    void ReassemblyManager::purge_stream(TransportHandle const stream_handle) noexcept
    {
        std::size_t entry_index = 0;
        while (entry_index < this->m_active_contexts.size())
        {
            ReassemblyContext *const reassembly_context = this->m_active_contexts[entry_index].context;
            if ((reassembly_context != nullptr) && (reassembly_context->stream_handle() == stream_handle))
            {
                this->release_context(reassembly_context);
                this->erase_context_at_locked(entry_index);
            }
            else
            {
                ++entry_index;
            }
        }
    }

    std::size_t ReassemblyManager::active_context_count() const noexcept
    {
        return this->m_active_contexts.size();
    }

    bool ReassemblyManager::has_context(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return false;

        return (this->find_context_index_locked(ReassemblyKey{source_identifier, sequence_number}) < this->m_active_contexts.size());
    }

    std::optional<std::string_view> ReassemblyManager::get_subject(NodeIdentifier const &source_identifier, uint64_t sequence_number) const noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return std::nullopt;

        std::size_t const entry_index = this->find_context_index_locked(ReassemblyKey{source_identifier, sequence_number});
        if ((entry_index < this->m_active_contexts.size()) && (this->m_active_contexts[entry_index].context != nullptr) && this->m_active_contexts[entry_index].context->has_chunk_zero())
            return this->m_active_contexts[entry_index].context->subject();
        return std::nullopt;
    }

    void ReassemblyManager::evict_sequence(NodeIdentifier const &source_identifier, uint64_t sequence_number) noexcept
    {
        if ((sequence_number == 0) || is_node_identifier_empty(source_identifier))
            return;

        ReassemblyKey const sequence_key{source_identifier, sequence_number};
        std::size_t const entry_index = this->find_context_index_locked(sequence_key);
        if (entry_index < this->m_active_contexts.size())
        {
            if (this->m_active_contexts[entry_index].context != nullptr)
                this->release_context(this->m_active_contexts[entry_index].context);
            this->erase_context_at_locked(entry_index);
        }
    }

    void ReassemblyManager::clear() noexcept
    {
        for (ActiveReassemblyEntry const &entry : this->m_active_contexts)
            if (entry.context != nullptr)
                this->release_context(entry.context);
        this->m_active_contexts.clear();
        this->release_completed_contexts();
    }

    ReassemblyChunkPool &ReassemblyManager::chunk_pool() noexcept
    {
        return this->m_chunk_pool;
    }

    ObjectPool<ReassemblyContext> &ReassemblyManager::context_pool() noexcept
    {
        return this->m_context_pool;
    }

    bool ReassemblyManager::validate_chunk_consistency(NodeIdentifier const &source_identifier, uint64_t const sequence_number, uint32_t const chunk_index, uint32_t const total_chunks, std::size_t const payload_size, ReliabilityMode const reliability_mode) noexcept
    {
        if ((total_chunks == 0) || (chunk_index >= total_chunks) || (total_chunks > MAXIMUM_CHUNKS_PER_SEQUENCE) || (payload_size > this->m_maximum_message_size_bytes))
            return false;

        ReassemblyKey const reassembly_key{source_identifier, sequence_number};
        std::size_t const entry_index = this->find_context_index_locked(reassembly_key);
        if ((entry_index < this->m_active_contexts.size()) && (this->m_active_contexts[entry_index].context != nullptr))
        {
            ReassemblyContext *const context = this->m_active_contexts[entry_index].context;
            bool const metadata_mismatch = ((context->total_chunks() != total_chunks) || (context->reliability_mode() != reliability_mode));
            bool const size_overflow = (!context->has_received_chunk(chunk_index) && (context->total_payload_size() > (this->m_maximum_message_size_bytes - payload_size)));

            if (metadata_mismatch || size_overflow)
            {
                this->release_context(context);
                this->erase_context_at_locked(entry_index);
                return false;
            }
        }

        return true;
    }
} // namespace sss::communication::core
