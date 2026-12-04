#pragma once

#include <sss/communication/communication.hpp>

#include "common/message_descriptor.hpp"
#include "context/transport_services.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Retained metadata for an active local reliable sequence replayed to late-joining peers.
     */
    struct ActiveSequenceEntry
    {
        /**
         * @brief Logical sequence number.
         */
        uint64_t sequence_number{0};

        /**
         * @brief Binary originating node identifier.
         */
        NodeIdentifier source_identifier{};

        /**
         * @brief Topic subject associated with the sequence.
         */
        std::string subject;

        /**
         * @brief Delivery reliability classification.
         */
        ReliabilityMode reliability_mode{ReliabilityMode::RELIABLE};

        /**
         * @brief Monotonic creation timestamp used for replay expiration.
         */
        std::chrono::steady_clock::time_point creation_time;

        /**
         * @brief Shared wire chunk descriptors cached for late-joining remote peer synchronization.
         */
        std::vector<std::shared_ptr<MessageDescriptor>> chunks;

        /**
         * @brief True if the sequence has an active local shared memory payload lease available for replay.
         */
        bool has_shared_memory_payload{false};

        /**
         * @brief Arena byte offset when has_shared_memory_payload is true.
         */
        uint64_t shared_memory_offset{0};

        /**
         * @brief Arena byte length when has_shared_memory_payload is true.
         */
        std::size_t payload_length{0};

        /**
         * @brief Origin message timestamp in milliseconds.
         */
        int64_t origin_timestamp_milliseconds{0};
    };

    /**
     * @brief Bounded store caching recent reliable sequences and chunk completeness for late-joining peers.
     */
    class ActiveSequenceStore
    {
    public:
        /**
         * @brief Default retention capacity for cached active sequences replayed to late-joining peers.
         */
        static constexpr std::size_t DEFAULT_ACTIVE_SEQUENCE_CAPACITY = 256;

        /**
         * @brief Construct an active sequence replay store.
         * @param context Non-owning runtime service bundle.
         * @param maximum_capacity Maximum cached active reliable sequences for late-joining replay.
         */
        explicit ActiveSequenceStore(TransportServices &context, std::size_t const maximum_capacity = DEFAULT_ACTIVE_SEQUENCE_CAPACITY);

        /**
         * @brief Default destructor.
         */
        ~ActiveSequenceStore() = default;

        ActiveSequenceStore(ActiveSequenceStore const &) = delete;
        ActiveSequenceStore &operator=(ActiveSequenceStore const &) = delete;
        ActiveSequenceStore(ActiveSequenceStore &&) = delete;
        ActiveSequenceStore &operator=(ActiveSequenceStore &&) = delete;

        /**
         * @brief Register or update a local sequence entry in the active replay cache.
         * @param entry Sequence metadata and shared chunk handles.
         */
        void register_sequence(ActiveSequenceEntry entry);

        /**
         * @brief Register chunk descriptors for a sequence into the active replay cache.
         * @param sequence_number Sequence identifier.
         * @param chunks Vector of chunk descriptors belonging to sequence_number.
         */
        void register_sequence(uint64_t const sequence_number, std::vector<std::shared_ptr<MessageDescriptor>> const &chunks);

        /**
         * @brief Check whether every expected chunk of sequence_number is present in active cache.
         * @param sequence_number Sequence number to inspect.
         * @returns True if complete sequence is cached.
         */
        [[nodiscard]] bool is_complete(uint64_t const sequence_number) const;

        /**
         * @brief Evict an active sequence entry by sequence number.
         * @param sequence_number Sequence number to erase.
         */
        void evict(uint64_t const sequence_number);

        /**
         * @brief Evict all active sequences lacking shared memory leases or external descriptor references.
         */
        void evict_unreferenced();

        /**
         * @brief Remove all entries from the active sequence replay cache.
         */
        void clear() noexcept;

        /**
         * @brief Snapshot active sequences sorted in ascending sequence number order for late-joining peer sync.
         * @returns Copy of active sequence entries ordered by sequence_number.
         */
        [[nodiscard]] std::vector<ActiveSequenceEntry> snapshot() const;

        /**
         * @brief Query current count of stored active sequence entries.
         * @returns Stored active sequence count.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Query retention capacity ceiling of the active sequence store.
         * @returns Maximum active sequence entry capacity.
         */
        [[nodiscard]] std::size_t capacity() const noexcept;

    private:
        /**
         * @brief Non-owning runtime service bundle used for lease retention checks.
         */
        TransportServices &m_context;

        /**
         * @brief Retention ceiling for m_entries.
         */
        std::size_t m_capacity;

        /**
         * @brief Bounded table of active reliable sequences keyed by sequence number.
         */
        std::unordered_map<uint64_t, ActiveSequenceEntry> m_entries;
    };
} // namespace sss::communication
