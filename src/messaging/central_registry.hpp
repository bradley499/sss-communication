#pragma once

#include "messaging/message_descriptor.hpp"
#include "utility/concurrency.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <unordered_map>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Storage entry holding outbound sequence chunks.
     */
    struct CentralRegistryEntry
    {
        /**
         * @brief Logical message sequence number.
         */
        uint64_t sequence_number{0};

        /**
         * @brief Message chunk descriptors belonging to this sequence.
         */
        std::vector<std::shared_ptr<MessageDescriptor>> chunks{};
    };

    /**
     * @brief Default preallocated sequence table capacity for sequence tracking.
     */
    constexpr std::size_t DEFAULT_CENTRAL_REGISTRY_CAPACITY = 2048;

    /**
     * @brief Central Outgoing Message Registry managing outbound message chunks.
     */
    class CentralRegistry
    {
    private:
        /**
         * @brief Target capacity ceiling of the registry.
         */
        std::size_t m_capacity;

        /**
         * @brief Lookup map storing active message sequence entries by sequence number.
         */
        std::unordered_map<uint64_t, CentralRegistryEntry> m_entries;

        /**
         * @brief Mutex protecting concurrent access to sequence entries.
         */
        mutable concurrency::Mutex m_mutex;

    public:
        /**
         * @brief Construct a CentralRegistry with preallocated sequence capacity.
         * @param capacity Target capacity ceiling.
         */
        explicit CentralRegistry(std::size_t capacity = DEFAULT_CENTRAL_REGISTRY_CAPACITY);

        /**
         * @brief Destroy the central registry.
         */
        ~CentralRegistry();

        /**
         * @brief Deleted copy constructor.
         */
        CentralRegistry(CentralRegistry const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        CentralRegistry &operator=(CentralRegistry const &) = delete;

        /**
         * @brief Register a sequence of message chunk descriptors.
         * @param sequence_number Sequence number of the message.
         * @param chunks Vector of shared pointers to chunk descriptors.
         * @param has_external_references Optional predicate callback checking external references.
         */
        void register_sequence(uint64_t const sequence_number, std::vector<std::shared_ptr<MessageDescriptor>> const &chunks, std::function<bool(uint64_t)> const &has_external_references = nullptr);

        /**
         * @brief Register a sequence containing a single message chunk descriptor.
         * @param sequence_number Sequence number of the message.
         * @param chunk Shared pointer to the single chunk descriptor.
         * @param has_external_references Optional predicate callback checking external references.
         */
        void register_sequence(uint64_t const sequence_number, std::shared_ptr<MessageDescriptor> const &chunk, std::function<bool(uint64_t)> const &has_external_references = nullptr);

        /**
         * @brief Check whether all chunks forming the full message are valid and present for a sequence.
         * @param sequence_number Sequence number to inspect.
         * @returns True if the full message is complete, false otherwise.
         */
        [[nodiscard]] bool is_full_message(uint64_t const sequence_number) const;

        /**
         * @brief Get all valid chunk descriptors for a sequence.
         * @param sequence_number Sequence number to query.
         * @returns Vector of chunk descriptors.
         */
        [[nodiscard]] std::vector<std::shared_ptr<MessageDescriptor>> get_sequence_chunks(uint64_t const sequence_number) const;

        /**
         * @brief Get all active sequence numbers in the registry.
         * @returns Vector of sequence numbers.
         */
        [[nodiscard]] std::vector<uint64_t> active_sequence_numbers() const;

        /**
         * @brief Evict a specific chunk or sequence from the registry.
         * @param sequence_number Sequence number to evict.
         */
        void evict_sequence(uint64_t const sequence_number);

        /**
         * @brief Check whether the registry has reached or exceeded its configured capacity ceiling.
         * @returns True if at capacity, false otherwise.
         */
        [[nodiscard]] bool is_saturated() const noexcept;

        /**
         * @brief Evict sequence entries that do not have external references or queue holds.
         * @param has_external_references Optional predicate callback checking external references.
         */
        void evict_unreferenced_sequences(std::function<bool(uint64_t)> const &has_external_references = nullptr);

        /**
         * @brief Clear all entries in the registry.
         */
        void clear() noexcept;
    };
} // namespace sss::communication
