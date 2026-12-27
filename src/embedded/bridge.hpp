#pragma once

#include <cstdint>
#include <vector>

#include "configuration.hpp"
#include "inbound_observer.hpp"
#include "public/mesh_core.hpp"

namespace sss::communication::embedded
{
    /**
     * @brief Single-threaded embedded bridge owning fixed preallocated buffers and MeshCore.
     */
    class Bridge
    {
    private:
        /**
         * @brief Protocol core instance configured with fixed pools and zero runtime heap overflow.
         */
        core::MeshCore m_core;

        /**
         * @brief Embedded inbound observer validating peer handshakes and tracking protocol violations.
         */
        InboundObserver m_observer;

        /**
         * @brief Preallocated shared linear buffer for inbound wire, decoded message, and outbound message bytes.
         */
        std::vector<uint8_t> m_shared_buffer;

        /**
         * @brief Preallocated buffer holding one encoded outbound wire chunk or handshake reply at a time.
         */
        std::vector<uint8_t> m_outbound_wire_buffer;

        /**
         * @brief True once a valid monotonic baseline timestamp has been recorded for eviction scheduling.
         */
        bool m_has_eviction_baseline;

        /**
         * @brief Monotonic timestamp in milliseconds of the most recent expired-state eviction sweep.
         */
        int64_t m_last_eviction_milliseconds;

        /**
         * @brief True once the host runtime has configured a non-zero local node identifier.
         */
        bool m_has_local_node_identifier;

        /**
         * @brief True when a reactive handshake reply awaits emission through next_outbound_chunk.
         */
        bool m_pending_handshake_reply;

        /**
         * @brief True while an outbound chunked transmission is actively reading from m_shared_buffer.
         */
        bool m_outbound_active;

        /**
         * @brief Logical sequence number assigned to the active outbound message.
         */
        uint64_t m_outbound_sequence_number;

        /**
         * @brief Zero-based index of the next outbound chunk to encode.
         */
        uint32_t m_outbound_chunk_index;

        /**
         * @brief Total number of chunks planned for the active outbound message.
         */
        uint32_t m_outbound_total_chunks;

        /**
         * @brief Maximum payload byte capacity fitting inside chunk zero alongside the topic subject.
         */
        uint32_t m_outbound_chunk_zero_capacity;

        /**
         * @brief Maximum payload byte capacity fitting inside each continuation chunk.
         */
        uint32_t m_outbound_continuation_capacity;

        /**
         * @brief Reliability mode selected for the active outbound message.
         */
        ReliabilityMode m_outbound_reliability_mode;

        /**
         * @brief Wall-clock origin timestamp in milliseconds assigned to the active outbound message.
         */
        int64_t m_outbound_timestamp_milliseconds;

        /**
         * @brief Topic byte length stored at offset zero of m_shared_buffer for the active outbound message.
         */
        uint32_t m_outbound_topic_length;

        /**
         * @brief Total payload byte length following the topic inside m_shared_buffer for the active outbound message.
         */
        uint32_t m_outbound_payload_length;

        /**
         * @brief Byte offset within the outbound payload for the next chunk slice.
         */
        uint32_t m_outbound_payload_offset;

        /**
         * @brief Build compile-time MeshCoreConfiguration enforcing zero heap overflow after initialization.
         * @returns Populated MeshCoreConfiguration instance.
         */
        [[nodiscard]] static core::MeshCoreConfiguration make_core_configuration() noexcept;

        /**
         * @brief Periodically evict expired reassembly contexts and stream buffers when EVICTION_INTERVAL_MILLISECONDS elapses.
         * @param monotonic_milliseconds Current monotonic clock timestamp in milliseconds.
         */
        void maybe_evict_expired(int64_t const monotonic_milliseconds) noexcept;

        /**
         * @brief Pop one completed assembly into m_shared_buffer and write its 32-byte header at offset zero.
         * @returns STATUS_MESSAGE_READY, STATUS_MESSAGE_READY_MORE, or STATUS_NONE if empty.
         */
        [[nodiscard]] int32_t pop_completed_into_shared_buffer() noexcept;

    public:
        /**
         * @brief Construct Bridge and preallocate MeshCore alongside all flat transfer buffers.
         */
        explicit Bridge() noexcept;

        /**
         * @brief Destroy Bridge cleanly.
         */
        ~Bridge() = default;

        /**
         * @brief Deleted copy constructor.
         */
        Bridge(Bridge const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        Bridge &operator=(Bridge const &) = delete;

        /**
         * @brief Deleted move constructor.
         */
        Bridge(Bridge &&) = delete;

        /**
         * @brief Deleted move assignment operator.
         */
        Bridge &operator=(Bridge &&) = delete;

        /**
         * @brief Retrieve raw pointer to the start of the shared transfer buffer.
         * @returns Byte pointer to m_shared_buffer storage.
         */
        [[nodiscard]] uint8_t *shared_buffer_pointer() noexcept;

        /**
         * @brief Retrieve total byte capacity of the shared transfer buffer.
         * @returns Size of m_shared_buffer in bytes.
         */
        [[nodiscard]] uint32_t shared_buffer_capacity() const noexcept;

        /**
         * @brief Retrieve raw pointer to the start of the outbound encoded wire chunk buffer.
         * @returns Byte pointer to m_outbound_wire_buffer storage.
         */
        [[nodiscard]] uint8_t *outbound_wire_pointer() noexcept;

        /**
         * @brief Retrieve total byte capacity of the outbound encoded wire chunk buffer.
         * @returns Size of m_outbound_wire_buffer in bytes.
         */
        [[nodiscard]] uint32_t outbound_wire_capacity() const noexcept;

        /**
         * @brief Configure the permanent 16-byte local node identifier from four 32-bit little-endian words.
         * @param word_zero First 32-bit word (bytes 0 through 3).
         * @param word_one Second 32-bit word (bytes 4 through 7).
         * @param word_two Third 32-bit word (bytes 8 through 11).
         * @param word_three Fourth 32-bit word (bytes 12 through 15).
         * @returns Zero on success, ERROR_INVALID_ARGUMENT when all bytes are zero, or ERROR_BUFFER_BOUNDS if already configured.
         */
        [[nodiscard]] int32_t set_node_identifier(uint32_t const word_zero, uint32_t const word_one, uint32_t const word_two, uint32_t const word_three) noexcept;

        /**
         * @brief Encode the local client handshake frame into m_outbound_wire_buffer for immediate transmission.
         * @returns Positive wire byte count written into m_outbound_wire_buffer, or negative error code on invalid state or encode failure.
         */
        [[nodiscard]] int32_t encode_handshake() noexcept;

        /**
         * @brief Ingest wire bytes from m_shared_buffer and emit completed messages or trigger a reactive handshake reply.
         * @param stream_identifier Monotonic stream identifier, or zero for unreliable datagrams.
         * @param byte_length Number of wire bytes written at offset zero of m_shared_buffer, or zero to pop queued messages.
         * @param monotonic_milliseconds Current monotonic clock timestamp in milliseconds.
         * @returns Status code (>= 0) or negative error code (< 0).
         */
        [[nodiscard]] int32_t ingest_wire(uint32_t const stream_identifier, uint32_t const byte_length, double const monotonic_milliseconds) noexcept;

        /**
         * @brief Validate bounds and prepare an outbound message written at offset zero of m_shared_buffer for chunked encoding.
         * @param topic_length Topic byte length written at [0, topic_length).
         * @param payload_length Binary payload byte length written at [topic_length, topic_length + payload_length).
         * @param reliability_mode_value Reliability mode integer (0 = RELIABLE, 1 = UNRELIABLE).
         * @param monotonic_milliseconds Current monotonic clock timestamp in milliseconds.
         * @param wall_clock_milliseconds Current wall-clock timestamp in milliseconds.
         * @returns Positive chunk count on success, or negative error code on invalid parameters.
         */
        [[nodiscard]] int32_t prepare_outbound(uint32_t const topic_length, uint32_t const payload_length, uint32_t const reliability_mode_value, double const monotonic_milliseconds, double const wall_clock_milliseconds) noexcept;

        /**
         * @brief Encode the pending handshake reply or next outbound data chunk into m_outbound_wire_buffer.
         * @returns Positive wire byte count written into m_outbound_wire_buffer, zero when done, or negative error code on failure.
         */
        [[nodiscard]] int32_t next_outbound_chunk() noexcept;

        /**
         * @brief Purge incomplete reassembly contexts and decoder state belonging to a closed incoming stream.
         * @param stream_identifier Non-zero monotonic stream identifier that reached end-of-stream.
         */
        void purge_stream(uint32_t const stream_identifier) noexcept;
    };
} // namespace sss::communication::embedded
