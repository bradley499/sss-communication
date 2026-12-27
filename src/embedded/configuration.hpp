#pragma once

#include <cstddef>
#include <cstdint>

#include <sss/communication/communication.hpp>

#include "public/core_types.hpp"

namespace sss::communication::embedded
{
    /**
     * @brief Maximum permitted assembled message payload size in bytes compiled into the embedded module.
     */
    constexpr std::size_t MAXIMUM_MESSAGE_SIZE_BYTES = 16777216U;

    /**
     * @brief Fixed memory slot size hint in bytes compiled into the embedded module.
     */
    constexpr std::size_t ARENA_SLOT_SIZE_BYTES = 65536U;

    /**
     * @brief Total static memory arena byte capacity preallocated once at startup.
     */
    constexpr std::size_t ARENA_SIZE_BYTES = 65536U;

    /**
     * @brief Preallocated reassembly context pool capacity for concurrent incomplete messages.
     */
    constexpr uint32_t REASSEMBLY_CONTEXT_POOL_CAPACITY = 16U;

    /**
     * @brief Preallocated small chunk pool slot count sized for datagrams and small frames.
     */
    constexpr std::size_t SMALL_CHUNK_SLOT_COUNT = 1024U;

    /**
     * @brief Preallocated large chunk pool slot count sized for one maximum reliable message plus concurrent small streams.
     */
    constexpr std::size_t LARGE_CHUNK_SLOT_COUNT = 320U;

    /**
     * @brief Preallocated stream frame decoder buffer capacity for concurrent streams.
     */
    constexpr std::size_t STREAM_DECODER_BUFFER_CAPACITY = 16U;

    /**
     * @brief Fixed binary header size in bytes written ahead of decoded topic and payload inside shared buffer.
     */
    constexpr std::size_t INBOUND_MESSAGE_HEADER_BYTES = 32U;

    /**
     * @brief Byte offset of source node identifier inside the inbound decoded header.
     */
    constexpr std::size_t HEADER_SOURCE_IDENTIFIER_OFFSET = 0U;

    /**
     * @brief Byte offset of 64-bit little-endian timestamp inside the inbound decoded header.
     */
    constexpr std::size_t HEADER_TIMESTAMP_OFFSET = 16U;

    /**
     * @brief Byte offset of 32-bit little-endian topic byte length inside the inbound decoded header.
     */
    constexpr std::size_t HEADER_TOPIC_LENGTH_OFFSET = 24U;

    /**
     * @brief Byte offset of 32-bit little-endian payload byte length inside the inbound decoded header.
     */
    constexpr std::size_t HEADER_PAYLOAD_LENGTH_OFFSET = 28U;

    /**
     * @brief Total preallocated capacity in bytes of the shared inbound and outbound message transfer buffer.
     */
    constexpr std::size_t SHARED_BUFFER_BYTES = (INBOUND_MESSAGE_HEADER_BYTES + MAXIMUM_MESSAGE_SIZE_BYTES + MAXIMUM_SUBJECT_LENGTH);

    /**
     * @brief Total preallocated capacity in bytes of the outbound encoded wire chunk buffer.
     */
    constexpr std::size_t OUTBOUND_WIRE_BUFFER_BYTES = 70656U;

    /**
     * @brief Maximum byte count fed into a single stream ingestion call to stay within decoder limits.
     */
    constexpr std::size_t INBOUND_STREAM_FEED_SLICE_BYTES = 512U;

    /**
     * @brief Interval in milliseconds between automatic expired reassembly eviction sweeps.
     */
    constexpr int64_t EVICTION_INTERVAL_MILLISECONDS = 500LL;

    /**
     * @brief Fixed endpoint identifier representing the single connected native server peer.
     */
    constexpr core::EndpointIdentifier PEER_ENDPOINT_IDENTIFIER = static_cast<core::EndpointIdentifier>(2U);

    /**
     * @brief Byte length of a 128-bit node identifier.
     */
    constexpr std::size_t NODE_IDENTIFIER_BYTES = 16U;

    /**
     * @brief Return status indicating clean ingestion with no message or handshake reply ready.
     */
    constexpr int32_t STATUS_NONE = 0;

    /**
     * @brief Return status indicating one completed message was written into the shared buffer.
     */
    constexpr int32_t STATUS_MESSAGE_READY = 1;

    /**
     * @brief Return status indicating one completed message was written and additional completed messages remain queued.
     */
    constexpr int32_t STATUS_MESSAGE_READY_MORE = 2;

    /**
     * @brief Return status indicating a reactive handshake reply frame is queued for encoding into the outbound wire buffer.
     */
    constexpr int32_t STATUS_HANDSHAKE_REPLY_READY = 3;

    /**
     * @brief Return status indicating a peer handshake frame was validated after the local handshake was already sent.
     */
    constexpr int32_t STATUS_HANDSHAKE_COMPLETED = 4;

    /**
     * @brief Negative error code indicating a wire framing or handshake protocol violation.
     */
    constexpr int32_t ERROR_PROTOCOL_VIOLATION = -1;

    /**
     * @brief Negative error code indicating invalid input parameters.
     */
    constexpr int32_t ERROR_INVALID_ARGUMENT = -2;

    /**
     * @brief Negative error code indicating a buffer capacity, initialization, or reentrancy guard violation.
     */
    constexpr int32_t ERROR_BUFFER_BOUNDS = -3;

    /**
     * @brief Negative error code indicating wire frame serialization failed.
     */
    constexpr int32_t ERROR_ENCODE_FAILED = -4;
} // namespace sss::communication::embedded
