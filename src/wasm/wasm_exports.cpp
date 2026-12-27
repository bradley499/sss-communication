#include "bridge.hpp"

#include <cstdint>

extern "C"
{
    /**
     * @brief Host import returning current monotonic clock time in milliseconds.
     * @returns Monotonic clock milliseconds from host runtime.
     */
    __attribute__((import_module("env"), import_name("monotonic_milliseconds"))) double wasm_host_monotonic_milliseconds();

    /**
     * @brief Host import returning current wall-clock time in milliseconds since epoch.
     * @returns Wall-clock milliseconds from host runtime.
     */
    __attribute__((import_module("env"), import_name("wall_clock_milliseconds"))) double wasm_host_wall_clock_milliseconds();
}

namespace
{
    /**
     * @brief Global embedded bridge constructed once during module initialization.
     */
    sss::communication::embedded::Bridge bridge;
} // namespace

extern "C"
{
    /**
     * @brief Retrieve the linear memory offset of the shared inbound and outbound transfer buffer.
     * @returns Unsigned 32-bit byte offset in linear memory.
     */
    __attribute__((export_name("wasm_get_buffer_pointer"))) uint32_t wasm_get_buffer_pointer()
    {
        return static_cast<uint32_t>(reinterpret_cast<uintptr_t>(bridge.shared_buffer_pointer()));
    }

    /**
     * @brief Retrieve the byte capacity of the shared inbound and outbound transfer buffer.
     * @returns Shared buffer byte capacity.
     */
    __attribute__((export_name("wasm_get_buffer_capacity"))) uint32_t wasm_get_buffer_capacity()
    {
        return bridge.shared_buffer_capacity();
    }

    /**
     * @brief Retrieve the linear memory offset of the outbound encoded wire chunk buffer.
     * @returns Unsigned 32-bit byte offset in linear memory.
     */
    __attribute__((export_name("wasm_get_wire_output_pointer"))) uint32_t wasm_get_wire_output_pointer()
    {
        return static_cast<uint32_t>(reinterpret_cast<uintptr_t>(bridge.outbound_wire_pointer()));
    }

    /**
     * @brief Retrieve the byte capacity of the outbound encoded wire chunk buffer.
     * @returns Outbound wire buffer byte capacity.
     */
    __attribute__((export_name("wasm_get_wire_output_capacity"))) uint32_t wasm_get_wire_output_capacity()
    {
        return bridge.outbound_wire_capacity();
    }

    /**
     * @brief Configure the permanent 16-byte local node identifier from four 32-bit words.
     * @param word_zero First little-endian 32-bit word.
     * @param word_one Second little-endian 32-bit word.
     * @param word_two Third little-endian 32-bit word.
     * @param word_three Fourth little-endian 32-bit word.
     * @returns Zero on success, or negative error code on invalid zero identifier.
     */
    __attribute__((export_name("wasm_set_node_identifier"))) int32_t wasm_set_node_identifier(uint32_t const word_zero, uint32_t const word_one, uint32_t const word_two, uint32_t const word_three)
    {
        return bridge.set_node_identifier(word_zero, word_one, word_two, word_three);
    }

    /**
     * @brief Encode the local client handshake frame into the outbound wire buffer for immediate transmission.
     * @returns Positive encoded wire byte length on success, or negative error code on invalid state or encode failure.
     */
    __attribute__((export_name("wasm_encode_handshake"))) int32_t wasm_encode_handshake()
    {
        return bridge.encode_handshake();
    }

    /**
     * @brief Ingest raw incoming wire bytes from offset zero of the shared buffer and extract completed frames.
     * @param stream_identifier Monotonic stream identifier or zero for datagrams.
     * @param byte_length Wire byte count written into the shared buffer, or zero to pop queued completed assemblies.
     * @returns Non-negative status code or negative error code on violation.
     */
    __attribute__((export_name("wasm_ingest_wire"))) int32_t wasm_ingest_wire(uint32_t const stream_identifier, uint32_t const byte_length)
    {
        return bridge.ingest_wire(stream_identifier, byte_length, wasm_host_monotonic_milliseconds());
    }

    /**
     * @brief Validate and slice an outgoing topic and payload stored at offset zero of the shared buffer.
     * @param topic_length Topic byte length at offset zero.
     * @param payload_length Binary payload byte length immediately following topic bytes.
     * @param reliability_mode Reliability mode integer (0 = RELIABLE, 1 = UNRELIABLE).
     * @returns Positive planned chunk count or negative error code on invalid bounds.
     */
    __attribute__((export_name("wasm_prepare_outbound"))) int32_t wasm_prepare_outbound(uint32_t const topic_length, uint32_t const payload_length, uint32_t const reliability_mode)
    {
        return bridge.prepare_outbound(topic_length, payload_length, reliability_mode, wasm_host_monotonic_milliseconds(), wasm_host_wall_clock_milliseconds());
    }

    /**
     * @brief Encode the next queued handshake reply or outbound data chunk into the outbound wire buffer.
     * @returns Positive encoded wire byte length, zero when completed, or negative error code on failure.
     */
    __attribute__((export_name("wasm_next_outbound_chunk"))) int32_t wasm_next_outbound_chunk()
    {
        return bridge.next_outbound_chunk();
    }

    /**
     * @brief Purge incomplete reassembly contexts and decoder state belonging to a closed incoming stream.
     * @param stream_identifier Non-zero monotonic stream identifier that reached end-of-stream.
     */
    __attribute__((export_name("wasm_purge_stream"))) void wasm_purge_stream(uint32_t const stream_identifier)
    {
        bridge.purge_stream(stream_identifier);
    }
}
