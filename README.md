# SSS Communication
A high-throughput low-latency peer-to-peer mesh networking library for distributed applications using WebTransport.

This project provides mesh networking for distributed C++ applications using two transport mechanisms:
1. **WebTransport over HTTP/3 (QUIC)**: Transmits messages over network interfaces.
2. **POSIX Shared Memory**: Transmits zero-copy messages between local processes on the same machine.

The library automatically selects the transport:
* Remote processes communicate through WebTransport over QUIC.
* Co-located processes that share the same operating system kernel use POSIX Shared Memory when `prefer_shared_memory: true` is enabled on both peers (default: `false`).
* In mixed clusters, the engine uses **Dual-Dispatch**. It delivers zero-copy data to local peers and streams chunked data to remote peers simultaneously.

## Prerequisites
This project requires certain packages to be installed onto the system during the build process. To see the full list of packages required for building the library and running the test suites, please see the contents of the file [DEPENDENCIES](DEPENDENCIES).

Building the TypeScript client (`SSS_COMMUNICATION_BUILD_TYPESCRIPT=ON`) additionally requires Node.js, npm, and either Zig or Clang with a `wasm32-wasi` C++ sysroot.

## Configurations
The communication engine is configured via a YAML file (either under a top-level `communication:` mapping or as root keys). Connection identity and peer policy fields are required, while shared memory, TLS certificate paths, and internal `tuning` overrides are optional.

### Top-Level Configuration (`communication:`)
|Property|Type|Requirement / Default|Meaning|
|---|---|---|---|
|`listen_port`|`number`|**Required**|UDP port number bound for incoming WebTransport connections.|
|`listen_address`|`string`|**Required**|Host IPv4 address bound for incoming WebTransport connections (e.g., `"0.0.0.0"` or `"127.0.0.1"`).|
|`known_peers`|Sequence of mappings (`hostname`, `port`, optional `limit`) or `"hostname:port"` strings|**Required** (may be `[]` if `unknown_peers.allowed` is `true`)|Initial peer network endpoints and directional subject limits.|
|`unknown_peers`|Mapping (`allowed` boolean, optional `limit`)|**Required** (`allowed` is required; `limit` is optional)|Connection policy and fallback directional subject limits applied to incoming peers not listed in `known_peers`. Cannot be `allowed: false` when `known_peers` is `[]` (throws `std::invalid_argument` during startup).|
|`prefer_shared_memory`|`boolean`|Optional (`false`)|Whether to prefer zero-copy POSIX shared memory for co-located kernel peers.|
|`tls_certificate_path`|`string`|Optional (`""`)|Path to a PEM-encoded CA-signed leaf or fullchain TLS certificate file. If omitted (alongside `tls_private_key_path`), ephemeral 14-day self-signed certificates are generated in RAM and rotated every 7 days.|
|`tls_private_key_path`|`string`|Optional (`""`)|Path to the matching PEM-encoded TLS private key file (required whenever `tls_certificate_path` is specified).|
|`tuning`|Mapping|Optional (`{}`)|Optional sub-block for memory budgets, queues, reassembly pools, stream pools, and timeouts (see table below).|

```yaml
communication:
  listen_port: 4433
  listen_address: "0.0.0.0"
  prefer_shared_memory: true
  tls_certificate_path: ""
  tls_private_key_path: ""
  known_peers:
    - hostname: "192.168.1.10"
      port: 4433
      limit:
        incoming:
          allow:
            - "sensor/telemetry"
            - regex: "^diagnostics/node-[0-9]+$"
        passing:
          strict: true
          disallow:
            - "internal/diagnostics"
        outgoing:
          allow:
            - "control/commands"
    - hostname: "192.168.1.11"
      port: 4433
  unknown_peers:
    allowed: true
    limit:
      incoming:
        disallow:
          - "admin/commands"
      passing:
        strict: true
        disallow:
          - "internal/diagnostics"
      outgoing:
        allow:
          - "public/telemetry"
  tuning: # Optional - omit any key (or the whole block) to use defaults
    maximum_message_size_bytes: 33554432
    arena_size_bytes: 67108864
    maximum_heap_overflow_bytes: 134217728
```

### Tuning Configuration (`communication.tuning:`)
All properties below are optional and must be placed inside `tuning:` when overridden. Several defaults scale automatically from your configured limits when omitted. *(Ingress arena saturation shedding at `80%` and flow-control resume at `70%` are fixed internal hysteresis guards.)*

|Property|Type|Default|Meaning|
|---|---|---|---|
|`arena_size_bytes`|`number`|`67108864` (64 MB)|Static memory arena capacity in bytes (also sizes shared memory ring buffers).|
|`buffer_size_bytes`|`number`|`65536` (64 KB)|Fixed memory slot and wire chunk size in bytes.|
|`maximum_heap_overflow_bytes`|`number`|`134217728` (128 MB)|Maximum allowable dynamic heap fallback memory during traffic bursts. Setting `0` disables runtime heap fallback and enforces startup-only fixed-budget preallocation.|
|`maximum_message_size_bytes`|`number`|`33554432` (32 MB)|Maximum allowable logical message payload size in bytes.|
|`maximum_pending_packets_per_peer`|`number`|`max(1024, ceil(maximum_message_size_bytes / buffer_size_bytes) * 2)` (`1024` at defaults)|Maximum pending outbound chunks queued per individual peer.|
|`maximum_outbound_queue_depth`|`number`|`4096`|Maximum capacity of the cross-thread pending broadcast handoff queue.|
|`maximum_orphaned_packets_per_peer`|`number`|`64`|Maximum allowed un-associated continuation chunks per peer before eviction.|
|`maximum_inbound_backpressure_queue_size`|`number`|`4096`|Maximum capacity of the inbound queue holding messages during backpressure.|
|`unreliable_reassembly_timeout_milliseconds`|`number`|`50`|Reassembly deadline in milliseconds for unreliable message streams.|
|`reliable_reassembly_timeout_milliseconds`|`number`|`30000`|Reassembly deadline in milliseconds for reliable message streams.|
|`unreliable_stagnation_timeout_milliseconds`|`number`|`max(100, unreliable_reassembly_timeout_milliseconds * 2)` (`100` at defaults)|Duration in milliseconds before an un-serviced unreliable frame is deemed stagnant.|
|`handshake_timeout_seconds`|`number`|`10`|Timeout in seconds to complete the peer handshake before closing the connection.|
|`drop_stagnant_unreliable_on_peer_backpressure`|`boolean`|`true`|Whether to drop stagnant unreliable packets when a peer queue saturates.|
|`deduplication_cache_size`|`number`|`10000`|Maximum number of recent message sequence entries retained in the deduplication cache.|
|`dropped_message_cache_size`|`number`|`10000`|Maximum capacity of the ring cache tracking suppressed dropped message sequences.|
|`reliable_stream_pool_size`|`number`|`4`|Number of persistent unidirectional reliable WebTransport streams maintained per connected peer (valid range: `1` to `64`). Messages route by subject hash to provide strict per-subject FIFO ordering without cross-subject head-of-line blocking.|
|`reassembly_inline_chunk_capacity`|`number`|`64`|Number of inline frame chunk slots preallocated per reassembly context (valid range: `1` to `64`).|
|`reassembly_context_pool_capacity`|`number`|`256`|Preallocated capacity of the reassembly context pool.|
|`reassembly_small_chunk_slot_count`|`number`|`4096`|Number of preallocated small chunk slots sized below the datagram MTU (`1,136` bytes).|
|`reassembly_large_chunk_slot_count`|`number`|`128`|Number of preallocated large chunk slots handling chunks above `1,136` bytes up to `buffer_size_bytes` (or `65,536`).|
|`reassembly_preallocated_chunk_capacity`|`number`|`0`|Explicit overflow chunk entry capacity preallocated per pooled reassembly context (valid range: `0` to `65536`; `0` automatically derives capacity covering both `RELIABLE` and single-slot `UNRELIABLE` chunk counts when `maximum_heap_overflow_bytes` is `0`, and allocates lazily when overflow is enabled).|
|`stream_decoder_buffer_capacity`|`number`|`max(64, known_peers.size() * (reliable_stream_pool_size + 1))` (`64` at defaults)|Preallocated slot count for active and recycled stream frame accumulation buffers.|
|`message_descriptor_pool_capacity`|`number`|`max(4096, arena_size_bytes / buffer_size_bytes)` (`4096` at defaults)|Preallocated capacity of the message descriptor pool.|
|`shared_memory_lease_timeout_milliseconds`|`number`|`30000`|Timeout in milliseconds before an unacknowledged shared memory lease expires.|

### Directional Subject Filtering (`limit`)
Each configured peer in `known_peers` - as well as the `unknown_peers` fallback policy - can specify an optional `limit` map. If an incoming peer matches a `known_peers` entry, that entry's `limit` applies; otherwise, `unknown_peers.allowed` governs whether the connection is accepted, and `unknown_peers.limit` applies when accepted. This enables granular access control and topic isolation across three independent traffic directions:

| Direction | Traffic Flow | Enforcement Point | Behavior When Rejected |
| :--- | :--- | :--- | :--- |
| `incoming` | Peer -> Local Node | Message reception before reassembly | Rejects the message and prevents buffer allocation for this sequence. Continuation chunks are ignored. |
| `passing` | Other Peer -> Local Node -> Peer | Split-Horizon Relaying | The local node ingests the message for itself, but suppresses forwarding the frame to this specific peer. |
| `outgoing` | Local Node -> Peer | Local `broadcast()` call | Excludes this specific peer during frame enqueueing. If zero connected peers accept the subject, `broadcast()` returns `false` without allocating memory. |

#### Filtering Semantics: `allow` vs. `disallow`
Each directional block (`incoming`, `passing`, `outgoing`) accepts either an `allow` list or a `disallow` list:
* **Exact Literals vs. Regular Expressions**:
  * Plain string items (e.g., `"sensor/telemetry"`, `"/literal/with/slashes/"`) are always exact full-string literals with regex metacharacters treated literally and zero escaping needed.
  * Exact literals are sorted and deduplicated into a zero-allocation binary search table evaluated before any regex matching, bypassing PCRE2 completely when a filter contains only literal strings.
  * Mapping items (`- regex: "^telemetry/.*$"`) are compiled as full-subject UTF-8 PCRE2 regular expressions (`PCRE2_DOTALL | PCRE2_UTF | PCRE2_MATCH_INVALID_UTF | PCRE2_DUPNAMES`, supporting Unicode/emoji code points, inline modifiers such as `(?i)` and `(?x)`, and branch-reset capture groups across rules).
  * Multiple regular expression entries in an `allow` or `disallow` list are joined into a single branch-reset anchored PCRE2 pattern and JIT-compiled once at startup for single-pass evaluation.
* **Bounded Execution & Fail-Closed Guard**: Regex evaluations run with strict backtracking step and depth limits (`10,000` match steps, depth `1,000`). If a pattern exceeds runtime limits or encounters an internal PCRE2 error, evaluation fails closed (`false`) in both `allow` and `disallow` modes.
* **Whitelisting (`allow`)**: Only subjects matching an entry in `allow` are accepted. All other subjects are rejected.
* **Blacklisting (`disallow`)**: All subjects are accepted except subjects matching an entry in `disallow`.
* **Startup Validation**: Empty literal or regex patterns, invalid PCRE2 syntax, and malformed rule mappings throw `std::invalid_argument` during startup.
* **Empty Subjects**: Messages with an empty subject are rejected unconditionally on outbound broadcast, wire ingress, and shared memory ingress paths.
* **Mutual Exclusivity**: You cannot define both `allow` and `disallow` within the same directional block. The parser throws an exception during startup if both lists contain entries.
* **Permissive Default**: If a directional block is omitted, or contains an empty list, all subjects are permitted across that direction.

#### Strict Passing Mode (`strict`)
The `passing` directional limit exclusively supports an optional `strict: true | false` property (default: `false`).

When messages travel across multiple hops, message frames split into chunks. Chunk index 0 contains the topic subject. Continuation chunks, which are chunks that are after the first chunk (index 0), omit the subject to reduce duplicate network header overhead.

On asynchronous networks, continuation chunks can arrive at a relay node before chunk index 0 arrives:
* **Non-Strict Mode (`strict: false`)**: If chunk index 0 has not arrived yet, continuation chunks relay immediately to avoid latency.
* **Strict Mode (`strict: true`)**: The relay node will **not** forward any continuation chunks until chunk index 0 arrives and its subject is validated:
  * **Buffering**: Continuation chunks that arrive before chunk index 0 are held in a pending buffer.
  * **Subject Permitted**: When chunk index 0 arrives with an allowed subject, the node relays chunk index 0 and immediately releases all buffered continuation chunks to the peer.
  * **Subject Disallowed**: If chunk index 0 contains a disallowed subject, all buffered continuation chunks for that sequence are immediately purged and dropped. No data leaks to the restricted peer.
  * **Timeout Eviction**: If chunk index 0 does not arrive before the sequence reassembly timeout, buffered continuation chunks expire and are evicted without forwarding.

### TLS Certificates and Certificate-Hash Access
* **CA-Signed Mode**: Set both `tls_certificate_path` (leaf or full PEM chain) and `tls_private_key_path` together; specifying only one path, or providing missing, malformed, expired, or key-mismatched files throws during initialization. Every 60 seconds, file identity changes on disk (including symlink updates and atomic-rename renewals) hot-reload automatically without disconnecting existing peers. If a CA-signed certificate expires without valid renewed files on disk, the engine fails closed and shuts down cleanly without throwing (tearing down listeners and returning `false` from `process()` and `broadcast()`).
* **Self-Signed Fallback**: When both paths are omitted, ephemeral 14-day ECDSA P-256 certificates are generated in RAM and rotated proactively every 7 days.
* **Host-Served Certificate Hash**: Call `Communication::certificate_hash()` to retrieve a thread-safe `CertificateHashSnapshot` (`self_signed` flag plus `std::optional<CertificateHash>` containing the 32-byte SHA-256 leaf fingerprint currently loaded into `SSL_CTX`), or `Communication::certificate_hash_json()` to serialize `{"self_signed": true|false, "hash": "<base64-sha256>"|null}` for your own HTTP/HTTPS endpoint so WebTransport clients can configure `serverCertificateHashes`.

## Core Architecture
### Transport Mechanics
* **Hybrid Dual-Dispatch**: Transmits data through POSIX Shared Memory to co-located nodes and through WebTransport over QUIC to remote nodes in the same broadcast call.
* **Kernel Locality Detection**: Binds credential-verified (`SO_PEERCRED`) abstract `AF_UNIX` datagram sockets keyed by kernel boot identifier and node UUID, probing peers after handshake completion to enable local zero-copy IPC.
* **Deterministic Connection Collision Resolution**: Resolves simultaneous outbound connections between two nodes using lexical comparison of their Universally Unique Identifiers (UUID).

### Memory Safety and Flow Control
* **Pre-allocated Memory Pools**: Pre-allocates fixed-size aligned memory slots, reassembly contexts, and bounded queues at startup to eliminate runtime fragmentation and hot-path allocations.
* **Two-Tier Chunk Staging**: Separates small datagram-sized chunks (`<= 1,136` bytes) from large stream chunks (`> 1,136` bytes) so small unreliable traffic never exhausts large stream buffers.
* **Dynamic Burst Overflow vs. Fixed-Budget Operation**: Allows bounded heap overflow during bursts by default (`maximum_heap_overflow_bytes > 0`), or runs with zero runtime heap allocations after startup when `maximum_heap_overflow_bytes` is set to `0`.
* **Zero-Allocation Inline Subjects**: Stores topic subjects in inline buffers during reassembly and delivery to avoid per-chunk string allocations.
* **Multi-Peer Lease Reclamation & Crash Protection**: Tracks per-peer read acknowledgments in shared memory and automatically reclaims leases if a co-located peer crashes or disconnects.
* **Hysteresis Backpressure & Saturation Shedding**: Applies pause/resume flow-control thresholds on reliable streams, drops stagnant unreliable frames under queue pressure, and sheds unassociated unreliable chunks when arena saturation reaches threshold.

### Wire Protocol and Security
* **Static Nanopb & Varint Framing**: Encodes protocol frames through a static allocation-free nanopb codec behind variable-length integer (varint) frame prefixes to minimize header overhead and avoid runtime Protobuf heap churn.
* **Split-Horizon Relaying**: Prevents message reflection loops across multi-hop mesh topologies.
* **Optional CA Certificates & In-Memory Self-Signed Fallback**: Loads CA-signed PEM certificate chains with strict startup validation, automatic hot-reload when certificate/key files change on disk (including symlink/atomic-rename renewals), and fail-closed non-throwing shutdown if a CA-signed certificate expires without renewal, or falls back to rotating ephemeral ECDSA P-256 credentials in RAM when omitted (exposing the currently loaded SHA-256 leaf fingerprint via `Communication::certificate_hash()` and `Communication::certificate_hash_json()`).

### Reliability Modes

The library supports two message delivery modes:

- `ReliabilityMode::RELIABLE`: Guaranteed, ordered delivery. The transmission pipeline applies backpressure during network congestion or slow receiver processing so that no data is lost.
- `ReliabilityMode::UNRELIABLE`: Best-effort, lowest-latency delivery. Transmissions prioritize fresh data over guaranteed delivery. Stale or congested packets are discarded instead of delaying the transport pipeline. 

| Mode | Delivery Guarantee | Ordering | Congestion Behavior | Latency |
| :--- | :--- | :--- | :--- | :--- |
| **`RELIABLE`** | Guaranteed (no loss) | Strict in-order | Backpressure (sender pauses) | Balanced |
| **`UNRELIABLE`** | Best-effort (drop on pressure) | Best-effort | Frame drop (stale data discarded) | Minimal |

## Library (C++)
The communication engine is accessible through the `Communication` class.

### 1. Constructing the Communication Instance
```cpp
#include <sss/communication/communication.hpp>

// Initialize the communication instance with a YAML configuration file
sss::communication::Communication communication("communication.yaml");
```

### 2. Broadcasting Messages
Use the `broadcast` method to send messages to connected mesh peers.

Three overloads are available:
```cpp
// 1. Broadcast using std::string_view payload
bool sent_text = communication.broadcast("sensor/status", "SYSTEM_ONLINE", sss::communication::ReliabilityMode::RELIABLE);

// 2. Broadcast using std::vector<uint8_t> payload
std::vector<uint8_t> binary_payload = {0x01, 0x02, 0x03, 0x04};
bool sent_binary = communication.broadcast("sensor/telemetry", binary_payload, sss::communication::ReliabilityMode::UNRELIABLE);

// 3. Broadcast using a raw pointer and byte size
char const raw_buffer[] = "raw_telemetry_chunk";
bool sent_raw = communication.broadcast("sensor/raw", static_cast<void const *>(raw_buffer), (sizeof(raw_buffer) - 1), sss::communication::ReliabilityMode::UNRELIABLE);
```

### 3. Processing and Receiving Messages
Call `process` in your application loop to drive network reactor cycles and process network traffic. It accepts either an integer millisecond timeout or any `std::chrono::duration` (non-positive values poll without blocking, sub-millisecond positive values round up to `1 ms`, and large values clamp to `uint32_t` max milliseconds). When messages arrive, retrieve them using `pop_message`.

```cpp
// Drive reactor with a 10 millisecond timeout (integer milliseconds or std::chrono::duration)
communication.process(10);
communication.process(std::chrono::milliseconds(10));

// Extract all completed messages
while (std::optional<sss::communication::Message> message = communication.pop_message())
{
    std::cout << "Subject:      " << message->subject << "\n";
    std::cout << "Payload size: " << message->payload_size << " bytes\n";
    std::cout << "Payload:      \"" << message->text() << "\"\n";
}
```

### 4. Message Structure
The `Message` structure is a lightweight data container:
|Property / Method|Type|Meaning|
|---|---|---|
|`subject`|`std::string`|The topic subject string of the message.|
|`source_node_identifier`|`NodeIdentifier` (`std::array<uint8_t, 16>`)|The unique 16-byte identifier of the transmitting node.|
|`timestamp_milliseconds`|`int64_t`|The creation timestamp in milliseconds.|
|`payload`|`std::shared_ptr<uint8_t const []>`|The zero-copy reference-counted payload storage buffer.|
|`payload_size`|`std::size_t`|The total payload size in bytes.|
|`text()`|`std::string_view`|Zero-copy string view referencing the payload bytes.|
|`data()`|`uint8_t const *`|Pointer to the raw binary payload buffer.|

### 5. Node Identifier
Inspect the unique 16-byte binary identifier assigned to this communication node:
```cpp
sss::communication::NodeIdentifier const identifier = communication.node_identifier();
```

## Library (TypeScript)
The `@sss/sss-communication` package provides a browser WebTransport client backed by the embedded zero-allocation WebAssembly protocol engine. It has zero runtime dependencies, inlines the `.wasm` binary directly (no extra asset hosting required), and supports assembled message payloads up to 16 MB.

### 1. Connecting, Sending, and Receiving Messages
```ts
import {
    communication,
    reliabilityMode,
    type message,
} from "@sss/sss-communication";

const client = new communication(
    (inboundMessage: message): void => {
        console.log("Topic:", inboundMessage.topic);
        console.log("Source:", inboundMessage.sourceNodeIdentifier);
        console.log("Timestamp:", inboundMessage.timestampMilliseconds);
        console.log("Payload:", inboundMessage.payload);
    },
    (error: Error): void => {
        console.error("Fatal transport error:", error);
    },
    (closeInformation?: WebTransportCloseInfo): void => {
        console.log("Session closed:", closeInformation);
    },
    {
        // Omit for CA-signed HTTPS servers
        certificateHashesUrl: "https://host.example.com/certificate-hashes",
    },
);

await client.connect("https://host.example.com:4433/sss");
await client.send("sensor/status", "SYSTEM_ONLINE", reliabilityMode.reliable);
await client.send("sensor/telemetry", new Uint8Array([0x01, 0x02, 0x03]), reliabilityMode.unreliable);
await client.close();
```

### 2. Options (`communicationOptions`)
|Property|Type|Default|Meaning|
|---|---|---|---|
|`nodeIdentifier`|`Uint8Array`|Auto-generated|Optional non-zero 16-byte local node identifier overriding automatic generation.|
|`serverCertificateHashes`|`WebTransportHash[]`|`undefined`|Optional pinned server certificate SHA-256 digests passed directly to WebTransport. Takes precedence over `certificateHashesUrl` when both are provided.|
|`certificateHashesUrl`|`string`|`undefined`|Optional URL or relative path returning JSON `{ "hash": "<base64-sha256>" }` for self-signed servers. Omit or leave empty to use standard CA-signed HTTPS verification.|
|`handshakeTimeoutMilliseconds`|`number`|`10000`|Maximum time in milliseconds to wait for certificate hash fetching, WebTransport connection opening, and the peer handshake response. Must be a positive finite number.|

### 3. Message Structure (`message`)
|Property|Type|Meaning|
|---|---|---|
|`sourceNodeIdentifier`|`Uint8Array`|16-byte unique identifier of the remote node that sent the message.|
|`timestampMilliseconds`|`bigint`|Message creation timestamp in Unix epoch milliseconds.|
|`topic`|`string`|UTF-8 subject string identifying the message channel.|
|`payload`|`Uint8Array`|Raw binary message payload bytes.|

### 4. Browser Requirements
WebTransport requires an `https://` endpoint URL and a secure browser context (HTTPS or `http://localhost`, or any origin explicitly allowed by browser security settings or flags).

## CMake Integration
To link against the library in your `CMakeLists.txt`:
```cmake
cmake_minimum_required(VERSION 3.20)
project(example_application CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_subdirectory(path/to/sss-communication)

add_executable(example_application main.cpp)
target_link_libraries(example_application PRIVATE sss::communication)
```

Configure CMake with at least one target enabled:
- Native C++ library: `-DSSS_COMMUNICATION_BUILD_NATIVE=ON` together with either `-DSSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY=ON` or `-DSSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY=ON`.
- TypeScript client (with embedded WebAssembly): `-DSSS_COMMUNICATION_BUILD_TYPESCRIPT=ON`. This builds the unpacked ESM package in `build/typescript/dist/`, packs `build/typescript/sss-communication-<version>.tgz`, and registers `typescript_tests` in CTest when `SSS_COMMUNICATION_BUILD_TESTS=ON`.
