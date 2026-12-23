#include "common/configuration.hpp"

#include "core_types.hpp"

#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <arpa/inet.h>
#include <limits>
#include <stdexcept>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Load and parse a YAML file from disk into a root node tree.
         * @param file_path Path to configuration file.
         * @returns Parsed YAML root node.
         * @throws std::runtime_error If loading or parsing fails.
         */
        YAML::Node load_yaml_file(std::filesystem::path const &file_path)
        {
            std::error_code error_code;
            if (!std::filesystem::exists(file_path, error_code) || !std::filesystem::is_regular_file(file_path, error_code))
                throw std::runtime_error("Configuration file does not exist or is not a regular file: " + file_path.string());

            try
            {
                return YAML::LoadFile(file_path.string());
            }
            catch (std::exception const &exception)
            {
                throw std::runtime_error("Failed to load configuration file: " + std::string(exception.what()));
            }
        }

        /**
         * @brief Read an optional configuration field from a YAML node with fallback default.
         * @tparam FieldType Type to convert the YAML scalar or structure into.
         * @param node The parent YAML node.
         * @param key The property key name.
         * @param default_value Fallback value if key is not found.
         * @returns Extracted field value or default_value.
         */
        template <typename FieldType> FieldType read_field(YAML::Node const &node, std::string const &key, FieldType const &default_value)
        {
            if (node && node.IsMap() && node[key] && !node[key].IsNull())
            {
                try
                {
                    return node[key].as<FieldType>();
                }
                catch (YAML::Exception const &exception)
                {
                    throw std::invalid_argument("Invalid configuration value for key '" + key + "': " + std::string(exception.what()));
                }
            }
            return default_value;
        }

        /**
         * @brief Read a required configuration field from a YAML mapping node.
         * @tparam FieldType Type to convert the YAML scalar or structure into.
         * @param node The parent YAML node.
         * @param key The required property key name.
         * @returns Extracted field value.
         * @throws std::invalid_argument If the key is missing, null, or fails type conversion.
         */
        template <typename FieldType> FieldType read_required_field(YAML::Node const &node, std::string const &key)
        {
            if (!node || !node.IsMap() || !node[key] || node[key].IsNull())
                throw std::invalid_argument("Missing required configuration key '" + key + "'");

            try
            {
                return node[key].as<FieldType>();
            }
            catch (YAML::Exception const &exception)
            {
                throw std::invalid_argument("Invalid configuration value for key '" + key + "': " + std::string(exception.what()));
            }
        }

        /**
         * @brief Parse one allow or disallow rule sequence into literal and regex SubjectFilterRule items.
         * @param sequence_node YAML sequence node for allow or disallow entries.
         * @param field_name Field label used in validation error messages.
         * @returns Vector of parsed SubjectFilterRule entries.
         * @throws std::invalid_argument If the node is not a sequence or contains malformed items.
         */
        std::vector<SubjectFilterRule> read_subject_filter_rules(YAML::Node const &sequence_node, std::string const &field_name)
        {
            if (!sequence_node.IsSequence())
                throw std::invalid_argument(field_name + " must be a sequence of subject strings or { regex: ... } mappings");

            std::vector<SubjectFilterRule> rules;
            rules.reserve(sequence_node.size());

            for (YAML::Node const &item : sequence_node)
            {
                if (item.IsScalar())
                {
                    rules.push_back(SubjectFilterRule{item.as<std::string>(), false});
                    continue;
                }

                if (item.IsMap())
                {
                    if ((item.size() != 1U) || !item["regex"])
                        throw std::invalid_argument("Mapping entry in " + field_name + " must contain only a 'regex' key");

                    YAML::Node const regex_node = item["regex"];
                    if (!regex_node.IsScalar() || regex_node.IsNull())
                        throw std::invalid_argument("'regex' value in " + field_name + " must be a string");

                    rules.push_back(SubjectFilterRule{regex_node.as<std::string>(), true});
                    continue;
                }

                throw std::invalid_argument("Each entry in " + field_name + " must be a string or a { regex: ... } mapping");
            }

            return rules;
        }

        /**
         * @brief Read a subject filter containing optional allow and disallow lists.
         * @param node The parent YAML node for the directional filter.
         * @param allow_strict Flag indicating whether strict passing configuration is allowed.
         * @returns Constructed SubjectFilter instance.
         * @throws std::invalid_argument If allow or disallow is malformed, or if both contain entries, or if unknown keys exist.
         */
        SubjectFilter read_subject_filter(YAML::Node const &node, bool const allow_strict = false)
        {
            if (!node || !node.IsMap())
                throw std::invalid_argument("Directional limit must be a mapping containing 'allow' or 'disallow'");

            for (auto const &entry : node)
            {
                std::string const key = entry.first.as<std::string>();
                if ((key != "allow") && (key != "disallow") && (!allow_strict || (key != "strict")))
                {
                    if (allow_strict)
                        throw std::invalid_argument("Unknown key in passing limit mapping: " + key + " (expected 'allow', 'disallow', or 'strict')");
                    throw std::invalid_argument("Unknown key in directional filter mapping: " + key + " (expected 'allow' or 'disallow')");
                }
            }

            std::vector<SubjectFilterRule> allowed_rules;
            std::vector<SubjectFilterRule> disallowed_rules;

            if (node["allow"])
                allowed_rules = read_subject_filter_rules(node["allow"], "allow");

            if (node["disallow"])
                disallowed_rules = read_subject_filter_rules(node["disallow"], "disallow");

            SubjectFilter filter(allowed_rules, disallowed_rules);
            if (allow_strict && node["strict"])
            {
                if (!node["strict"].IsScalar())
                    throw std::invalid_argument("strict must be a boolean scalar");
                try
                {
                    filter.set_strict(node["strict"].as<bool>());
                }
                catch (YAML::Exception const &exception)
                {
                    throw std::invalid_argument("strict must be a valid boolean: " + std::string(exception.what()));
                }
            }
            return filter;
        }

        /**
         * @brief Read directional subject limits for a peer endpoint.
         * @param node The parent YAML node for the peer limit.
         * @returns Extracted PeerLimit structure.
         * @throws std::invalid_argument If the limit node is not a mapping, or contains unknown keys.
         */
        PeerLimit read_peer_limit(YAML::Node const &node)
        {
            if (!node || !node.IsMap())
                throw std::invalid_argument("limit must be a mapping with 'incoming', 'passing', or 'outgoing'");

            for (auto const &entry : node)
            {
                std::string const key = entry.first.as<std::string>();
                if ((key != "incoming") && (key != "passing") && (key != "outgoing"))
                    throw std::invalid_argument("Unknown key in limit mapping: " + key + " (expected 'incoming', 'passing', or 'outgoing')");
            }

            PeerLimit limit;
            if (node["incoming"])
            {
                if (!node["incoming"].IsMap())
                    throw std::invalid_argument("incoming limit must be a mapping containing 'allow' or 'disallow'");
                limit.incoming = read_subject_filter(node["incoming"], false);
            }
            if (node["passing"])
            {
                if (!node["passing"].IsMap())
                    throw std::invalid_argument("passing limit must be a mapping containing 'allow' or 'disallow'");
                limit.passing = read_subject_filter(node["passing"], true);
            }
            if (node["outgoing"])
            {
                if (!node["outgoing"].IsMap())
                    throw std::invalid_argument("outgoing limit must be a mapping containing 'allow' or 'disallow'");
                limit.outgoing = read_subject_filter(node["outgoing"], false);
            }

            return limit;
        }

        /**
         * @brief Check whether a peer endpoint duplicates an existing entry in the list.
         * @param peers Existing peer endpoints.
         * @param endpoint Candidate peer endpoint to check.
         * @returns True if endpoint matches an existing peer's resolved IP or hostname on the same port.
         */
        bool is_duplicate_peer_endpoint(std::vector<PeerEndpoint> const &peers, PeerEndpoint const &endpoint) noexcept
        {
            for (PeerEndpoint const &existing_peer : peers)
            {
                bool const resolved_matches = (!existing_peer.resolved_ip_address().empty() && (existing_peer.resolved_ip_address() == endpoint.resolved_ip_address()));
                bool const hostname_matches = (existing_peer.hostname() == endpoint.hostname());
                if ((resolved_matches || hostname_matches) && (existing_peer.port() == endpoint.port()))
                    return true;
            }
            return false;
        }

        /**
         * @brief Extract list of known peer endpoints from required YAML sequence.
         * @param node The parent YAML node.
         * @returns Vector of peer endpoint structures.
         * @throws std::invalid_argument If known_peers is missing, null, or malformed.
         */
        std::vector<PeerEndpoint> read_known_peers(YAML::Node const &node)
        {
            if (!node || !node.IsMap() || !node["known_peers"] || node["known_peers"].IsNull() || !node["known_peers"].IsSequence())
                throw std::invalid_argument("known_peers is required and must be a sequence (use [] for an empty list)");

            std::vector<PeerEndpoint> peers;
            for (YAML::Node const &item : node["known_peers"])
            {
                if (item.IsScalar())
                {
                    std::string const address_string = item.as<std::string>();
                    std::size_t const colon_position = address_string.find(':');
                    if (colon_position == std::string::npos)
                        throw std::invalid_argument("Scalar peer in known_peers must be in format 'hostname:port': " + address_string);
                    PeerEndpoint endpoint(address_string);
                    if (endpoint.port() == 0)
                        throw std::invalid_argument("Scalar peer in known_peers must be in format 'hostname:port': " + address_string);

                    if (is_duplicate_peer_endpoint(peers, endpoint))
                        throw std::invalid_argument("Duplicate peer endpoint in known_peers: " + endpoint.hostname() + ":" + std::to_string(endpoint.port()));

                    peers.push_back(std::move(endpoint));
                    continue;
                }

                if (!item.IsMap())
                    throw std::invalid_argument("Each entry in known_peers must be a mapping with 'hostname' and 'port'");

                for (auto const &entry : item)
                {
                    std::string const key = entry.first.as<std::string>();
                    if ((key != "hostname") && (key != "port") && (key != "limit"))
                        throw std::invalid_argument("Unknown key in known_peers entry: " + key + " (expected 'hostname', 'port', or 'limit')");
                }

                if (!item["hostname"] || !item["port"])
                    throw std::invalid_argument("Each entry in known_peers must specify both 'hostname' and 'port'");

                if (!item["hostname"].IsScalar() || !item["port"].IsScalar())
                    throw std::invalid_argument("hostname and port in known_peers must be scalar values");

                std::string const peer_hostname = item["hostname"].as<std::string>();
                uint16_t peer_port = 0;
                try
                {
                    peer_port = item["port"].as<uint16_t>();
                }
                catch (YAML::Exception const &exception)
                {
                    throw std::invalid_argument("Invalid port in known_peers entry: " + std::string(exception.what()));
                }

                if (peer_hostname.empty())
                    throw std::invalid_argument("Peer hostname cannot be empty");
                if (peer_port == 0)
                    throw std::invalid_argument("Peer port must be non-zero");

                PeerLimit limit{};
                if (item["limit"])
                    limit = read_peer_limit(item["limit"]);

                PeerEndpoint endpoint(peer_hostname, peer_port, std::move(limit));

                if (is_duplicate_peer_endpoint(peers, endpoint))
                    throw std::invalid_argument("Duplicate peer endpoint in known_peers: " + endpoint.hostname() + ":" + std::to_string(endpoint.port()));

                peers.push_back(std::move(endpoint));
            }
            return peers;
        }

        /**
         * @brief Validate and return the required unknown_peers YAML mapping node.
         * @param node The parent configuration YAML node.
         * @returns Validated unknown_peers mapping node.
         * @throws std::invalid_argument If unknown_peers is missing, null, not a mapping, or contains unsupported keys.
         */
        YAML::Node validate_unknown_peers_mapping(YAML::Node const &node)
        {
            if (!node || !node.IsMap() || !node["unknown_peers"] || node["unknown_peers"].IsNull() || !node["unknown_peers"].IsMap())
                throw std::invalid_argument("unknown_peers is required and must be a mapping containing 'allowed'");

            YAML::Node const unknown_node = node["unknown_peers"];
            for (auto const &entry : unknown_node)
            {
                std::string const key = entry.first.as<std::string>();
                if ((key != "allowed") && (key != "limit"))
                    throw std::invalid_argument("Unknown key in unknown_peers mapping: " + key + " (expected 'allowed' or 'limit')");
            }

            return unknown_node;
        }

        /**
         * @brief Extract the required allowed boolean flag from the unknown_peers configuration block.
         * @param node The parent configuration YAML node.
         * @returns True if unknown peers are allowed, false otherwise.
         * @throws std::invalid_argument If unknown_peers or its allowed field is missing or malformed.
         */
        bool read_unknown_peers_allowed(YAML::Node const &node)
        {
            YAML::Node const unknown_node = validate_unknown_peers_mapping(node);
            if (!unknown_node["allowed"] || unknown_node["allowed"].IsNull() || !unknown_node["allowed"].IsScalar())
                throw std::invalid_argument("unknown_peers.allowed is required and must be a boolean scalar");

            try
            {
                return unknown_node["allowed"].as<bool>();
            }
            catch (YAML::Exception const &exception)
            {
                throw std::invalid_argument("unknown_peers.allowed must be a valid boolean: " + std::string(exception.what()));
            }
        }

        /**
         * @brief Extract directional subject limits from the unknown_peers configuration block.
         * @param node The parent configuration YAML node.
         * @returns Parsed PeerLimit for unknown peers, or default permissive limits if omitted.
         * @throws std::invalid_argument If unknown_peers or its limit mapping is malformed.
         */
        PeerLimit read_unknown_peers_limit(YAML::Node const &node)
        {
            YAML::Node const unknown_node = validate_unknown_peers_mapping(node);
            if (!unknown_node["limit"] || unknown_node["limit"].IsNull())
                return PeerLimit{};

            return read_peer_limit(unknown_node["limit"]);
        }

        /**
         * @brief Validate and return the optional tuning YAML mapping node.
         * @param node The resolved configuration YAML node.
         * @returns Validated tuning mapping node, or an empty node if absent or null.
         * @throws std::invalid_argument If tuning is present and not a YAML mapping.
         */
        YAML::Node validate_tuning_mapping(YAML::Node const &node)
        {
            if (!node || !node.IsMap() || !node["tuning"] || node["tuning"].IsNull())
                return YAML::Node{};

            YAML::Node const tuning_node = node["tuning"];
            if (!tuning_node.IsMap())
                throw std::invalid_argument("tuning must be a YAML mapping");

            return tuning_node;
        }

        /**
         * @brief Resolve the configuration YAML node, extracting optional communication root mapping.
         * @param node The input parsed YAML node.
         * @returns The resolved configuration node.
         * @throws std::invalid_argument If the node or communication section is missing, null, or not a mapping.
         */
        YAML::Node resolve_configuration_node(YAML::Node const &node)
        {
            if (!node || node.IsNull() || !node.IsMap())
                throw std::invalid_argument("Configuration root must be a YAML mapping");

            if (node["communication"])
            {
                YAML::Node const communication_node = node["communication"];
                if (!communication_node || communication_node.IsNull() || !communication_node.IsMap())
                    throw std::invalid_argument("'communication' configuration section must be a YAML mapping");
                return communication_node;
            }

            return node;
        }

        /**
         * @brief Default static memory arena capacity in bytes (64 MB).
         */
        constexpr uint64_t DEFAULT_ARENA_SIZE_BYTES = (64ULL * 1024ULL * 1024ULL);

        /**
         * @brief Default fixed memory buffer slot size in bytes (64 KB).
         */
        constexpr uint32_t DEFAULT_BUFFER_SIZE_BYTES = 65536;

        /**
         * @brief Minimum allowable buffer size in bytes to fit network framing overheads.
         */
        constexpr uint32_t MINIMUM_BUFFER_SIZE_BYTES = 512;

        /**
         * @brief Default maximum allowable dynamic heap overflow memory in bytes (128 MB).
         */
        constexpr uint64_t DEFAULT_MAXIMUM_HEAP_OVERFLOW_BYTES = (128ULL * 1024ULL * 1024ULL);

        /**
         * @brief Default maximum allowable logical message payload size in bytes (32 MB).
         */
        constexpr uint64_t DEFAULT_MAXIMUM_MESSAGE_SIZE_BYTES = (32ULL * 1024ULL * 1024ULL);

        /**
         * @brief Default capacity of the lock-free outbound ring buffer queue.
         */
        constexpr uint32_t DEFAULT_MAXIMUM_OUTBOUND_QUEUE_DEPTH = 4096;

        /**
         * @brief Default maximum allowed orphaned packets retained per peer.
         */
        constexpr uint32_t DEFAULT_MAXIMUM_ORPHANED_PACKETS_PER_PEER = 64;

        /**
         * @brief Default maximum number of pending outbound packets queued per peer.
         */
        constexpr uint32_t DEFAULT_MAXIMUM_PENDING_PACKETS_PER_PEER = 1024;

        /**
         * @brief Default maximum queue depth for inbound messages during backpressure.
         */
        constexpr uint32_t DEFAULT_MAXIMUM_INBOUND_BACKPRESSURE_QUEUE_SIZE = 4096;

        /**
         * @brief Default reassembly timeout in milliseconds for unreliable message streams.
         */
        constexpr uint32_t DEFAULT_UNRELIABLE_REASSEMBLY_TIMEOUT_MILLISECONDS = 50;

        /**
         * @brief Default reassembly timeout in milliseconds for reliable message streams.
         */
        constexpr uint32_t DEFAULT_RELIABLE_REASSEMBLY_TIMEOUT_MILLISECONDS = 30000;

        /**
         * @brief Default timeout in milliseconds before an unreliable frame is considered stagnant.
         */
        constexpr uint32_t DEFAULT_UNRELIABLE_STAGNATION_TIMEOUT_MILLISECONDS = 100;

        /**
         * @brief Default timeout in seconds to complete a peer handshake before closing the connection.
         */
        constexpr uint32_t DEFAULT_HANDSHAKE_TIMEOUT_SECONDS = 10;

        /**
         * @brief Default flag enabling proactive dropping of stagnant unreliable chunks on peer backpressure.
         */
        constexpr bool DEFAULT_DROP_STAGNANT_UNRELIABLE_ON_PEER_BACKPRESSURE = true;

        /**
         * @brief Default capacity of the cache tracking recently dropped message sequences.
         */
        constexpr uint32_t DEFAULT_DROPPED_MESSAGE_CACHE_SIZE = 10000;

        /**
         * @brief Default flag controlling whether zero-copy shared memory is preferred for co-located peers.
         */
        constexpr bool DEFAULT_PREFER_SHARED_MEMORY = false;

        /**
         * @brief Default number of inline frame chunk slots preallocated per reassembly context.
         */
        constexpr uint32_t DEFAULT_REASSEMBLY_INLINE_CHUNK_CAPACITY = 64;

        /**
         * @brief Default preallocated capacity of the reassembly context pool.
         */
        constexpr uint32_t DEFAULT_REASSEMBLY_CONTEXT_POOL_CAPACITY = 256;

        /**
         * @brief Default preallocated capacity of the message descriptor pool.
         */
        constexpr uint32_t DEFAULT_MESSAGE_DESCRIPTOR_POOL_CAPACITY = 4096;

        /**
         * @brief Default timeout in milliseconds before an unacknowledged shared memory lease expires.
         */
        constexpr uint32_t DEFAULT_SHARED_MEMORY_LEASE_TIMEOUT_MILLISECONDS = 30000;

        /**
         * @brief Default maximum number of message sequence entries retained in the deduplication cache.
         */
        constexpr uint32_t DEFAULT_DEDUPLICATION_CACHE_SIZE = 10000;

        /**
         * @brief Default number of persistent unidirectional reliable streams maintained per connected peer.
         */
        constexpr uint32_t DEFAULT_RELIABLE_STREAM_POOL_SIZE = 4;

        /**
         * @brief Minimum allowable reliable stream pool size per connected peer.
         */
        constexpr uint32_t MINIMUM_RELIABLE_STREAM_POOL_SIZE = 1;

        /**
         * @brief Maximum allowable reliable stream pool size per connected peer.
         */
        constexpr uint32_t MAXIMUM_RELIABLE_STREAM_POOL_SIZE = 64;

        /**
         * @brief Default number of preallocated small chunk slots in ReassemblyChunkPool.
         */
        constexpr uint32_t DEFAULT_REASSEMBLY_SMALL_CHUNK_SLOT_COUNT = 4096;

        /**
         * @brief Default number of preallocated large chunk slots in ReassemblyChunkPool.
         */
        constexpr uint32_t DEFAULT_REASSEMBLY_LARGE_CHUNK_SLOT_COUNT = 128;

        /**
         * @brief Default explicit overflow chunk entry capacity preallocated per pooled reassembly context.
         */
        constexpr uint32_t DEFAULT_REASSEMBLY_PREALLOCATED_CHUNK_CAPACITY = 0;

        /**
         * @brief Default preallocated capacity for stream frame decoder buffers.
         */
        constexpr uint32_t DEFAULT_STREAM_DECODER_BUFFER_CAPACITY = 64;

        /**
         * @brief Clamp an unsigned 64-bit value into the uint32_t range.
         * @param value Unsigned 64-bit input value.
         * @returns Clamped uint32_t value.
         */
        [[nodiscard]] uint32_t clamp_to_uint32(uint64_t const value) noexcept
        {
            uint64_t const maximum_uint32 = static_cast<uint64_t>(std::numeric_limits<uint32_t>::max());
            return static_cast<uint32_t>(std::min<uint64_t>(value, maximum_uint32));
        }

        /**
         * @brief Compute the default per-peer pending packet limit when omitted from YAML.
         * @param maximum_message_size_bytes Configured maximum logical message payload size in bytes.
         * @param buffer_size_bytes Configured fixed memory slot size in bytes.
         * @returns Default maximum pending packets per peer.
         */
        [[nodiscard]] uint32_t compute_default_maximum_pending_packets_per_peer(uint64_t const maximum_message_size_bytes, uint32_t const buffer_size_bytes) noexcept
        {
            if (buffer_size_bytes == 0U)
                return DEFAULT_MAXIMUM_PENDING_PACKETS_PER_PEER;

            uint64_t const slot_size = static_cast<uint64_t>(buffer_size_bytes);
            uint64_t const chunks_per_maximum_message = ((maximum_message_size_bytes / slot_size) + (((maximum_message_size_bytes % slot_size) != 0ULL) ? 1ULL : 0ULL));
            uint64_t const two_message_budget = ((chunks_per_maximum_message > (std::numeric_limits<uint64_t>::max() / 2ULL)) ? std::numeric_limits<uint64_t>::max() : (chunks_per_maximum_message * 2ULL));
            return clamp_to_uint32(std::max<uint64_t>(static_cast<uint64_t>(DEFAULT_MAXIMUM_PENDING_PACKETS_PER_PEER), two_message_budget));
        }

        /**
         * @brief Compute the default unreliable stagnation timeout when omitted from YAML.
         * @param unreliable_reassembly_timeout_milliseconds Configured unreliable reassembly timeout in milliseconds.
         * @returns Default unreliable stagnation timeout in milliseconds.
         */
        [[nodiscard]] uint32_t compute_default_unreliable_stagnation_timeout_milliseconds(uint32_t const unreliable_reassembly_timeout_milliseconds) noexcept
        {
            uint64_t const doubled_reassembly_timeout = (static_cast<uint64_t>(unreliable_reassembly_timeout_milliseconds) * 2ULL);
            return clamp_to_uint32(std::max<uint64_t>(static_cast<uint64_t>(DEFAULT_UNRELIABLE_STAGNATION_TIMEOUT_MILLISECONDS), doubled_reassembly_timeout));
        }

        /**
         * @brief Compute the default message descriptor pool capacity when omitted from YAML.
         * @param arena_size_bytes Configured static memory arena capacity in bytes.
         * @param buffer_size_bytes Configured fixed memory slot size in bytes.
         * @returns Default message descriptor pool capacity.
         */
        [[nodiscard]] uint32_t compute_default_message_descriptor_pool_capacity(uint64_t const arena_size_bytes, uint32_t const buffer_size_bytes) noexcept
        {
            if (buffer_size_bytes == 0U)
                return DEFAULT_MESSAGE_DESCRIPTOR_POOL_CAPACITY;

            uint64_t const arena_slot_count = (arena_size_bytes / static_cast<uint64_t>(buffer_size_bytes));
            return clamp_to_uint32(std::max<uint64_t>(static_cast<uint64_t>(DEFAULT_MESSAGE_DESCRIPTOR_POOL_CAPACITY), arena_slot_count));
        }

        /**
         * @brief Compute the default stream decoder buffer capacity when omitted from YAML.
         * @param known_peer_count Number of configured known peers.
         * @param reliable_stream_pool_size Configured reliable stream pool size per peer.
         * @returns Default stream decoder buffer capacity.
         */
        [[nodiscard]] uint32_t compute_default_stream_decoder_buffer_capacity(std::size_t const known_peer_count, uint32_t const reliable_stream_pool_size) noexcept
        {
            uint64_t const peer_count = static_cast<uint64_t>(known_peer_count);
            uint64_t const streams_per_peer = (static_cast<uint64_t>(reliable_stream_pool_size) + 1ULL);
            uint64_t const scaled_capacity = ((peer_count > (std::numeric_limits<uint64_t>::max() / streams_per_peer)) ? std::numeric_limits<uint64_t>::max() : (peer_count * streams_per_peer));
            return clamp_to_uint32(std::max<uint64_t>(static_cast<uint64_t>(DEFAULT_STREAM_DECODER_BUFFER_CAPACITY), scaled_capacity));
        }
    } // namespace

    Configuration::Configuration(YAML::Node const &node)
        : Configuration(resolve_configuration_node(node), true)
    {
    }

    Configuration::Configuration(YAML::Node const &node, bool const is_resolved)
        : Configuration((is_resolved ? node : resolve_configuration_node(node)), validate_tuning_mapping((is_resolved ? node : resolve_configuration_node(node))))
    {
    }

    Configuration::Configuration(YAML::Node const &node, YAML::Node const &tuning_node)
        : m_listen_port(read_required_field<uint16_t>(node, "listen_port")),
          m_known_peers(read_known_peers(node)),
          m_allow_unknown_peers(read_unknown_peers_allowed(node)),
          m_unknown_peer_limit(read_unknown_peers_limit(node)),
          m_arena_size_bytes(read_field<uint64_t>(tuning_node, "arena_size_bytes", DEFAULT_ARENA_SIZE_BYTES)),
          m_buffer_size_bytes(read_field<uint32_t>(tuning_node, "buffer_size_bytes", DEFAULT_BUFFER_SIZE_BYTES)),
          m_maximum_heap_overflow_bytes(read_field<uint64_t>(tuning_node, "maximum_heap_overflow_bytes", DEFAULT_MAXIMUM_HEAP_OVERFLOW_BYTES)),
          m_maximum_message_size_bytes(read_field<uint64_t>(tuning_node, "maximum_message_size_bytes", DEFAULT_MAXIMUM_MESSAGE_SIZE_BYTES)),
          m_maximum_outbound_queue_depth(read_field<uint32_t>(tuning_node, "maximum_outbound_queue_depth", DEFAULT_MAXIMUM_OUTBOUND_QUEUE_DEPTH)),
          m_maximum_orphaned_packets_per_peer(read_field<uint32_t>(tuning_node, "maximum_orphaned_packets_per_peer", DEFAULT_MAXIMUM_ORPHANED_PACKETS_PER_PEER)),
          m_maximum_pending_packets_per_peer(read_field<uint32_t>(tuning_node, "maximum_pending_packets_per_peer", compute_default_maximum_pending_packets_per_peer(this->m_maximum_message_size_bytes, this->m_buffer_size_bytes))),
          m_maximum_inbound_backpressure_queue_size(read_field<uint32_t>(tuning_node, "maximum_inbound_backpressure_queue_size", DEFAULT_MAXIMUM_INBOUND_BACKPRESSURE_QUEUE_SIZE)),
          m_unreliable_reassembly_timeout_milliseconds(read_field<uint32_t>(tuning_node, "unreliable_reassembly_timeout_milliseconds", DEFAULT_UNRELIABLE_REASSEMBLY_TIMEOUT_MILLISECONDS)),
          m_reliable_reassembly_timeout_milliseconds(read_field<uint32_t>(tuning_node, "reliable_reassembly_timeout_milliseconds", DEFAULT_RELIABLE_REASSEMBLY_TIMEOUT_MILLISECONDS)),
          m_unreliable_stagnation_timeout_milliseconds(read_field<uint32_t>(tuning_node, "unreliable_stagnation_timeout_milliseconds", compute_default_unreliable_stagnation_timeout_milliseconds(this->m_unreliable_reassembly_timeout_milliseconds))),
          m_handshake_timeout_seconds(read_field<uint32_t>(tuning_node, "handshake_timeout_seconds", DEFAULT_HANDSHAKE_TIMEOUT_SECONDS)),
          m_drop_stagnant_unreliable_on_peer_backpressure(read_field<bool>(tuning_node, "drop_stagnant_unreliable_on_peer_backpressure", DEFAULT_DROP_STAGNANT_UNRELIABLE_ON_PEER_BACKPRESSURE)),
          m_dropped_message_cache_size(read_field<uint32_t>(tuning_node, "dropped_message_cache_size", DEFAULT_DROPPED_MESSAGE_CACHE_SIZE)),
          m_prefer_shared_memory(read_field<bool>(node, "prefer_shared_memory", DEFAULT_PREFER_SHARED_MEMORY)),
          m_reassembly_inline_chunk_capacity(read_field<uint32_t>(tuning_node, "reassembly_inline_chunk_capacity", DEFAULT_REASSEMBLY_INLINE_CHUNK_CAPACITY)),
          m_reassembly_context_pool_capacity(read_field<uint32_t>(tuning_node, "reassembly_context_pool_capacity", DEFAULT_REASSEMBLY_CONTEXT_POOL_CAPACITY)),
          m_message_descriptor_pool_capacity(read_field<uint32_t>(tuning_node, "message_descriptor_pool_capacity", compute_default_message_descriptor_pool_capacity(this->m_arena_size_bytes, this->m_buffer_size_bytes))),
          m_shared_memory_lease_timeout_milliseconds(read_field<uint32_t>(tuning_node, "shared_memory_lease_timeout_milliseconds", DEFAULT_SHARED_MEMORY_LEASE_TIMEOUT_MILLISECONDS)),
          m_listen_address(read_required_field<std::string>(node, "listen_address")),
          m_deduplication_cache_size(read_field<uint32_t>(tuning_node, "deduplication_cache_size", DEFAULT_DEDUPLICATION_CACHE_SIZE)),
          m_reliable_stream_pool_size(read_field<uint32_t>(tuning_node, "reliable_stream_pool_size", DEFAULT_RELIABLE_STREAM_POOL_SIZE)),
          m_reassembly_small_chunk_slot_count(read_field<uint32_t>(tuning_node, "reassembly_small_chunk_slot_count", DEFAULT_REASSEMBLY_SMALL_CHUNK_SLOT_COUNT)),
          m_reassembly_large_chunk_slot_count(read_field<uint32_t>(tuning_node, "reassembly_large_chunk_slot_count", DEFAULT_REASSEMBLY_LARGE_CHUNK_SLOT_COUNT)),
          m_reassembly_preallocated_chunk_capacity(read_field<uint32_t>(tuning_node, "reassembly_preallocated_chunk_capacity", DEFAULT_REASSEMBLY_PREALLOCATED_CHUNK_CAPACITY)),
          m_stream_decoder_buffer_capacity(read_field<uint32_t>(tuning_node, "stream_decoder_buffer_capacity", compute_default_stream_decoder_buffer_capacity(this->m_known_peers.size(), this->m_reliable_stream_pool_size))),
          m_tls_certificate_path(read_field<std::string>(node, "tls_certificate_path", std::string{})),
          m_tls_private_key_path(read_field<std::string>(node, "tls_private_key_path", std::string{}))
    {
        if (this->m_listen_address.empty())
            throw std::invalid_argument("listen_address must not be empty");
        if (this->m_listen_address != "0.0.0.0")
        {
            struct in_addr address_storage{};
            if (inet_pton(AF_INET, this->m_listen_address.c_str(), &address_storage) <= 0)
                throw std::invalid_argument("listen_address must be a valid IPv4 address (e.g. 0.0.0.0 or 127.0.0.1)");
        }
        if (this->m_known_peers.empty() && !this->m_allow_unknown_peers)
            throw std::invalid_argument("Configuration cannot have empty known_peers when unknown_peers.allowed is false");
        if (this->m_deduplication_cache_size == 0)
            throw std::invalid_argument("deduplication_cache_size must be non-zero");
        if ((this->m_reliable_stream_pool_size < MINIMUM_RELIABLE_STREAM_POOL_SIZE) || (this->m_reliable_stream_pool_size > MAXIMUM_RELIABLE_STREAM_POOL_SIZE))
            throw std::invalid_argument("reliable_stream_pool_size must be between 1 and 64");
        if (this->m_listen_port == 0)
            throw std::invalid_argument("listen_port must be non-zero");
        if (this->m_buffer_size_bytes < MINIMUM_BUFFER_SIZE_BYTES)
            throw std::invalid_argument("buffer_size_bytes must be at least 512 bytes");
        if (this->m_arena_size_bytes < this->m_buffer_size_bytes)
            throw std::invalid_argument("arena_size_bytes must be at least buffer_size_bytes");
        if (this->m_maximum_message_size_bytes == 0)
            throw std::invalid_argument("maximum_message_size_bytes must be non-zero");
        if (this->m_maximum_outbound_queue_depth == 0)
            throw std::invalid_argument("maximum_outbound_queue_depth must be non-zero");
        if (this->m_maximum_orphaned_packets_per_peer == 0)
            throw std::invalid_argument("maximum_orphaned_packets_per_peer must be non-zero");

        if (this->m_maximum_pending_packets_per_peer == 0)
            throw std::invalid_argument("maximum_pending_packets_per_peer must be non-zero");
        if (this->m_maximum_inbound_backpressure_queue_size == 0)
            throw std::invalid_argument("maximum_inbound_backpressure_queue_size must be non-zero");
        if (this->m_unreliable_reassembly_timeout_milliseconds == 0)
            throw std::invalid_argument("unreliable_reassembly_timeout_milliseconds must be non-zero");
        if (this->m_reliable_reassembly_timeout_milliseconds == 0)
            throw std::invalid_argument("reliable_reassembly_timeout_milliseconds must be non-zero");
        if (this->m_unreliable_stagnation_timeout_milliseconds == 0)
            throw std::invalid_argument("unreliable_stagnation_timeout_milliseconds must be non-zero");
        if (this->m_handshake_timeout_seconds == 0)
            throw std::invalid_argument("handshake_timeout_seconds must be non-zero");
        if (this->m_handshake_timeout_seconds > static_cast<uint32_t>(std::numeric_limits<int>::max()))
            throw std::invalid_argument("handshake_timeout_seconds exceeds maximum supported integer bound");
        if (this->m_dropped_message_cache_size == 0)
            throw std::invalid_argument("dropped_message_cache_size must be non-zero");
        if ((this->m_reassembly_inline_chunk_capacity == 0) || (this->m_reassembly_inline_chunk_capacity > core::MESH_CORE_MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY))
            throw std::invalid_argument("reassembly_inline_chunk_capacity must be between 1 and MAXIMUM_INLINE_CHUNK_STORAGE_CAPACITY");
        if (this->m_reassembly_context_pool_capacity == 0)
            throw std::invalid_argument("reassembly_context_pool_capacity must be non-zero");
        if (this->m_message_descriptor_pool_capacity == 0)
            throw std::invalid_argument("message_descriptor_pool_capacity must be non-zero");
        if (this->m_shared_memory_lease_timeout_milliseconds == 0)
            throw std::invalid_argument("shared_memory_lease_timeout_milliseconds must be non-zero");
        if (this->m_reassembly_small_chunk_slot_count == 0)
            throw std::invalid_argument("reassembly_small_chunk_slot_count must be non-zero");
        if (this->m_reassembly_large_chunk_slot_count == 0)
            throw std::invalid_argument("reassembly_large_chunk_slot_count must be non-zero");
        if (this->m_reassembly_preallocated_chunk_capacity > core::MESH_CORE_MAXIMUM_CHUNKS_PER_SEQUENCE)
            throw std::invalid_argument("reassembly_preallocated_chunk_capacity must not exceed MESH_CORE_MAXIMUM_CHUNKS_PER_SEQUENCE");
        if (this->m_stream_decoder_buffer_capacity == 0)
            throw std::invalid_argument("stream_decoder_buffer_capacity must be non-zero");
        if (this->m_tls_certificate_path.empty() != this->m_tls_private_key_path.empty())
            throw std::invalid_argument("Both tls_certificate_path and tls_private_key_path must be specified together");
    }

    Configuration::Configuration(std::filesystem::path const &file_path)
        : Configuration(load_yaml_file(file_path))
    {
    }

    Configuration::~Configuration()
    {
    }

    uint16_t Configuration::listen_port() const noexcept
    {
        return this->m_listen_port;
    }

    std::vector<PeerEndpoint> const &Configuration::known_peers() const noexcept
    {
        return this->m_known_peers;
    }

    bool Configuration::allow_unknown_peers() const noexcept
    {
        return this->m_allow_unknown_peers;
    }

    PeerLimit const &Configuration::unknown_peer_limit() const noexcept
    {
        return this->m_unknown_peer_limit;
    }

    uint64_t Configuration::arena_size_bytes() const noexcept
    {
        return this->m_arena_size_bytes;
    }

    uint32_t Configuration::buffer_size_bytes() const noexcept
    {
        return this->m_buffer_size_bytes;
    }

    uint64_t Configuration::maximum_heap_overflow_bytes() const noexcept
    {
        return this->m_maximum_heap_overflow_bytes;
    }

    uint64_t Configuration::maximum_message_size_bytes() const noexcept
    {
        return this->m_maximum_message_size_bytes;
    }

    uint32_t Configuration::maximum_outbound_queue_depth() const noexcept
    {
        return this->m_maximum_outbound_queue_depth;
    }

    uint32_t Configuration::maximum_orphaned_packets_per_peer() const noexcept
    {
        return this->m_maximum_orphaned_packets_per_peer;
    }

    uint32_t Configuration::maximum_pending_packets_per_peer() const noexcept
    {
        return this->m_maximum_pending_packets_per_peer;
    }

    uint32_t Configuration::maximum_inbound_backpressure_queue_size() const noexcept
    {
        return this->m_maximum_inbound_backpressure_queue_size;
    }

    uint32_t Configuration::unreliable_reassembly_timeout_milliseconds() const noexcept
    {
        return this->m_unreliable_reassembly_timeout_milliseconds;
    }

    uint32_t Configuration::reliable_reassembly_timeout_milliseconds() const noexcept
    {
        return this->m_reliable_reassembly_timeout_milliseconds;
    }

    uint32_t Configuration::unreliable_stagnation_timeout_milliseconds() const noexcept
    {
        return this->m_unreliable_stagnation_timeout_milliseconds;
    }

    uint32_t Configuration::handshake_timeout_seconds() const noexcept
    {
        return this->m_handshake_timeout_seconds;
    }

    bool Configuration::drop_stagnant_unreliable_on_peer_backpressure() const noexcept
    {
        return this->m_drop_stagnant_unreliable_on_peer_backpressure;
    }

    uint32_t Configuration::dropped_message_cache_size() const noexcept
    {
        return this->m_dropped_message_cache_size;
    }

    bool Configuration::prefer_shared_memory() const noexcept
    {
        return this->m_prefer_shared_memory;
    }

    uint32_t Configuration::reassembly_inline_chunk_capacity() const noexcept
    {
        return this->m_reassembly_inline_chunk_capacity;
    }

    uint32_t Configuration::reassembly_context_pool_capacity() const noexcept
    {
        return this->m_reassembly_context_pool_capacity;
    }

    uint32_t Configuration::message_descriptor_pool_capacity() const noexcept
    {
        return this->m_message_descriptor_pool_capacity;
    }

    uint32_t Configuration::shared_memory_lease_timeout_milliseconds() const noexcept
    {
        return this->m_shared_memory_lease_timeout_milliseconds;
    }

    std::string const &Configuration::listen_address() const noexcept
    {
        return this->m_listen_address;
    }

    uint32_t Configuration::deduplication_cache_size() const noexcept
    {
        return this->m_deduplication_cache_size;
    }

    uint32_t Configuration::reliable_stream_pool_size() const noexcept
    {
        return this->m_reliable_stream_pool_size;
    }

    uint32_t Configuration::reassembly_small_chunk_slot_count() const noexcept
    {
        return this->m_reassembly_small_chunk_slot_count;
    }

    uint32_t Configuration::reassembly_large_chunk_slot_count() const noexcept
    {
        return this->m_reassembly_large_chunk_slot_count;
    }

    uint32_t Configuration::reassembly_preallocated_chunk_capacity() const noexcept
    {
        return this->m_reassembly_preallocated_chunk_capacity;
    }

    uint32_t Configuration::stream_decoder_buffer_capacity() const noexcept
    {
        return this->m_stream_decoder_buffer_capacity;
    }

    std::string const &Configuration::tls_certificate_path() const noexcept
    {
        return this->m_tls_certificate_path;
    }

    std::string const &Configuration::tls_private_key_path() const noexcept
    {
        return this->m_tls_private_key_path;
    }
} // namespace sss::communication
