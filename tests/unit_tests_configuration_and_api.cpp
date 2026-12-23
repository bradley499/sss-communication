#include "unit_test_fixture.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

/**
 * @brief Verify public Message struct direct field access, zero-copy text helper, and Communication facade overloads.
 */
TEST(ConfigurationAndApiSuite, PublicCommunicationFacadeAndMessageStruct)
{
    std::string const sample_text = "hello_mesh";
    std::shared_ptr<uint8_t[]> buffer(new uint8_t[sample_text.size()]);
    std::memcpy(buffer.get(), sample_text.data(), sample_text.size());

    Message message("status/heartbeat", test_node_identifier, 123456LL, buffer, sample_text.size());
    EXPECT_EQ(message.subject, "status/heartbeat");
    EXPECT_EQ(message.source_node_identifier, test_node_identifier);
    EXPECT_EQ(message.timestamp_milliseconds, 123456LL);
    EXPECT_EQ(message.payload_size, sample_text.size());
    EXPECT_EQ(message.text(), sample_text);

    std::filesystem::path const config_path = create_test_configuration("cfg_api.yaml", 35401);
    Communication facade(config_path);
    EXPECT_FALSE(facade.process(0U));
    EXPECT_FALSE(facade.pop_message().has_value());
    EXPECT_FALSE(facade.broadcast("empty_subject_no_peers", std::string_view("payload")));
    EXPECT_FALSE(facade.broadcast("", std::vector<uint8_t>{0x01U}));
    EXPECT_FALSE(facade.broadcast("valid", nullptr, 4U));
}

/**
 * @brief Verify Configuration YAML validation rules, directory rejection, thresholds, and IPv6 deduplication.
 */
TEST(ConfigurationAndApiSuite, ConfigurationYamlValidationAndPeerDeduplication)
{
    std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
    std::filesystem::create_directories(temporary_directory);
    EXPECT_THROW((void)Configuration(temporary_directory), std::runtime_error);

    YAML::Node base_node = YAML::Load("listen_port: 35402\n"
                                      "listen_address: \"0.0.0.0\"\n"
                                      "known_peers: []\n"
                                      "unknown_peers:\n"
                                      "  allowed: true\n"
                                      "tuning:\n"
                                      "  buffer_size_bytes: 512\n"
                                      "  handshake_timeout_seconds: 5\n"
                                      "unknown_future_section:\n"
                                      "  nested_key: true\n");
    EXPECT_NO_THROW((void)Configuration(base_node));

    YAML::Node bad_buffer = YAML::Load("listen_port: 35403\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntuning:\n  buffer_size_bytes: 256\n");
    EXPECT_THROW((void)Configuration(bad_buffer), std::invalid_argument);

    YAML::Node plural_limits = YAML::Load("listen_port: 35405\n"
                                          "listen_address: \"0.0.0.0\"\n"
                                          "unknown_peers:\n"
                                          "  allowed: true\n"
                                          "known_peers:\n"
                                          "  - hostname: \"127.0.0.1\"\n"
                                          "    port: 35406\n"
                                          "    limits:\n"
                                          "      outgoing:\n"
                                          "        allow: [\"a\"]\n");
    EXPECT_THROW((void)Configuration(plural_limits), std::invalid_argument);

    YAML::Node bad_strict = YAML::Load("listen_port: 35407\n"
                                       "listen_address: \"0.0.0.0\"\n"
                                       "unknown_peers:\n"
                                       "  allowed: true\n"
                                       "known_peers:\n"
                                       "  - hostname: \"127.0.0.1\"\n"
                                       "    port: 35408\n"
                                       "    limit:\n"
                                       "      passing:\n"
                                       "        strict: [1, 2]\n");
    EXPECT_THROW((void)Configuration(bad_strict), std::invalid_argument);

    // Distinct IPv6 literals on identical port are allowed while duplicates are rejected.
    YAML::Node distinct_ipv6 = YAML::Load("listen_port: 35409\n"
                                          "listen_address: \"0.0.0.0\"\n"
                                          "unknown_peers:\n"
                                          "  allowed: true\n"
                                          "known_peers:\n"
                                          "  - hostname: \"::1\"\n"
                                          "    port: 35410\n"
                                          "  - hostname: \"fe80::1\"\n"
                                          "    port: 35410\n");
    EXPECT_NO_THROW((void)Configuration(distinct_ipv6));

    // Reassembly chunk pool, preallocated chunk vector, and stream decoder buffer knobs parse and validate cleanly under tuning.
    YAML::Node tuned_pools = YAML::Load("listen_port: 35411\n"
                                        "listen_address: \"0.0.0.0\"\n"
                                        "known_peers: []\n"
                                        "unknown_peers:\n"
                                        "  allowed: true\n"
                                        "tuning:\n"
                                        "  reassembly_small_chunk_slot_count: 512\n"
                                        "  reassembly_large_chunk_slot_count: 64\n"
                                        "  reassembly_preallocated_chunk_capacity: 128\n"
                                        "  stream_decoder_buffer_capacity: 32\n");
    Configuration const parsed_tuned(tuned_pools);
    EXPECT_EQ(parsed_tuned.reassembly_small_chunk_slot_count(), 512U);
    EXPECT_EQ(parsed_tuned.reassembly_large_chunk_slot_count(), 64U);
    EXPECT_EQ(parsed_tuned.reassembly_preallocated_chunk_capacity(), 128U);
    EXPECT_EQ(parsed_tuned.stream_decoder_buffer_capacity(), 32U);

    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35412\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntuning:\n  reassembly_small_chunk_slot_count: 0\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35413\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntuning:\n  reassembly_large_chunk_slot_count: 0\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35414\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntuning:\n  reassembly_preallocated_chunk_capacity: 65537\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35415\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntuning:\n  stream_decoder_buffer_capacity: 0\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35415\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntuning: 123\n")), std::invalid_argument);

    // Optional TLS file paths validate cleanly.
    EXPECT_TRUE(parsed_tuned.tls_certificate_path().empty());
    EXPECT_TRUE(parsed_tuned.tls_private_key_path().empty());

    YAML::Node custom_tls = YAML::Load("listen_port: 35416\n"
                                       "listen_address: \"0.0.0.0\"\n"
                                       "known_peers: []\n"
                                       "unknown_peers:\n"
                                       "  allowed: true\n"
                                       "tls_certificate_path: \"/tmp/fullchain.pem\"\n"
                                       "tls_private_key_path: \"/tmp/privkey.pem\"\n");
    Configuration const parsed_custom_tls(custom_tls);
    EXPECT_EQ(parsed_custom_tls.tls_certificate_path(), "/tmp/fullchain.pem");
    EXPECT_EQ(parsed_custom_tls.tls_private_key_path(), "/tmp/privkey.pem");

    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35417\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntls_certificate_path: \"/tmp/only_cert.pem\"\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35418\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\ntls_private_key_path: \"/tmp/only_key.pem\"\n")), std::invalid_argument);

    // Required top-level fields must be present and valid.
    EXPECT_THROW((void)Configuration(YAML::Load("listen_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35419\nknown_peers: []\nunknown_peers:\n  allowed: true\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35420\nlisten_address: \"0.0.0.0\"\nunknown_peers:\n  allowed: true\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35421\nlisten_address: \"0.0.0.0\"\nknown_peers: null\nunknown_peers:\n  allowed: true\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35422\nlisten_address: \"0.0.0.0\"\nknown_peers: []\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35423\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  limit:\n    incoming:\n      allow: [\"a\"]\n")), std::invalid_argument);
}

/**
 * @brief Verify PeerEndpoint parsing, SubjectFilter matching, PeerLimit, UUID generation, and address helpers.
 */
TEST(ConfigurationAndApiSuite, PeerEndpointSubjectFilterUuidAndAddressHelpers)
{
    PeerEndpoint const default_endpoint;
    EXPECT_TRUE(default_endpoint.canonical_address().empty());

    PeerEndpoint const ipv6_endpoint("[::1]:9443");
    EXPECT_EQ(ipv6_endpoint.port(), 9443U);
    EXPECT_EQ(ipv6_endpoint.canonical_address(), "[::1]:9443");

    EXPECT_THROW((void)PeerEndpoint("", 9000U), std::invalid_argument);
    EXPECT_THROW((void)PeerEndpoint("127.0.0.1:0"), std::invalid_argument);

    SubjectFilter permissive;
    EXPECT_FALSE(permissive.has_restrictions());
    EXPECT_TRUE(permissive.is_allowed("any/topic"));

    SubjectFilter allow_only({"sensor/temp"}, {});
    EXPECT_TRUE(allow_only.has_restrictions());
    EXPECT_TRUE(allow_only.is_allowed("sensor/temp"));
    EXPECT_FALSE(allow_only.is_allowed("admin/cmd"));
    EXPECT_THROW((void)SubjectFilter({"a"}, {"b"}), std::invalid_argument);

    NodeIdentifier const uuid_one = generate_random_universally_unique_identifier();
    NodeIdentifier const uuid_two = generate_random_universally_unique_identifier();
    EXPECT_NE(uuid_one, uuid_two);
    EXPECT_EQ((uuid_one[6] & 0xF0U), 0x40U);
    EXPECT_EQ((uuid_one[8] & 0xC0U), 0x80U);

    EXPECT_TRUE(sss::utility::is_loopback_address("127.0.0.1"));
    EXPECT_TRUE(sss::utility::is_loopback_address("localhost"));
    EXPECT_TRUE(sss::utility::is_loopback_address("[::1]"));
    EXPECT_FALSE(sss::utility::is_loopback_address("10.0.0.5"));
    EXPECT_EQ(sss::utility::format_peer_address("::1", 8080U), "[::1]:8080");
    EXPECT_EQ(sss::utility::format_peer_address("127.0.0.1", 8080U), "127.0.0.1:8080");
}

/**
 * @brief Verify ScheduledEventManager periodic rescheduling without drift and exception isolation.
 */
TEST(ConfigurationAndApiSuite, ScheduledEventManagerPeriodicExecutionAndExceptionIsolation)
{
    sss::utility::ScheduledEventManager manager;
    EXPECT_TRUE(manager.is_empty());

    int counter_one = 0;
    int counter_two = 0;
    EXPECT_THROW(manager.schedule_periodic(std::chrono::milliseconds(0),
                                           [&counter_one](std::chrono::steady_clock::time_point const &)
                                           {
                                               ++counter_one;
                                           }),
                 std::invalid_argument);
    EXPECT_TRUE(manager.is_empty());

    manager.schedule_periodic(std::chrono::milliseconds(100),
                              [](std::chrono::steady_clock::time_point const &)
                              {
                                  throw std::runtime_error("isolated failure");
                              });
    manager.schedule_periodic(std::chrono::milliseconds(100),
                              [&counter_two](std::chrono::steady_clock::time_point const &)
                              {
                                  ++counter_two;
                              });
    EXPECT_EQ(manager.size(), 2U);

    std::chrono::steady_clock::time_point const future_time = (std::chrono::steady_clock::now() + std::chrono::milliseconds(250));
    EXPECT_THROW((void)manager.dispatch_due_events(future_time), std::runtime_error);
    EXPECT_EQ(counter_two, 1);

    manager.clear();
    EXPECT_TRUE(manager.is_empty());
}

/**
 * @brief Verify default, custom, and invalid unknown_peers configuration parsing and validation.
 */
TEST(ConfigurationAndApiSuite, UnknownPeersConfigurationParsingAndValidation)
{
    YAML::Node const permissive_yaml = YAML::Load("listen_port: 35210\n"
                                                  "listen_address: \"0.0.0.0\"\n"
                                                  "known_peers: []\n"
                                                  "unknown_peers:\n"
                                                  "  allowed: true\n");
    Configuration const permissive_configuration(permissive_yaml);
    EXPECT_TRUE(permissive_configuration.allow_unknown_peers());
    EXPECT_FALSE(permissive_configuration.unknown_peer_limit().incoming.has_restrictions());
    EXPECT_FALSE(permissive_configuration.unknown_peer_limit().passing.has_restrictions());
    EXPECT_FALSE(permissive_configuration.unknown_peer_limit().outgoing.has_restrictions());

    YAML::Node const restricted_yaml = YAML::Load("communication:\n"
                                                  "  listen_port: 35211\n"
                                                  "  listen_address: \"0.0.0.0\"\n"
                                                  "  known_peers:\n"
                                                  "    - hostname: \"127.0.0.1\"\n"
                                                  "      port: 35213\n"
                                                  "  unknown_peers:\n"
                                                  "    allowed: false\n"
                                                  "    limit:\n"
                                                  "      incoming:\n"
                                                  "        allow:\n"
                                                  "          - \"telemetry/public\"\n"
                                                  "      passing:\n"
                                                  "        strict: true\n"
                                                  "        disallow:\n"
                                                  "          - \"internal/secret\"\n"
                                                  "      outgoing:\n"
                                                  "        allow:\n"
                                                  "          - \"control/status\"\n");
    Configuration const restricted_configuration(restricted_yaml);
    EXPECT_FALSE(restricted_configuration.allow_unknown_peers());
    EXPECT_TRUE(restricted_configuration.unknown_peer_limit().incoming.is_allowed("telemetry/public"));
    EXPECT_FALSE(restricted_configuration.unknown_peer_limit().incoming.is_allowed("telemetry/private"));
    EXPECT_TRUE(restricted_configuration.unknown_peer_limit().passing.is_strict());
    EXPECT_FALSE(restricted_configuration.unknown_peer_limit().passing.is_allowed("internal/secret"));
    EXPECT_TRUE(restricted_configuration.unknown_peer_limit().passing.is_allowed("public/event"));
    EXPECT_TRUE(restricted_configuration.unknown_peer_limit().outgoing.is_allowed("control/status"));
    EXPECT_FALSE(restricted_configuration.unknown_peer_limit().outgoing.is_allowed("control/other"));

    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers: 123\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  bogus: true\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: [1, 2]\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: not_a_bool\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\n  limit:\n    incoming:\n      allow: [\"a\"]\n      disallow: [\"b\"]\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35214\nlisten_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: false\n")), std::invalid_argument);
}

/**
 * @brief Verify regex SubjectFilter matching, joined literal-and-regex behavior, UTF-8 support, and YAML validation.
 */
TEST(ConfigurationAndApiSuite, SubjectFilterRegexMatchingAndValidation)
{
    SubjectFilter const allow_filter(std::vector<SubjectFilterRule>{{"^telemetry/node-[0-9]+$", true}, {"exact.dot+literal[0]", false}, {"/foo/bar/", false}, {"^(?i)alert/.*$", true}, {"^emoji/[🔥🚀]$", true}}, std::vector<SubjectFilterRule>{});
    EXPECT_TRUE(allow_filter.has_restrictions());
    EXPECT_TRUE(allow_filter.is_allowed("telemetry/node-42"));
    EXPECT_FALSE(allow_filter.is_allowed("telemetry/node-x"));
    EXPECT_FALSE(allow_filter.is_allowed("prefix/telemetry/node-42"));
    EXPECT_TRUE(allow_filter.is_allowed("exact.dot+literal[0]"));
    EXPECT_FALSE(allow_filter.is_allowed("exactXdot+literal0"));
    EXPECT_TRUE(allow_filter.is_allowed("/foo/bar/"));
    EXPECT_FALSE(allow_filter.is_allowed("foo/bar"));
    EXPECT_TRUE(allow_filter.is_allowed("ALERT/high"));
    EXPECT_TRUE(allow_filter.is_allowed("alert/low"));
    EXPECT_TRUE(allow_filter.is_allowed("emoji/🔥"));
    EXPECT_TRUE(allow_filter.is_allowed("emoji/🚀"));
    EXPECT_FALSE(allow_filter.is_allowed("emoji/🔥🚀"));
    EXPECT_FALSE(allow_filter.is_allowed("other/topic"));
    EXPECT_FALSE(allow_filter.is_allowed(""));

    SubjectFilter const implicit_anchor_filter(std::vector<SubjectFilterRule>{{"sensor/[0-9]+", true}}, std::vector<SubjectFilterRule>{});
    EXPECT_TRUE(implicit_anchor_filter.is_allowed("sensor/42"));
    EXPECT_FALSE(implicit_anchor_filter.is_allowed("prefix/sensor/42"));
    EXPECT_FALSE(implicit_anchor_filter.is_allowed("sensor/42/suffix"));
    EXPECT_FALSE(implicit_anchor_filter.is_allowed("sensor/42\n"));

    SubjectFilter const disallow_filter(std::vector<SubjectFilterRule>{}, std::vector<SubjectFilterRule>{{"^internal/.*$", true}, {"secret.key", false}, {"alerts/🔥", false}});
    EXPECT_FALSE(disallow_filter.is_allowed("internal/health"));
    EXPECT_FALSE(disallow_filter.is_allowed("secret.key"));
    EXPECT_FALSE(disallow_filter.is_allowed("alerts/🔥"));
    EXPECT_TRUE(disallow_filter.is_allowed("secretXkey"));
    EXPECT_TRUE(disallow_filter.is_allowed("public/telemetry"));

    EXPECT_THROW((void)SubjectFilter({""}, {}), std::invalid_argument);
    EXPECT_THROW((void)SubjectFilter({}, {""}), std::invalid_argument);
    EXPECT_THROW((void)SubjectFilter(std::vector<SubjectFilterRule>{{"", false}}, std::vector<SubjectFilterRule>{}), std::invalid_argument);
    EXPECT_THROW((void)SubjectFilter(std::vector<SubjectFilterRule>{{"", true}}, std::vector<SubjectFilterRule>{}), std::invalid_argument);
    EXPECT_THROW((void)SubjectFilter(std::vector<SubjectFilterRule>{{"[unclosed", true}}, std::vector<SubjectFilterRule>{}), std::invalid_argument);
    EXPECT_THROW((void)SubjectFilter(std::vector<SubjectFilterRule>{{"(unclosed", true}}, std::vector<SubjectFilterRule>{}), std::invalid_argument);
    EXPECT_THROW((void)SubjectFilter(std::vector<SubjectFilterRule>{{"foo)(bar", true}}, std::vector<SubjectFilterRule>{}), std::invalid_argument);

    SubjectFilter const literal_only_allow({"a.b+c", "/foo/bar/", "a.b+c", "zeta/topic"}, {});
    EXPECT_TRUE(literal_only_allow.is_allowed("a.b+c"));
    EXPECT_TRUE(literal_only_allow.is_allowed("/foo/bar/"));
    EXPECT_TRUE(literal_only_allow.is_allowed("zeta/topic"));
    EXPECT_FALSE(literal_only_allow.is_allowed("aXb+c"));
    EXPECT_FALSE(literal_only_allow.is_allowed("foo/bar"));

    SubjectFilter const literal_only_disallow({}, {"a.b+c", "/foo/bar/", "a.b+c"});
    EXPECT_FALSE(literal_only_disallow.is_allowed("a.b+c"));
    EXPECT_FALSE(literal_only_disallow.is_allowed("/foo/bar/"));
    EXPECT_TRUE(literal_only_disallow.is_allowed("aXb+c"));

    SubjectFilter const extended_comment_filter(std::vector<SubjectFilterRule>{{"(?x) ^sensor/ [0-9]+ $ # sensor comment", true}, {"^cmd/ok$", true}}, std::vector<SubjectFilterRule>{});
    EXPECT_TRUE(extended_comment_filter.is_allowed("sensor/42"));
    EXPECT_TRUE(extended_comment_filter.is_allowed("cmd/ok"));
    EXPECT_FALSE(extended_comment_filter.is_allowed("sensor/42\n"));
    EXPECT_FALSE(extended_comment_filter.is_allowed("sensor/abc"));

    SubjectFilter const branch_reset_filter(std::vector<SubjectFilterRule>{{"^([a-z]+)-\\1$", true}, {"^([0-9]+)-\\1$", true}, {"^(?<tag>[A-Z]+)-\\k<tag>$", true}, {"^(?<tag>[0-9]{3})_\\k<tag>$", true}}, std::vector<SubjectFilterRule>{});
    EXPECT_TRUE(branch_reset_filter.is_allowed("ab-ab"));
    EXPECT_TRUE(branch_reset_filter.is_allowed("42-42"));
    EXPECT_TRUE(branch_reset_filter.is_allowed("SYS-SYS"));
    EXPECT_TRUE(branch_reset_filter.is_allowed("123_123"));
    EXPECT_FALSE(branch_reset_filter.is_allowed("ab-cd"));
    EXPECT_FALSE(branch_reset_filter.is_allowed("42-99"));

    SubjectFilter const allow_redos(std::vector<SubjectFilterRule>{{"^(a+)+$", true}}, std::vector<SubjectFilterRule>{});
    SubjectFilter const disallow_redos(std::vector<SubjectFilterRule>{}, std::vector<SubjectFilterRule>{{"^(a+)+$", true}});
    std::string const hostile_subject = "aaaaaaaaaaaaaaaaaaaaaaaaaaaa!";
    EXPECT_TRUE(allow_redos.is_allowed("aaa"));
    EXPECT_FALSE(allow_redos.is_allowed("bbb"));
    EXPECT_FALSE(allow_redos.is_allowed(hostile_subject));
    EXPECT_FALSE(disallow_redos.is_allowed("aaa"));
    EXPECT_TRUE(disallow_redos.is_allowed("bbb"));
    EXPECT_FALSE(disallow_redos.is_allowed(hostile_subject));

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35219\n"
                                                "  listen_address: \"0.0.0.0\"\n"
                                                "  unknown_peers:\n"
                                                "    allowed: true\n"
                                                "  known_peers:\n"
                                                "    - hostname: \"127.0.0.1\"\n"
                                                "      port: 35220\n"
                                                "      limit:\n"
                                                "        incoming:\n"
                                                "          allow:\n"
                                                "            - \"\"\n")),
                 std::invalid_argument);

    YAML::Node const valid_yaml = YAML::Load("communication:\n"
                                             "  listen_port: 35220\n"
                                             "  listen_address: \"0.0.0.0\"\n"
                                             "  known_peers:\n"
                                             "    - hostname: \"127.0.0.1\"\n"
                                             "      port: 35221\n"
                                             "      limit:\n"
                                             "        incoming:\n"
                                             "          allow:\n"
                                             "            - regex: \"^sensor/[0-9]+$\"\n"
                                             "            - \"/exact/slashes/\"\n"
                                             "  unknown_peers:\n"
                                             "    allowed: true\n"
                                             "    limit:\n"
                                             "      passing:\n"
                                             "        strict: true\n"
                                             "        disallow:\n"
                                             "          - regex: \"^private/.*$\"\n");
    Configuration const valid_configuration(valid_yaml);
    ASSERT_EQ(valid_configuration.known_peers().size(), 1U);
    EXPECT_TRUE(valid_configuration.known_peers()[0U].limit().incoming.is_allowed("sensor/7"));
    EXPECT_TRUE(valid_configuration.known_peers()[0U].limit().incoming.is_allowed("/exact/slashes/"));
    EXPECT_FALSE(valid_configuration.known_peers()[0U].limit().incoming.is_allowed("exact/slashes"));
    EXPECT_FALSE(valid_configuration.known_peers()[0U].limit().incoming.is_allowed("sensor/seven"));
    EXPECT_FALSE(valid_configuration.unknown_peer_limit().passing.is_allowed("private/item"));
    EXPECT_TRUE(valid_configuration.unknown_peer_limit().passing.is_allowed("public/item"));

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35222\n"
                                                "  listen_address: \"0.0.0.0\"\n"
                                                "  unknown_peers:\n"
                                                "    allowed: true\n"
                                                "  known_peers:\n"
                                                "    - hostname: \"127.0.0.1\"\n"
                                                "      port: 35223\n"
                                                "      limit:\n"
                                                "        outgoing:\n"
                                                "          allow:\n"
                                                "            - regex: \"[unclosed\"\n")),
                 std::invalid_argument);

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35224\n"
                                                "  listen_address: \"0.0.0.0\"\n"
                                                "  known_peers: []\n"
                                                "  unknown_peers:\n"
                                                "    allowed: true\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        disallow:\n"
                                                "          - regex: \"\"\n")),
                 std::invalid_argument);

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35225\n"
                                                "  listen_address: \"0.0.0.0\"\n"
                                                "  known_peers: []\n"
                                                "  unknown_peers:\n"
                                                "    allowed: true\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        allow:\n"
                                                "          - bogus: \"x\"\n")),
                 std::invalid_argument);

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35226\n"
                                                "  listen_address: \"0.0.0.0\"\n"
                                                "  known_peers: []\n"
                                                "  unknown_peers:\n"
                                                "    allowed: true\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        allow:\n"
                                                "          - regex: [1, 2]\n")),
                 std::invalid_argument);

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35227\n"
                                                "  listen_address: \"0.0.0.0\"\n"
                                                "  known_peers: []\n"
                                                "  unknown_peers:\n"
                                                "    allowed: true\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        allow:\n"
                                                "          - regex: \"^a$\"\n"
                                                "            extra: true\n")),
                 std::invalid_argument);
}

/**
 * @brief Verify omitted tuning parameters scale safely from core configuration values while honoring explicit overrides.
 */
TEST(ConfigurationAndApiSuite, ConfigurationSmartOmittedDefaultsAndExplicitOverrides)
{
    std::string const required_prefix = "listen_address: \"0.0.0.0\"\nknown_peers: []\nunknown_peers:\n  allowed: true\n";

    Configuration const baseline_configuration(YAML::Load(("listen_port: 35430\n" + required_prefix)));
    EXPECT_EQ(baseline_configuration.maximum_pending_packets_per_peer(), 1024U);
    EXPECT_EQ(baseline_configuration.unreliable_stagnation_timeout_milliseconds(), 100U);
    EXPECT_EQ(baseline_configuration.message_descriptor_pool_capacity(), 4096U);
    EXPECT_EQ(baseline_configuration.stream_decoder_buffer_capacity(), 64U);
    EXPECT_EQ(baseline_configuration.reassembly_small_chunk_slot_count(), 4096U);
    EXPECT_EQ(baseline_configuration.reassembly_large_chunk_slot_count(), 128U);

    // Flat top-level tuning keys outside tuning: are ignored and do not override tuning defaults.
    Configuration const flat_ignored_configuration(YAML::Load(("listen_port: 35429\n" + required_prefix + "buffer_size_bytes: 1024\narena_size_bytes: 1048576\nhandshake_timeout_seconds: 99\n")));
    EXPECT_EQ(flat_ignored_configuration.buffer_size_bytes(), 65536U);
    EXPECT_EQ(flat_ignored_configuration.arena_size_bytes(), (64ULL * 1024ULL * 1024ULL));
    EXPECT_EQ(flat_ignored_configuration.handshake_timeout_seconds(), 10U);

    // 1. maximum_pending_packets_per_peer scales to 2x maximum message chunks when omitted, and honors explicit values.
    Configuration const large_message_derived(YAML::Load(("listen_port: 35431\n" + required_prefix + "tuning:\n  maximum_message_size_bytes: 134217728\n")));
    EXPECT_EQ(large_message_derived.maximum_pending_packets_per_peer(), 4096U);

    Configuration const large_message_explicit(YAML::Load(("listen_port: 35432\n" + required_prefix + "tuning:\n  maximum_message_size_bytes: 134217728\n  maximum_pending_packets_per_peer: 512\n")));
    EXPECT_EQ(large_message_explicit.maximum_pending_packets_per_peer(), 512U);

    // 2. unreliable_stagnation_timeout_milliseconds scales to 2x unreliable_reassembly_timeout_milliseconds when omitted.
    Configuration const wan_timeout_derived(YAML::Load(("listen_port: 35433\n" + required_prefix + "tuning:\n  unreliable_reassembly_timeout_milliseconds: 250\n")));
    EXPECT_EQ(wan_timeout_derived.unreliable_stagnation_timeout_milliseconds(), 500U);

    Configuration const wan_timeout_explicit(YAML::Load(("listen_port: 35434\n" + required_prefix + "tuning:\n  unreliable_reassembly_timeout_milliseconds: 250\n  unreliable_stagnation_timeout_milliseconds: 120\n")));
    EXPECT_EQ(wan_timeout_explicit.unreliable_stagnation_timeout_milliseconds(), 120U);

    // 3. message_descriptor_pool_capacity scales up to cover large arenas when omitted.
    Configuration const large_arena_derived(YAML::Load(("listen_port: 35435\n" + required_prefix + "tuning:\n  arena_size_bytes: 536870912\n")));
    EXPECT_EQ(large_arena_derived.message_descriptor_pool_capacity(), 8192U);

    Configuration const large_arena_explicit(YAML::Load(("listen_port: 35436\n" + required_prefix + "tuning:\n  arena_size_bytes: 536870912\n  message_descriptor_pool_capacity: 2048\n")));
    EXPECT_EQ(large_arena_explicit.message_descriptor_pool_capacity(), 2048U);

    // 4. stream_decoder_buffer_capacity scales with known_peers * (reliable_stream_pool_size + 1) when omitted.
    std::string twenty_peers_yaml = "listen_port: 35437\nlisten_address: \"0.0.0.0\"\nunknown_peers:\n  allowed: true\nknown_peers:\n";
    for (uint16_t peer_index = 0U; peer_index < 20U; ++peer_index)
        twenty_peers_yaml += ("  - \"127.0.0.1:" + std::to_string((36000U + peer_index)) + "\"\n");

    Configuration const many_peers_derived(YAML::Load((twenty_peers_yaml + "tuning:\n  reliable_stream_pool_size: 4\n")));
    EXPECT_EQ(many_peers_derived.stream_decoder_buffer_capacity(), 100U);

    Configuration const many_peers_explicit(YAML::Load((twenty_peers_yaml + "tuning:\n  reliable_stream_pool_size: 4\n  stream_decoder_buffer_capacity: 48\n")));
    EXPECT_EQ(many_peers_explicit.stream_decoder_buffer_capacity(), 48U);

    // 5. Small arenas retain safe fixed reassembly small/large chunk slot defaults when omitted while honoring explicit values.
    Configuration const small_arena_derived(YAML::Load(("listen_port: 35438\n" + required_prefix + "tuning:\n  arena_size_bytes: 1048576\n  buffer_size_bytes: 600000\n")));
    EXPECT_EQ(small_arena_derived.reassembly_small_chunk_slot_count(), 4096U);
    EXPECT_EQ(small_arena_derived.reassembly_large_chunk_slot_count(), 128U);

    Configuration const small_arena_explicit(YAML::Load(("listen_port: 35439\n" + required_prefix + "tuning:\n  arena_size_bytes: 1048576\n  buffer_size_bytes: 600000\n  reassembly_small_chunk_slot_count: 1500\n  reassembly_large_chunk_slot_count: 16\n")));
    EXPECT_EQ(small_arena_explicit.reassembly_small_chunk_slot_count(), 1500U);
    EXPECT_EQ(small_arena_explicit.reassembly_large_chunk_slot_count(), 16U);

    // Zero buffer_size_bytes still fails validation cleanly without division by zero during omitted-default computation.
    EXPECT_THROW((void)Configuration(YAML::Load(("listen_port: 35440\n" + required_prefix + "tuning:\n  buffer_size_bytes: 0\n"))), std::invalid_argument);
}

/**
 * @brief Verify Communication::process accepts std::chrono durations alongside uint32_t milliseconds.
 */
TEST(ConfigurationAndApiSuite, ProcessSupportsChronoDurationOverloads)
{
    std::filesystem::path const configuration_path = create_test_configuration("process_chrono_overloads.yaml", 35441U, 4U, 65536U, 4U, 64U);

    {
        Communication communication(configuration_path);
        EXPECT_FALSE(communication.process());
        EXPECT_FALSE(communication.process(0U));
        EXPECT_FALSE(communication.process(std::chrono::milliseconds(0)));
        EXPECT_FALSE(communication.process(std::chrono::seconds(0)));
        EXPECT_FALSE(communication.process(std::chrono::milliseconds(-50)));
        EXPECT_FALSE(communication.process(std::chrono::duration<double>(-1.0)));
        EXPECT_FALSE(communication.process(std::chrono::microseconds(500)));
        EXPECT_FALSE(communication.process(std::chrono::nanoseconds(1)));
        EXPECT_FALSE(communication.process(std::chrono::milliseconds(5)));
        EXPECT_FALSE(communication.process(std::chrono::duration<double>(0.005)));
    }

    std::filesystem::remove(configuration_path);
}
