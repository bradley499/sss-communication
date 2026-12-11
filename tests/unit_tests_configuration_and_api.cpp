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
                                      "buffer_size_bytes: 512\n"
                                      "handshake_timeout_seconds: 5\n"
                                      "ingress_saturation_drop_threshold: 0.80\n"
                                      "flow_control_resume_threshold: 0.70\n"
                                      "unknown_future_section:\n"
                                      "  nested_key: true\n");
    EXPECT_NO_THROW((void)Configuration(base_node));

    YAML::Node bad_buffer = YAML::Load("listen_port: 35403\nbuffer_size_bytes: 256\n");
    EXPECT_THROW((void)Configuration(bad_buffer), std::invalid_argument);

    YAML::Node bad_hysteresis = YAML::Load("listen_port: 35404\n"
                                           "ingress_saturation_drop_threshold: 0.50\n"
                                           "flow_control_resume_threshold: 0.60\n");
    EXPECT_THROW((void)Configuration(bad_hysteresis), std::invalid_argument);

    YAML::Node plural_limits = YAML::Load("listen_port: 35405\n"
                                          "known_peers:\n"
                                          "  - hostname: \"127.0.0.1\"\n"
                                          "    port: 35406\n"
                                          "    limits:\n"
                                          "      outgoing:\n"
                                          "        allow: [\"a\"]\n");
    EXPECT_THROW((void)Configuration(plural_limits), std::invalid_argument);

    YAML::Node bad_strict = YAML::Load("listen_port: 35407\n"
                                       "known_peers:\n"
                                       "  - hostname: \"127.0.0.1\"\n"
                                       "    port: 35408\n"
                                       "    limit:\n"
                                       "      passing:\n"
                                       "        strict: [1, 2]\n");
    EXPECT_THROW((void)Configuration(bad_strict), std::invalid_argument);

    // Distinct IPv6 literals on identical port are allowed while duplicates are rejected.
    YAML::Node distinct_ipv6 = YAML::Load("listen_port: 35409\n"
                                          "known_peers:\n"
                                          "  - hostname: \"::1\"\n"
                                          "    port: 35410\n"
                                          "  - hostname: \"fe80::1\"\n"
                                          "    port: 35410\n");
    EXPECT_NO_THROW((void)Configuration(distinct_ipv6));

    // Reassembly chunk pool, preallocated chunk vector, and stream decoder buffer knobs parse and validate cleanly.
    YAML::Node tuned_pools = YAML::Load("listen_port: 35411\n"
                                        "reassembly_small_chunk_slot_count: 512\n"
                                        "reassembly_large_chunk_slot_count: 64\n"
                                        "reassembly_preallocated_chunk_capacity: 128\n"
                                        "stream_decoder_buffer_capacity: 32\n");
    Configuration const parsed_tuned(tuned_pools);
    EXPECT_EQ(parsed_tuned.reassembly_small_chunk_slot_count(), 512U);
    EXPECT_EQ(parsed_tuned.reassembly_large_chunk_slot_count(), 64U);
    EXPECT_EQ(parsed_tuned.reassembly_preallocated_chunk_capacity(), 128U);
    EXPECT_EQ(parsed_tuned.stream_decoder_buffer_capacity(), 32U);

    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35412\nreassembly_small_chunk_slot_count: 0\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35413\nreassembly_large_chunk_slot_count: 0\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35414\nreassembly_preallocated_chunk_capacity: 65537\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35415\nstream_decoder_buffer_capacity: 0\n")), std::invalid_argument);

    // Optional TLS file paths and HTTP certificate-hash endpoint properties validate cleanly.
    EXPECT_TRUE(parsed_tuned.tls_certificate_path().empty());
    EXPECT_TRUE(parsed_tuned.tls_private_key_path().empty());
    EXPECT_EQ(parsed_tuned.certificate_hash_http_port(), 0U);
    EXPECT_EQ(parsed_tuned.certificate_hash_http_address(), "127.0.0.1");
    EXPECT_EQ(parsed_tuned.certificate_hash_http_cors_origin(), "*");

    YAML::Node custom_tls = YAML::Load("listen_port: 35416\n"
                                       "tls_certificate_path: \"/tmp/fullchain.pem\"\n"
                                       "tls_private_key_path: \"/tmp/privkey.pem\"\n"
                                       "certificate_hash_http_port: 8080\n"
                                       "certificate_hash_http_address: \"0.0.0.0\"\n"
                                       "certificate_hash_http_cors_origin: \"https://app.example.com\"\n");
    Configuration const parsed_custom_tls(custom_tls);
    EXPECT_EQ(parsed_custom_tls.tls_certificate_path(), "/tmp/fullchain.pem");
    EXPECT_EQ(parsed_custom_tls.tls_private_key_path(), "/tmp/privkey.pem");
    EXPECT_EQ(parsed_custom_tls.certificate_hash_http_port(), 8080U);
    EXPECT_EQ(parsed_custom_tls.certificate_hash_http_address(), "0.0.0.0");
    EXPECT_EQ(parsed_custom_tls.certificate_hash_http_cors_origin(), "https://app.example.com");

    Configuration const disabled_cors(YAML::Load("listen_port: 35421\ncertificate_hash_http_cors_origin: \"\"\n"));
    EXPECT_TRUE(disabled_cors.certificate_hash_http_cors_origin().empty());

    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35417\ntls_certificate_path: \"/tmp/only_cert.pem\"\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35418\ntls_private_key_path: \"/tmp/only_key.pem\"\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35419\ncertificate_hash_http_address: \"\"\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35420\ncertificate_hash_http_address: \"not-an-ip\"\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35422\ncertificate_hash_http_cors_origin: \"https://bad\\r\\norigin\"\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35423\ncertificate_hash_http_cors_origin: \"https://bad\\norigin\"\n")), std::invalid_argument);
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
    YAML::Node const default_yaml = YAML::Load("listen_port: 35210\n");
    Configuration const default_configuration(default_yaml);
    EXPECT_TRUE(default_configuration.allow_unknown_peers());
    EXPECT_FALSE(default_configuration.unknown_peer_limit().incoming.has_restrictions());
    EXPECT_FALSE(default_configuration.unknown_peer_limit().passing.has_restrictions());
    EXPECT_FALSE(default_configuration.unknown_peer_limit().outgoing.has_restrictions());

    YAML::Node const restricted_yaml = YAML::Load("communication:\n"
                                                  "  listen_port: 35211\n"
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

    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nunknown_peers: 123\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nunknown_peers:\n  bogus: true\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nunknown_peers:\n  allowed: [1, 2]\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nunknown_peers:\n  allowed: not_a_bool\n")), std::invalid_argument);
    EXPECT_THROW((void)Configuration(YAML::Load("listen_port: 35212\nunknown_peers:\n  limit:\n    incoming:\n      allow: [\"a\"]\n      disallow: [\"b\"]\n")), std::invalid_argument);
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
                                                "  unknown_peers:\n"
                                                "    allowed: true\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        disallow:\n"
                                                "          - regex: \"\"\n")),
                 std::invalid_argument);

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35225\n"
                                                "  unknown_peers:\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        allow:\n"
                                                "          - bogus: \"x\"\n")),
                 std::invalid_argument);

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35226\n"
                                                "  unknown_peers:\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        allow:\n"
                                                "          - regex: [1, 2]\n")),
                 std::invalid_argument);

    EXPECT_THROW((void)Configuration(YAML::Load("communication:\n"
                                                "  listen_port: 35227\n"
                                                "  unknown_peers:\n"
                                                "    limit:\n"
                                                "      incoming:\n"
                                                "        allow:\n"
                                                "          - regex: \"^a$\"\n"
                                                "            extra: true\n")),
                 std::invalid_argument);
}
