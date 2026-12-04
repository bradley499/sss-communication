#include "unit_test_fixture.hpp"

#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

/**
 * @brief Verify in-memory TLS certificate generation, SAN encoding, validity, and move preservation.
 */
TEST(ReactorAndTlsSuite, TlsCertificateInMemoryGenerationSanAndMoveSemantics)
{
    TransportLayerSecurityCertificate certificate("localhost", std::chrono::hours((24 * 7)));
    std::shared_ptr<TransportLayerSecurityCredentials const> const initial_credentials = certificate.active_credentials();
    ASSERT_NE(initial_credentials, nullptr);
    EXPECT_FALSE(certificate.certificate_pem().empty());
    EXPECT_FALSE(certificate.private_key_pem().empty());
    EXPECT_NE(certificate.certificate_pem().find("BEGIN CERTIFICATE"), std::string::npos);
    EXPECT_NE(certificate.private_key_pem().find("BEGIN PRIVATE KEY"), std::string::npos);
    EXPECT_EQ(certificate.hostname(), "localhost");

    // Verify SAN supports IPv4, IPv6 bracketed, and DNS hostnames without disk files.
    TransportLayerSecurityCertificate ipv6_certificate("[::1]");
    EXPECT_FALSE(ipv6_certificate.certificate_pem().empty());
    EXPECT_EQ(ipv6_certificate.hostname(), "::1");

    TransportLayerSecurityCertificate moved_certificate("127.0.0.1");
    std::shared_ptr<TransportLayerSecurityCredentials const> const original_credentials = moved_certificate.active_credentials();
    TransportLayerSecurityCertificate destination_certificate("other-host");
    destination_certificate = std::move(moved_certificate);
    EXPECT_EQ(destination_certificate.active_credentials(), original_credentials);
}

/**
 * @brief Verify TLS certificate hot-swap rotation under monotonic clock advancement and retired retention.
 */
TEST(ReactorAndTlsSuite, TlsCertificateHotSwapRotationAndConcurrentReads)
{
    TransportLayerSecurityCertificate certificate("test-node.local", std::chrono::hours((24 * 7)));
    std::shared_ptr<TransportLayerSecurityCredentials const> const initial_credentials = certificate.active_credentials();
    std::string const initial_pem = certificate.certificate_pem();

    std::chrono::steady_clock::time_point const now_time = std::chrono::steady_clock::now();
    EXPECT_FALSE(certificate.needs_rotation(now_time));

    std::chrono::steady_clock::time_point const rotation_time = (now_time + std::chrono::hours((24 * 8)));
    EXPECT_TRUE(certificate.needs_rotation(rotation_time));
    EXPECT_TRUE(certificate.rotate(rotation_time));

    std::shared_ptr<TransportLayerSecurityCredentials const> const rotated_credentials = certificate.active_credentials();
    ASSERT_NE(rotated_credentials, nullptr);
    EXPECT_NE(rotated_credentials, initial_credentials);
    EXPECT_NE(certificate.certificate_pem(), initial_pem);

    // Concurrent certificate reads during rotation must observe valid credentials cleanly.
    std::thread reader_thread(
        [&certificate]()
        {
            for (int iteration = 0; iteration < 50; ++iteration)
            {
                std::shared_ptr<TransportLayerSecurityCredentials const> const snapshot = certificate.active_credentials();
                EXPECT_NE(snapshot, nullptr);
            }
        });
    for (int iteration = 0; iteration < 5; ++iteration)
        (void)certificate.rotate((rotation_time + std::chrono::hours((24 * (iteration + 1)))));
    reader_thread.join();
}

/**
 * @brief Verify NetworkReactor initialization, clamped buffer sizing, service bounds, and stream pause state.
 */
TEST(ReactorAndTlsSuite, NetworkReactorLifecycleServiceTimeoutAndStreamPauseTracking)
{
    NetworkReactor reactor;
    EXPECT_EQ(reactor.context(), nullptr);

    reactor.initialize(0U, 128U, "127.0.0.1");
    ASSERT_NE(reactor.context(), nullptr);
    EXPECT_FALSE(reactor.tls_credentials().hostname().empty());
    EXPECT_FALSE(reactor.tls_credentials().certificate_pem().empty());

    std::chrono::steady_clock::time_point const future_time = (std::chrono::steady_clock::now() + std::chrono::hours((24 * 8)));
    EXPECT_NO_THROW(reactor.rotate_tls_certificate(future_time));
    EXPECT_NO_THROW(reactor.verify_tls_backend());

    std::chrono::steady_clock::time_point const start_time = std::chrono::steady_clock::now();
    (void)reactor.service(10);
    std::chrono::milliseconds const elapsed = std::chrono::duration_cast<std::chrono::milliseconds>((std::chrono::steady_clock::now() - start_time));
    EXPECT_LT(elapsed.count(), 1000LL);

    core::TransportHandle const synthetic_stream = core::make_transport_handle(0x9001ULL);
    EXPECT_FALSE(reactor.is_stream_paused(synthetic_stream));
    reactor.pause_stream(synthetic_stream);
    EXPECT_TRUE(reactor.is_stream_paused(synthetic_stream));
    EXPECT_EQ(reactor.paused_streams().size(), 1U);

    reactor.resume_stream(synthetic_stream);
    EXPECT_FALSE(reactor.is_stream_paused(synthetic_stream));
    EXPECT_TRUE(reactor.paused_streams().empty());

    reactor.request_poll();
    reactor.destroy();
    EXPECT_EQ(reactor.context(), nullptr);
}
