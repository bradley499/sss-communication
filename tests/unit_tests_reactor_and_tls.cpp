#include "unit_test_fixture.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <openssl/asn1.h>
#include <openssl/bio.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/nid.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace
{
    /**
     * @brief Parse a PEM-encoded X.509 certificate and compute its validity duration in seconds.
     * @param certificate_pem PEM-encoded X.509 certificate string.
     * @returns Signed duration in seconds between notBefore and notAfter, or zero on parse failure.
     */
    [[nodiscard]] int64_t compute_certificate_validity_span_seconds(std::string const &certificate_pem) noexcept
    {
        BIO *const bio = BIO_new_mem_buf(certificate_pem.data(), static_cast<int>(certificate_pem.size()));
        if (bio == nullptr)
            return 0;

        X509 *const parsed_certificate = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
        BIO_free(bio);
        if (parsed_certificate == nullptr)
            return 0;

        int difference_days = 0;
        int difference_seconds = 0;
        int const diff_status = ASN1_TIME_diff(&difference_days, &difference_seconds, X509_get0_notBefore(parsed_certificate), X509_get0_notAfter(parsed_certificate));
        X509_free(parsed_certificate);
        if (diff_status == 0)
            return 0;

        return ((static_cast<int64_t>(difference_days) * 86400LL) + static_cast<int64_t>(difference_seconds));
    }

    /**
     * @brief Generate an ECDSA P-256 EVP_PKEY for certificate tests.
     * @returns Owning smart pointer to EVP_PKEY.
     */
    [[nodiscard]] std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> generate_test_ec_key()
    {
        EC_KEY *const elliptic_curve_key = EC_KEY_new_by_curve_name(NID_X9_62_prime256v1);
        if ((elliptic_curve_key == nullptr) || (EC_KEY_generate_key(elliptic_curve_key) != 1))
        {
            if (elliptic_curve_key != nullptr)
                EC_KEY_free(elliptic_curve_key);
            throw std::runtime_error("Failed to generate EC test key");
        }

        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key_handle(EVP_PKEY_new(), &EVP_PKEY_free);
        if (!key_handle || (EVP_PKEY_assign_EC_KEY(key_handle.get(), elliptic_curve_key) != 1))
        {
            EC_KEY_free(elliptic_curve_key);
            throw std::runtime_error("Failed to wrap EC test key");
        }
        return key_handle;
    }

    /**
     * @brief Create a signed X.509 certificate for CA or leaf testing.
     * @param subject_common_name Common name assigned to subject.
     * @param issuer_certificate Signing issuer certificate, or nullptr for self-signed root CA.
     * @param issuer_key Private key signing the certificate.
     * @param subject_key Public key stored in the certificate.
     * @param not_before_offset_seconds Start offset from current epoch seconds.
     * @param not_after_offset_seconds End offset from current epoch seconds.
     * @returns Owning smart pointer to signed X509 certificate.
     */
    [[nodiscard]] std::unique_ptr<X509, decltype(&X509_free)> create_signed_test_certificate(char const *const subject_common_name, X509 *const issuer_certificate, EVP_PKEY *const issuer_key, EVP_PKEY *const subject_key, long const not_before_offset_seconds, long const not_after_offset_seconds)
    {
        std::unique_ptr<X509, decltype(&X509_free)> certificate(X509_new(), &X509_free);
        if (!certificate)
            throw std::runtime_error("Failed to allocate test X509");

        X509_set_version(certificate.get(), 2);
        ASN1_INTEGER_set(X509_get_serialNumber(certificate.get()), ((issuer_certificate == nullptr) ? 1 : 2));
        X509_gmtime_adj(X509_get_notBefore(certificate.get()), not_before_offset_seconds);
        X509_gmtime_adj(X509_get_notAfter(certificate.get()), not_after_offset_seconds);
        X509_set_pubkey(certificate.get(), subject_key);

        X509_NAME *const subject_name = X509_get_subject_name(certificate.get());
        X509_NAME_add_entry_by_txt(subject_name, "CN", MBSTRING_ASC, reinterpret_cast<unsigned char const *>(subject_common_name), -1, -1, 0);
        X509_set_issuer_name(certificate.get(), ((issuer_certificate != nullptr) ? X509_get_subject_name(issuer_certificate) : subject_name));

        if (X509_sign(certificate.get(), issuer_key, EVP_sha256()) == 0)
            throw std::runtime_error("Failed to sign test certificate");

        return certificate;
    }

    /**
     * @brief Serialize an X509 certificate to PEM text.
     * @param certificate Parsed X509 pointer.
     * @returns PEM string.
     */
    [[nodiscard]] std::string encode_certificate_to_pem(X509 *const certificate)
    {
        std::unique_ptr<BIO, decltype(&BIO_free)> bio(BIO_new(BIO_s_mem()), &BIO_free);
        if (!bio || (PEM_write_bio_X509(bio.get(), certificate) != 1))
            throw std::runtime_error("Failed to encode test certificate to PEM");

        BUF_MEM *memory_pointer = nullptr;
        BIO_get_mem_ptr(bio.get(), &memory_pointer);
        return std::string(memory_pointer->data, memory_pointer->length);
    }

    /**
     * @brief Serialize an EVP_PKEY private key to PEM text.
     * @param private_key Parsed EVP_PKEY pointer.
     * @returns PEM string.
     */
    [[nodiscard]] std::string encode_private_key_to_pem(EVP_PKEY *const private_key)
    {
        std::unique_ptr<BIO, decltype(&BIO_free)> bio(BIO_new(BIO_s_mem()), &BIO_free);
        if (!bio || (PEM_write_bio_PrivateKey(bio.get(), private_key, nullptr, nullptr, 0, nullptr, nullptr) != 1))
            throw std::runtime_error("Failed to encode test private key to PEM");

        BUF_MEM *memory_pointer = nullptr;
        BIO_get_mem_ptr(bio.get(), &memory_pointer);
        return std::string(memory_pointer->data, memory_pointer->length);
    }

    /**
     * @brief Write text content directly to a file path on disk.
     * @param file_path Target output file path.
     * @param contents Raw contents to write.
     */
    void write_text_file(std::filesystem::path const &file_path, std::string const &contents)
    {
        std::ofstream output_stream(file_path, std::ios::binary | std::ios::trunc);
        output_stream.write(contents.data(), static_cast<std::streamsize>(contents.size()));
        output_stream.flush();
    }

    /**
     * @brief Compute expected Base64 representation for a 32-byte SHA-256 certificate hash.
     * @param hash_bytes 32-byte SHA-256 array.
     * @returns Base64 string.
     */
    [[nodiscard]] std::string encode_hash_base64(CertificateSha256Hash const &hash_bytes)
    {
        static char const *const base64_alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        std::string encoded;
        for (std::size_t byte_index = 0U; byte_index < hash_bytes.size(); byte_index += 3U)
        {
            uint32_t const octet_zero = static_cast<uint32_t>(hash_bytes[byte_index]);
            uint32_t const octet_one = (((byte_index + 1U) < hash_bytes.size()) ? static_cast<uint32_t>(hash_bytes[(byte_index + 1U)]) : 0U);
            uint32_t const octet_two = (((byte_index + 2U) < hash_bytes.size()) ? static_cast<uint32_t>(hash_bytes[(byte_index + 2U)]) : 0U);
            uint32_t const packed_triple = ((octet_zero << 16U) | (octet_one << 8U) | octet_two);

            encoded.push_back(base64_alphabet[((packed_triple >> 18U) & 0x3FU)]);
            encoded.push_back(base64_alphabet[((packed_triple >> 12U) & 0x3FU)]);
            encoded.push_back((((byte_index + 1U) < hash_bytes.size()) ? base64_alphabet[((packed_triple >> 6U) & 0x3FU)] : '='));
            encoded.push_back((((byte_index + 2U) < hash_bytes.size()) ? base64_alphabet[(packed_triple & 0x3FU)] : '='));
        }
        return encoded;
    }

    /**
     * @brief Reserve a locally available loopback TCP port and release the probe socket cleanly.
     * @returns Unused TCP port number on 127.0.0.1.
     */
    [[nodiscard]] uint16_t allocate_free_loopback_tcp_port()
    {
        int const probe_socket = ::socket(AF_INET, SOCK_STREAM, 0);
        if (probe_socket < 0)
            throw std::runtime_error("Failed to create probe TCP socket");

        struct sockaddr_in bind_address{};
        bind_address.sin_family = AF_INET;
        bind_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        bind_address.sin_port = 0;
        if (::bind(probe_socket, reinterpret_cast<struct sockaddr *>(&bind_address), sizeof(bind_address)) != 0)
        {
            ::close(probe_socket);
            throw std::runtime_error("Failed to bind ephemeral loopback port");
        }

        socklen_t address_length = sizeof(bind_address);
        if (::getsockname(probe_socket, reinterpret_cast<struct sockaddr *>(&bind_address), &address_length) != 0)
        {
            ::close(probe_socket);
            throw std::runtime_error("Failed to query ephemeral loopback port");
        }
        uint16_t const port = ntohs(bind_address.sin_port);
        ::close(probe_socket);
        return port;
    }

    /**
     * @brief Reserve a locally available loopback UDP port and release the probe socket cleanly.
     * @returns Unused UDP port number on 127.0.0.1.
     */
    [[nodiscard]] uint16_t allocate_free_loopback_udp_port()
    {
        int const probe_socket = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (probe_socket < 0)
            throw std::runtime_error("Failed to create probe UDP socket");

        struct sockaddr_in bind_address{};
        bind_address.sin_family = AF_INET;
        bind_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        bind_address.sin_port = 0;
        if (::bind(probe_socket, reinterpret_cast<struct sockaddr *>(&bind_address), sizeof(bind_address)) != 0)
        {
            ::close(probe_socket);
            throw std::runtime_error("Failed to bind ephemeral loopback UDP port");
        }

        socklen_t address_length = sizeof(bind_address);
        if (::getsockname(probe_socket, reinterpret_cast<struct sockaddr *>(&bind_address), &address_length) != 0)
        {
            ::close(probe_socket);
            throw std::runtime_error("Failed to query ephemeral loopback UDP port");
        }
        uint16_t const port = ntohs(bind_address.sin_port);
        ::close(probe_socket);
        return port;
    }

    /**
     * @brief Open a non-blocking loopback TCP socket connected toward port.
     * @param port Bound TCP port on 127.0.0.1.
     * @returns Connected client socket descriptor, or -1 on error.
     */
    [[nodiscard]] int open_loopback_tcp_socket(uint16_t const port)
    {
        int const client_socket = ::socket(AF_INET, SOCK_STREAM, 0);
        if (client_socket < 0)
            return -1;

        int const flags = ::fcntl(client_socket, F_GETFL, 0);
        ::fcntl(client_socket, F_SETFL, (flags | O_NONBLOCK));

        struct sockaddr_in server_address{};
        server_address.sin_family = AF_INET;
        server_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        server_address.sin_port = htons(port);
        (void)::connect(client_socket, reinterpret_cast<struct sockaddr *>(&server_address), sizeof(server_address));
        return client_socket;
    }

    /**
     * @brief Execute a plain HTTP request against NetworkReactor while pumping its single-threaded loop.
     * @param reactor Active NetworkReactor hosting the HTTP endpoint.
     * @param port Bound TCP port on 127.0.0.1.
     * @param request Raw HTTP request bytes.
     * @returns Complete HTTP response payload read from socket.
     */
    [[nodiscard]] std::string exchange_http_request(NetworkReactor &reactor, uint16_t const port, std::string_view const request)
    {
        int const client_socket = ::socket(AF_INET, SOCK_STREAM, 0);
        if (client_socket < 0)
            return {};

        int const flags = ::fcntl(client_socket, F_GETFL, 0);
        ::fcntl(client_socket, F_SETFL, (flags | O_NONBLOCK));

        struct sockaddr_in server_address{};
        server_address.sin_family = AF_INET;
        server_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        server_address.sin_port = htons(port);
        (void)::connect(client_socket, reinterpret_cast<struct sockaddr *>(&server_address), sizeof(server_address));

        std::size_t bytes_sent = 0U;
        std::string response;
        auto const deadline = (std::chrono::steady_clock::now() + std::chrono::seconds(3));
        while (std::chrono::steady_clock::now() < deadline)
        {
            (void)reactor.service(5);

            if (bytes_sent < request.size())
            {
                ssize_t const written = ::send(client_socket, (request.data() + bytes_sent), (request.size() - bytes_sent), MSG_NOSIGNAL);
                if (written > 0)
                    bytes_sent += static_cast<std::size_t>(written);
            }

            char read_buffer[2048];
            ssize_t const read_result = ::recv(client_socket, read_buffer, sizeof(read_buffer), 0);
            if (read_result > 0)
                response.append(read_buffer, static_cast<std::size_t>(read_result));
            else if (read_result == 0)
                break;

            std::size_t const header_end = response.find("\r\n\r\n");
            if (header_end != std::string::npos)
            {
                if ((response.rfind("HTTP/1.1 204", 0U) == 0U) || (response.rfind("HTTP/1.1 404", 0U) == 0U) || (response.rfind("HTTP/1.1 405", 0U) == 0U))
                    break;

                std::size_t const body_offset = (header_end + 4U);
                if ((response.find("}]", body_offset) != std::string::npos) || (response.find("</html>", body_offset) != std::string::npos))
                    break;
            }
        }

        ::close(client_socket);
        return response;
    }
} // namespace

/**
 * @brief Verify in-memory TLS certificate generation, SAN encoding, 14-day validity bound, and move preservation.
 */
TEST(ReactorAndTlsSuite, TlsCertificateInMemoryGenerationSanAndMoveSemantics)
{
    TransportLayerSecurityCertificate certificate("localhost");
    std::shared_ptr<TransportLayerSecurityCredentials const> const initial_credentials = certificate.active_credentials();
    ASSERT_NE(initial_credentials, nullptr);
    EXPECT_FALSE(certificate.certificate_pem().empty());
    EXPECT_FALSE(certificate.private_key_pem().empty());
    EXPECT_NE(certificate.certificate_pem().find("BEGIN CERTIFICATE"), std::string::npos);
    EXPECT_NE(certificate.private_key_pem().find("BEGIN PRIVATE KEY"), std::string::npos);
    EXPECT_EQ(certificate.hostname(), "localhost");

    int64_t constexpr fourteen_days_seconds = (14LL * 86400LL);
    EXPECT_EQ(certificate.validity_duration(), std::chrono::hours((24 * 14)));
    EXPECT_EQ(certificate.rotation_interval(), std::chrono::hours((24 * 7)));
    int64_t const x509_span_seconds = compute_certificate_validity_span_seconds(certificate.certificate_pem());
    EXPECT_EQ(x509_span_seconds, fourteen_days_seconds);
    EXPECT_LE(x509_span_seconds, fourteen_days_seconds);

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
 * @brief Verify TLS certificate rotates more frequently than its 14-day X.509 validity and swaps safely under concurrent reads.
 */
TEST(ReactorAndTlsSuite, TlsCertificateHotSwapRotationAndConcurrentReads)
{
    TransportLayerSecurityCertificate certificate("test-node.local", std::chrono::hours((24 * 14)));
    std::shared_ptr<TransportLayerSecurityCredentials const> const initial_credentials = certificate.active_credentials();
    std::string const initial_pem = certificate.certificate_pem();

    std::chrono::steady_clock::time_point const now_time = std::chrono::steady_clock::now();
    EXPECT_FALSE(certificate.needs_rotation(now_time));
    EXPECT_FALSE(certificate.needs_rotation((now_time + std::chrono::hours((24 * 6)))));

    std::chrono::steady_clock::time_point const rotation_time = (now_time + std::chrono::hours((24 * 7)));
    EXPECT_TRUE(certificate.needs_rotation(rotation_time));
    EXPECT_TRUE(certificate.rotate(rotation_time));

    std::shared_ptr<TransportLayerSecurityCredentials const> const rotated_credentials = certificate.active_credentials();
    ASSERT_NE(rotated_credentials, nullptr);
    EXPECT_NE(rotated_credentials, initial_credentials);
    EXPECT_NE(certificate.certificate_pem(), initial_pem);
    EXPECT_LE(compute_certificate_validity_span_seconds(certificate.certificate_pem()), (14LL * 86400LL));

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

/**
 * @brief Verify file-backed CA-signed certificate chains, strict validation errors, and disk hot-reload.
 */
TEST(ReactorAndTlsSuite, TlsCertificateFileBackedCaChainValidationAndHotReload)
{
    std::filesystem::path const temp_directory = (std::filesystem::temp_directory_path() / "sss_tls_ca_test");
    std::filesystem::remove_all(temp_directory);
    std::filesystem::create_directories(temp_directory);

    auto const root_key = generate_test_ec_key();
    auto const root_certificate = create_signed_test_certificate("Test Root CA", nullptr, root_key.get(), root_key.get(), -3600L, (86400L * 365L));

    auto const leaf_key_one = generate_test_ec_key();
    auto const leaf_certificate_one = create_signed_test_certificate("mesh.example.local", root_certificate.get(), root_key.get(), leaf_key_one.get(), -3600L, (86400L * 90L));

    std::filesystem::path const certificate_path = (temp_directory / "fullchain.pem");
    std::filesystem::path const private_key_path = (temp_directory / "privkey.pem");
    write_text_file(certificate_path, (encode_certificate_to_pem(leaf_certificate_one.get()) + encode_certificate_to_pem(root_certificate.get())));
    write_text_file(private_key_path, encode_private_key_to_pem(leaf_key_one.get()));

    TransportLayerSecurityCertificate file_backed_tls(certificate_path, private_key_path);
    EXPECT_FALSE(file_backed_tls.is_self_signed());
    EXPECT_EQ(file_backed_tls.certificate_path(), certificate_path);
    EXPECT_EQ(file_backed_tls.private_key_path(), private_key_path);
    std::vector<CertificateSha256Hash> const initial_hashes = file_backed_tls.active_certificate_hashes();
    ASSERT_EQ(initial_hashes.size(), 1U);

    // Reactor boots cleanly with external fullchain CA certificate and key.
    NetworkReactor file_backed_reactor(certificate_path, private_key_path);
    EXPECT_NO_THROW(file_backed_reactor.initialize(0U, 128U, "127.0.0.1"));
    EXPECT_FALSE(file_backed_reactor.tls_credentials().is_self_signed());
    file_backed_reactor.destroy();

    // Missing files, malformed PEM, mismatched key, expired leaf, and broken intermediate block all throw.
    EXPECT_THROW((void)TransportLayerSecurityCertificate((temp_directory / "missing.pem"), private_key_path), std::runtime_error);

    std::filesystem::path const bad_pem_path = (temp_directory / "bad.pem");
    write_text_file(bad_pem_path, "not a pem certificate");
    EXPECT_THROW((void)TransportLayerSecurityCertificate(bad_pem_path, private_key_path), std::runtime_error);

    auto const wrong_key = generate_test_ec_key();
    std::filesystem::path const wrong_key_path = (temp_directory / "wrong_key.pem");
    write_text_file(wrong_key_path, encode_private_key_to_pem(wrong_key.get()));
    EXPECT_THROW((void)TransportLayerSecurityCertificate(certificate_path, wrong_key_path), std::runtime_error);

    auto const expired_leaf = create_signed_test_certificate("expired.example.local", root_certificate.get(), root_key.get(), leaf_key_one.get(), -7200L, -3600L);
    std::filesystem::path const expired_path = (temp_directory / "expired.pem");
    write_text_file(expired_path, encode_certificate_to_pem(expired_leaf.get()));
    EXPECT_THROW((void)TransportLayerSecurityCertificate(expired_path, private_key_path), std::runtime_error);

    std::filesystem::path const bad_chain_path = (temp_directory / "bad_chain.pem");
    write_text_file(bad_chain_path, (encode_certificate_to_pem(leaf_certificate_one.get()) + "-----BEGIN CERTIFICATE-----\nINVALID_BASE64@@@\n-----END CERTIFICATE-----\n"));
    EXPECT_THROW((void)TransportLayerSecurityCertificate(bad_chain_path, private_key_path), std::runtime_error);

    // Disk hot-reload picks up renewed certificates safely and preserves active cert if renewal write is invalid.
    auto const leaf_key_two = generate_test_ec_key();
    auto const leaf_certificate_two = create_signed_test_certificate("mesh.example.local", root_certificate.get(), root_key.get(), leaf_key_two.get(), -3600L, (86400L * 90L));

    EXPECT_FALSE(file_backed_tls.needs_rotation(std::chrono::steady_clock::now()));
    write_text_file(certificate_path, "partial invalid cert");
    std::filesystem::last_write_time(certificate_path, (std::filesystem::last_write_time(certificate_path) + std::chrono::seconds(5)));
    EXPECT_TRUE(file_backed_tls.needs_rotation(std::chrono::steady_clock::now()));
    EXPECT_FALSE(file_backed_tls.rotate(std::chrono::steady_clock::now()));
    EXPECT_EQ(file_backed_tls.active_certificate_hashes(), initial_hashes);

    write_text_file(certificate_path, (encode_certificate_to_pem(leaf_certificate_two.get()) + encode_certificate_to_pem(root_certificate.get())));
    write_text_file(private_key_path, encode_private_key_to_pem(leaf_key_two.get()));
    std::filesystem::last_write_time(certificate_path, (std::filesystem::last_write_time(certificate_path) + std::chrono::seconds(10)));
    std::filesystem::last_write_time(private_key_path, (std::filesystem::last_write_time(private_key_path) + std::chrono::seconds(10)));
    EXPECT_TRUE(file_backed_tls.needs_rotation(std::chrono::steady_clock::now()));
    EXPECT_TRUE(file_backed_tls.rotate(std::chrono::steady_clock::now()));
    EXPECT_FALSE(file_backed_tls.needs_rotation(std::chrono::steady_clock::now()));
    std::vector<CertificateSha256Hash> const reloaded_hashes = file_backed_tls.active_certificate_hashes();
    ASSERT_EQ(reloaded_hashes.size(), 1U);
    EXPECT_NE(reloaded_hashes[0], initial_hashes[0]);

    // Same-mtime atomic rename() replacement must still be detected by POSIX stat() inode/ctime metadata.
    auto const original_certificate_mtime = std::filesystem::last_write_time(certificate_path);
    auto const leaf_key_three = generate_test_ec_key();
    auto const leaf_certificate_three = create_signed_test_certificate("mesh.example.local", root_certificate.get(), root_key.get(), leaf_key_three.get(), -3600L, (86400L * 90L));
    std::filesystem::path const staged_certificate_path = (temp_directory / "fullchain.staged.pem");
    std::filesystem::path const staged_private_key_path = (temp_directory / "privkey.staged.pem");
    write_text_file(staged_certificate_path, (encode_certificate_to_pem(leaf_certificate_three.get()) + encode_certificate_to_pem(root_certificate.get())));
    write_text_file(staged_private_key_path, encode_private_key_to_pem(leaf_key_three.get()));
    std::filesystem::last_write_time(staged_certificate_path, original_certificate_mtime);
    std::filesystem::rename(staged_certificate_path, certificate_path);
    std::filesystem::rename(staged_private_key_path, private_key_path);
    EXPECT_EQ(std::filesystem::last_write_time(certificate_path), original_certificate_mtime);
    EXPECT_TRUE(file_backed_tls.needs_rotation(std::chrono::steady_clock::now()));
    EXPECT_TRUE(file_backed_tls.rotate(std::chrono::steady_clock::now()));
    EXPECT_FALSE(file_backed_tls.is_expired());
    EXPECT_TRUE(file_backed_tls.is_expired((std::time(nullptr) + (86400L * 91L))));

    std::filesystem::remove_all(temp_directory);
}

/**
 * @brief Verify NetworkReactor and CommunicationManager fail closed and shut down without throwing when a CA-signed certificate expires.
 */
TEST(ReactorAndTlsSuite, NetworkReactorAndCommunicationManagerShutDownWithoutThrowingOnExpiredCaCertificate)
{
    std::filesystem::path const temp_directory = (std::filesystem::temp_directory_path() / "sss_tls_ca_expiry_test");
    std::filesystem::remove_all(temp_directory);
    std::filesystem::create_directories(temp_directory);

    auto const root_key = generate_test_ec_key();
    auto const root_certificate = create_signed_test_certificate("Test Root CA", nullptr, root_key.get(), root_key.get(), -3600L, (86400L * 365L));
    auto const short_lived_key = generate_test_ec_key();
    auto const short_lived_certificate = create_signed_test_certificate("expiring.example.local", root_certificate.get(), root_key.get(), short_lived_key.get(), -60L, 2L);

    std::filesystem::path const certificate_path = (temp_directory / "fullchain.pem");
    std::filesystem::path const private_key_path = (temp_directory / "privkey.pem");
    write_text_file(certificate_path, (encode_certificate_to_pem(short_lived_certificate.get()) + encode_certificate_to_pem(root_certificate.get())));
    write_text_file(private_key_path, encode_private_key_to_pem(short_lived_key.get()));

    NetworkReactor reactor(certificate_path, private_key_path);
    reactor.initialize(0U, 128U, "127.0.0.1");
    ASSERT_NE(reactor.context(), nullptr);
    EXPECT_TRUE(reactor.rotate_tls_certificate_if_needed(std::chrono::steady_clock::now()));

    uint16_t const udp_port = allocate_free_loopback_udp_port();
    YAML::Node manager_yaml = YAML::Load("listen_port: " + std::to_string(udp_port) +
                                         "\n"
                                         "listen_address: \"127.0.0.1\"\n"
                                         "prefer_shared_memory: false\n"
                                         "tls_certificate_path: \"" +
                                         certificate_path.string() +
                                         "\"\n"
                                         "tls_private_key_path: \"" +
                                         private_key_path.string() + "\"\n");
    CommunicationManager manager{Configuration(manager_yaml)};

    // Wait past the 2-second certificate notAfter timestamp without renewing disk files.
    std::this_thread::sleep_for(std::chrono::seconds(3));

    bool reactor_operational = true;
    EXPECT_NO_THROW(reactor_operational = reactor.rotate_tls_certificate_if_needed(std::chrono::steady_clock::now()));
    EXPECT_FALSE(reactor_operational);
    EXPECT_EQ(reactor.context(), nullptr);

    CommunicationTestAccess::advance_simulated_clock(manager, std::chrono::seconds(61));
    bool manager_staged_message = true;
    EXPECT_NO_THROW(manager_staged_message = manager.process(0U));
    EXPECT_FALSE(manager_staged_message);
    EXPECT_FALSE(manager.broadcast("after/expiry", std::string_view("payload"), ReliabilityMode::RELIABLE));
    EXPECT_FALSE(manager.process(0U));

    std::filesystem::remove_all(temp_directory);
}

/**
 * @brief Verify opt-in libwebsockets HTTP /certificate-hashes endpoint serves JSON hashes, CORS headers, and 404/405 guards.
 */
TEST(ReactorAndTlsSuite, NetworkReactorCertificateHashHttpEndpoint)
{
    uint16_t const http_port = allocate_free_loopback_tcp_port();
    NetworkReactor reactor;
    reactor.initialize(0U, 128U, "127.0.0.1", http_port, "127.0.0.1");

    std::vector<CertificateSha256Hash> const hashes = reactor.tls_credentials().active_certificate_hashes();
    ASSERT_FALSE(hashes.empty());
    std::string const expected_hash_base64 = encode_hash_base64(hashes[0]);

    std::string const get_response = exchange_http_request(reactor, http_port, "GET /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    EXPECT_NE(get_response.find("HTTP/1.1 200"), std::string::npos);
    EXPECT_NE(get_response.find("application/json"), std::string::npos);
    EXPECT_NE(get_response.find("Access-Control-Allow-Origin: *"), std::string::npos);
    EXPECT_NE(get_response.find("Access-Control-Allow-Private-Network: true"), std::string::npos);
    EXPECT_NE(get_response.find("\"self_signed\":true"), std::string::npos);
    EXPECT_NE(get_response.find(expected_hash_base64), std::string::npos);

    std::string const not_found_response = exchange_http_request(reactor, http_port, "GET /unknown HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    EXPECT_NE(not_found_response.find("HTTP/1.1 404"), std::string::npos);

    std::string const method_not_allowed_response = exchange_http_request(reactor, http_port, "POST /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    EXPECT_NE(method_not_allowed_response.find("HTTP/1.1 405"), std::string::npos);

    std::string const options_response = exchange_http_request(reactor, http_port, "OPTIONS /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    EXPECT_NE(options_response.find("HTTP/1.1 204"), std::string::npos);
    EXPECT_NE(options_response.find("Access-Control-Allow-Origin: *"), std::string::npos);

    reactor.destroy();
}

/**
 * @brief Verify CORS origin customization/disablement, CR/LF validation, and concurrent connection capping on the HTTP endpoint.
 */
TEST(ReactorAndTlsSuite, NetworkReactorCertificateHashHttpCorsAndConnectionCap)
{
    uint16_t const rejected_port = allocate_free_loopback_tcp_port();
    NetworkReactor rejected_reactor;
    EXPECT_THROW(rejected_reactor.initialize(0U, 128U, "127.0.0.1", rejected_port, "127.0.0.1", "https://bad\r\norigin"), std::invalid_argument);
    rejected_reactor.destroy();

    uint16_t const custom_cors_port = allocate_free_loopback_tcp_port();
    NetworkReactor custom_cors_reactor;
    custom_cors_reactor.initialize(0U, 128U, "127.0.0.1", custom_cors_port, "127.0.0.1", "https://dashboard.example.com");

    std::string const custom_get = exchange_http_request(custom_cors_reactor, custom_cors_port, "GET /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    EXPECT_NE(custom_get.find("HTTP/1.1 200"), std::string::npos);
    EXPECT_NE(custom_get.find("Access-Control-Allow-Origin: https://dashboard.example.com"), std::string::npos);
    EXPECT_EQ(custom_get.find("Access-Control-Allow-Origin: *"), std::string::npos);

    std::string const custom_options = exchange_http_request(custom_cors_reactor, custom_cors_port, "OPTIONS /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    EXPECT_NE(custom_options.find("HTTP/1.1 204"), std::string::npos);
    EXPECT_NE(custom_options.find("Access-Control-Allow-Origin: https://dashboard.example.com"), std::string::npos);
    custom_cors_reactor.destroy();

    uint16_t const disabled_cors_port = allocate_free_loopback_tcp_port();
    NetworkReactor disabled_cors_reactor;
    disabled_cors_reactor.initialize(0U, 128U, "127.0.0.1", disabled_cors_port, "127.0.0.1", "");

    std::string const no_cors_get = exchange_http_request(disabled_cors_reactor, disabled_cors_port, "GET /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    EXPECT_NE(no_cors_get.find("HTTP/1.1 200"), std::string::npos);
    EXPECT_EQ(no_cors_get.find("Access-Control-Allow-Origin:"), std::string::npos);
    EXPECT_EQ(no_cors_get.find("Access-Control-Allow-Private-Network:"), std::string::npos);

    std::string const no_cors_options = exchange_http_request(disabled_cors_reactor, disabled_cors_port, "OPTIONS /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    EXPECT_NE(no_cors_options.find("HTTP/1.1 204"), std::string::npos);
    EXPECT_EQ(no_cors_options.find("Access-Control-Allow-Origin:"), std::string::npos);
    EXPECT_EQ(no_cors_options.find("Access-Control-Allow-Private-Network:"), std::string::npos);

    // Hold 16 idle concurrent TCP sockets open to trigger the per-vhost concurrency limit on the 17th connection.
    std::vector<int> idle_sockets;
    idle_sockets.reserve(16U);
    for (std::size_t socket_index = 0U; socket_index < 16U; ++socket_index)
    {
        int const idle_socket = open_loopback_tcp_socket(disabled_cors_port);
        ASSERT_GE(idle_socket, 0);
        idle_sockets.push_back(idle_socket);
        for (int service_pass = 0; service_pass < 5; ++service_pass)
            (void)disabled_cors_reactor.service(5);
    }

    int const seventeenth_socket = open_loopback_tcp_socket(disabled_cors_port);
    ASSERT_GE(seventeenth_socket, 0);
    std::string const seventeenth_request = "GET /certificate-hashes HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    std::string seventeenth_response;
    bool seventeenth_closed_or_errored = false;
    auto const reject_deadline = (std::chrono::steady_clock::now() + std::chrono::milliseconds(500));
    while (std::chrono::steady_clock::now() < reject_deadline)
    {
        (void)disabled_cors_reactor.service(5);
        (void)::send(seventeenth_socket, seventeenth_request.data(), seventeenth_request.size(), MSG_NOSIGNAL);

        char read_buffer[256];
        ssize_t const read_result = ::recv(seventeenth_socket, read_buffer, sizeof(read_buffer), 0);
        if (read_result > 0)
        {
            seventeenth_response.append(read_buffer, static_cast<std::size_t>(read_result));
        }
        else if ((read_result == 0) || ((errno != EAGAIN) && (errno != EWOULDBLOCK) && (errno != EINPROGRESS)))
        {
            seventeenth_closed_or_errored = true;
            break;
        }
    }
    ::close(seventeenth_socket);
    EXPECT_TRUE(seventeenth_closed_or_errored);
    EXPECT_EQ(seventeenth_response.find("HTTP/1.1 200"), std::string::npos);

    for (int const idle_socket : idle_sockets)
        ::close(idle_socket);
    for (int drain_pass = 0; drain_pass < 10; ++drain_pass)
        (void)disabled_cors_reactor.service(5);

    std::string const recovered_get = exchange_http_request(disabled_cors_reactor, disabled_cors_port, seventeenth_request);
    EXPECT_NE(recovered_get.find("HTTP/1.1 200"), std::string::npos);

    disabled_cors_reactor.destroy();
}
