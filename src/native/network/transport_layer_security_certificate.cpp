#include "network/transport_layer_security_certificate.hpp"

#include <openssl/bio.h>
#include <openssl/bn.h>
#include <openssl/ec.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/nid.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <algorithm>
#include <cstring>
#include <ctime>
#include <fstream>
#include <iterator>
#include <set>
#include <stdexcept>
#include <utility>

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netinet/in.h>
#include <sys/stat.h>
#include <unistd.h>

namespace sss::communication
{
    namespace
    {
        /**
         * @brief Stack buffer byte size for hostname detection.
         */
        constexpr std::size_t SYSTEM_HOSTNAME_BUFFER_SIZE = 256;

        /**
         * @brief X.509 version number for version 3 certificates (0-indexed: value 2).
         */
        constexpr long X509_VERSION_THREE = 2;

        /**
         * @brief Initial serial number for generated in-memory certificates.
         */
        constexpr long X509_SERIAL_NUMBER = 1;

        /**
         * @brief Clock skew tolerance subtracted from notBefore timestamp in seconds (1 hour).
         */
        constexpr long X509_CLOCK_SKEW_TOLERANCE_SECONDS = 3600;

        /**
         * @brief Background interval between certificate lifetime evaluation passes (1 hour).
         */
        constexpr std::chrono::hours CERTIFICATE_CHECK_INTERVAL(1);

        /**
         * @brief Default lifetime validity duration for self-signed X.509 certificates (14 days = 336 hours).
         */
        constexpr std::chrono::hours DEFAULT_CERTIFICATE_VALIDITY((24 * 14));

        /**
         * @brief Default server rotation cadence for self-signed certificates (7 days = 168 hours).
         */
        constexpr std::chrono::hours DEFAULT_CERTIFICATE_ROTATION_INTERVAL((24 * 7));

        /**
         * @brief Default background polling interval for file-backed certificate changes (60 seconds).
         */
        constexpr std::chrono::seconds DEFAULT_FILE_POLL_INTERVAL(60);

        /**
         * @brief Minimum permitted background polling interval for file-backed certificate changes (10 milliseconds).
         */
        constexpr std::chrono::milliseconds MINIMUM_FILE_POLL_INTERVAL(10);

        /**
         * @brief Maximum count of retired TLS credential pairs retained to prevent dangling references.
         */
        constexpr std::size_t MAXIMUM_RETIRED_CREDENTIALS = 32;

        /**
         * @brief Resolve effective server rotation interval bounded cleanly within certificate lifetime.
         * @param validity_duration Total X.509 certificate lifetime duration.
         * @param requested_rotation_interval Caller-requested rotation interval, or zero for half of validity_duration.
         * @returns Clamped positive rotation interval not exceeding validity_duration.
         */
        [[nodiscard]] std::chrono::seconds resolve_rotation_interval(std::chrono::seconds const validity_duration, std::chrono::seconds const requested_rotation_interval) noexcept
        {
            std::chrono::seconds const bounded_validity = std::max(std::chrono::seconds(2), validity_duration);
            if (requested_rotation_interval <= std::chrono::seconds(0))
                return std::max(std::chrono::seconds(1), (bounded_validity / 2));

            return std::clamp(requested_rotation_interval, std::chrono::seconds(1), bounded_validity);
        }

        /**
         * @brief Read an entire file into a string strictly checking readability and regular file status.
         * @param file_path Path to file on disk.
         * @param label Human-readable credential label for error messages.
         * @returns Raw file contents string.
         * @throws std::runtime_error If file does not exist, is unreadable, or is empty.
         */
        [[nodiscard]] std::string read_pem_file_contents(std::filesystem::path const &file_path, char const *const label)
        {
            std::error_code error_code;
            if (!std::filesystem::exists(file_path, error_code) || !std::filesystem::is_regular_file(file_path, error_code))
                throw std::runtime_error(std::string(label) + " file does not exist or is not a regular file: " + file_path.string());

            std::ifstream input_stream(file_path, std::ios::binary);
            if (!input_stream.is_open())
                throw std::runtime_error(std::string("Failed to open ") + label + " file: " + file_path.string());

            std::string contents((std::istreambuf_iterator<char>(input_stream)), std::istreambuf_iterator<char>());
            if (input_stream.bad() || contents.empty())
                throw std::runtime_error(std::string(label) + " file is unreadable or empty: " + file_path.string());

            return contents;
        }

        /**
         * @brief Compute the SHA-256 fingerprint of a DER-encoded X.509 certificate.
         * @param certificate Parsed X.509 certificate pointer.
         * @returns 32-byte SHA-256 fingerprint array.
         * @throws std::runtime_error If certificate is null or OpenSSL digest calculation fails.
         */
        [[nodiscard]] CertificateSha256Hash compute_x509_sha256(X509 const *const certificate)
        {
            CertificateSha256Hash digest{};
            unsigned int digest_length = 0U;
            if ((certificate == nullptr) || (X509_digest(certificate, EVP_sha256(), digest.data(), &digest_length) != 1) || (digest_length != digest.size()))
                throw std::runtime_error("Failed to compute X.509 SHA-256 certificate digest");

            return digest;
        }

        /**
         * @brief Strip optional RFC 3986 square brackets from address string.
         * @param address Input hostname or IP address.
         * @returns Unbracketed address string.
         */
        std::string strip_brackets(std::string const &address)
        {
            if ((address.size() >= 2) && (address.front() == '[') && (address.back() == ']'))
                return address.substr(1, (address.size() - 2));
            return address;
        }

        /**
         * @brief Query POSIX stat identity fields for a certificate or key path, following symbolic links.
         * @param file_path Filesystem path to inspect.
         * @returns Populated CertificateFileIdentity with is_valid set when stat succeeds.
         */
        [[nodiscard]] CertificateFileIdentity read_certificate_file_identity(std::filesystem::path const &file_path) noexcept
        {
            CertificateFileIdentity identity;
            struct stat file_status{};
            if (::stat(file_path.c_str(), &file_status) != 0)
                return identity;

            identity.device_identifier = static_cast<uint64_t>(file_status.st_dev);
            identity.inode_number = static_cast<uint64_t>(file_status.st_ino);
            identity.file_size_bytes = static_cast<int64_t>(file_status.st_size);
            identity.modification_seconds = static_cast<int64_t>(file_status.st_mtim.tv_sec);
            identity.modification_nanoseconds = static_cast<int64_t>(file_status.st_mtim.tv_nsec);
            identity.status_change_seconds = static_cast<int64_t>(file_status.st_ctim.tv_sec);
            identity.status_change_nanoseconds = static_cast<int64_t>(file_status.st_ctim.tv_nsec);
            identity.is_valid = true;
            return identity;
        }

        /**
         * @brief Compare two CertificateFileIdentity snapshots for full field equality.
         * @param left First file identity snapshot.
         * @param right Second file identity snapshot.
         * @returns True if all identity fields match, false otherwise.
         */
        [[nodiscard]] bool file_identities_equal(CertificateFileIdentity const &left, CertificateFileIdentity const &right) noexcept
        {
            return ((left.is_valid == right.is_valid) && (left.device_identifier == right.device_identifier) && (left.inode_number == right.inode_number) && (left.file_size_bytes == right.file_size_bytes) && (left.modification_seconds == right.modification_seconds) && (left.modification_nanoseconds == right.modification_nanoseconds) && (left.status_change_seconds == right.status_change_seconds) && (left.status_change_nanoseconds == right.status_change_nanoseconds));
        }

        /**
         * @brief Compare the PEM certificate and private key content of two credential snapshots.
         * @param left First credential snapshot.
         * @param right Second credential snapshot.
         * @returns True when both certificate and private key PEM contents match exactly.
         */
        [[nodiscard]] bool credentials_content_equal(TransportLayerSecurityCredentials const &left, TransportLayerSecurityCredentials const &right) noexcept
        {
            return ((left.certificate_pem == right.certificate_pem) && (left.private_key_pem == right.private_key_pem));
        }

        /**
         * @brief Convert an X.509 ASN1_TIME notAfter timestamp into UTC seconds since Unix epoch.
         * @param not_after Pointer to the X.509 certificate notAfter ASN1_TIME field.
         * @returns Expiration timestamp in UTC seconds since Unix epoch.
         * @throws std::runtime_error If not_after is null or cannot be decoded.
         */
        [[nodiscard]] int64_t extract_not_after_epoch_seconds(ASN1_TIME const *const not_after)
        {
            std::unique_ptr<ASN1_TIME, decltype(&ASN1_TIME_free)> epoch_time(ASN1_TIME_set_posix(nullptr, 0), &ASN1_TIME_free);
            if ((epoch_time == nullptr) || (not_after == nullptr))
                throw std::runtime_error("Failed to decode TLS certificate expiration timestamp");

            int difference_days = 0;
            int difference_seconds = 0;
            if (ASN1_TIME_diff(&difference_days, &difference_seconds, epoch_time.get(), not_after) != 1)
                throw std::runtime_error("Failed to decode TLS certificate expiration timestamp");

            return ((static_cast<int64_t>(difference_days) * 86400LL) + static_cast<int64_t>(difference_seconds));
        }
    } // namespace

    std::string TransportLayerSecurityCertificate::detect_system_hostname()
    {
        char system_hostname[SYSTEM_HOSTNAME_BUFFER_SIZE] = {0};
        if ((gethostname(system_hostname, (sizeof(system_hostname) - 1)) == 0) && (system_hostname[0] != '\0'))
        {
            system_hostname[(sizeof(system_hostname) - 1)] = '\0';
            return std::string(system_hostname);
        }
        return "localhost";
    }

    std::shared_ptr<TransportLayerSecurityCredentials const> TransportLayerSecurityCertificate::generate_in_memory(std::string const &hostname, std::chrono::steady_clock::time_point creation_time, std::chrono::seconds validity)
    {
        std::unique_ptr<EC_KEY, decltype(&EC_KEY_free)> elliptic_curve_key(EC_KEY_new_by_curve_name(NID_X9_62_prime256v1), &EC_KEY_free);
        if (elliptic_curve_key == nullptr)
            throw std::runtime_error("Failed to allocate EC_KEY");

        if (EC_KEY_generate_key(elliptic_curve_key.get()) != 1)
            throw std::runtime_error("Failed to generate EC key pair");

        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> private_key(EVP_PKEY_new(), &EVP_PKEY_free);
        if ((private_key == nullptr) || (EVP_PKEY_assign_EC_KEY(private_key.get(), elliptic_curve_key.get()) != 1))
            throw std::runtime_error("Failed to assign EC key to EVP_PKEY");
        // EVP_PKEY_assign_EC_KEY takes ownership of the EC_KEY upon returning 1.
        (void)elliptic_curve_key.release();

        std::unique_ptr<X509, decltype(&X509_free)> x509_certificate(X509_new(), &X509_free);
        if (x509_certificate == nullptr)
            throw std::runtime_error("Failed to allocate X509 structure");

        X509_set_version(x509_certificate.get(), X509_VERSION_THREE); // X509v3 for extensions
        ASN1_INTEGER_set(X509_get_serialNumber(x509_certificate.get()), X509_SERIAL_NUMBER);
        std::time_t current_epoch_time = std::time(nullptr);
        long const total_validity_seconds = std::max<long>(2L, static_cast<long>(validity.count()));
        long const skew_seconds = std::min<long>(X509_CLOCK_SKEW_TOLERANCE_SECONDS, (total_validity_seconds / 2L));
        long const forward_seconds = (total_validity_seconds - skew_seconds);
        X509_time_adj_ex(X509_get_notBefore(x509_certificate.get()), 0, -skew_seconds, &current_epoch_time);
        X509_time_adj_ex(X509_get_notAfter(x509_certificate.get()), 0, forward_seconds, &current_epoch_time);

        X509_set_pubkey(x509_certificate.get(), private_key.get());

        X509_NAME *subject_name = X509_get_subject_name(x509_certificate.get());
        X509_NAME_add_entry_by_txt(subject_name, "C", MBSTRING_ASC, reinterpret_cast<unsigned char const *>("US"), -1, -1, 0);
        X509_NAME_add_entry_by_txt(subject_name, "O", MBSTRING_ASC, reinterpret_cast<unsigned char const *>("SSS"), -1, -1, 0);

        std::string const unbracketed_hostname = strip_brackets(hostname);
        std::string const effective_common_name = (unbracketed_hostname.empty() ? "localhost" : unbracketed_hostname);
        X509_NAME_add_entry_by_txt(subject_name, "CN", MBSTRING_ASC, reinterpret_cast<unsigned char const *>(effective_common_name.c_str()), -1, -1, 0);
        X509_set_issuer_name(x509_certificate.get(), subject_name);

        // Construct dynamic Subject Alternative Name (SAN) list
        std::string subject_alternative_names = "DNS:localhost,IP:127.0.0.1,IP:::1";

        std::string const detected_system_hostname = detect_system_hostname();
        if (detected_system_hostname != "localhost")
        {
            subject_alternative_names += ",DNS:";
            subject_alternative_names += detected_system_hostname;
        }

        // Auto-detect network interface IP addresses
        struct ifaddrs *raw_interface_address_list = nullptr;
        if (getifaddrs(&raw_interface_address_list) == 0)
        {
            std::unique_ptr<struct ifaddrs, decltype(&freeifaddrs)> interface_address_list(raw_interface_address_list, &freeifaddrs);
            if (interface_address_list != nullptr)
            {
                std::set<std::string> discovered_ip_addresses;
                for (struct ifaddrs *current_interface = interface_address_list.get(); current_interface != nullptr; current_interface = current_interface->ifa_next)
                {
                    if (current_interface->ifa_addr == nullptr)
                        continue;

                    int const address_family = current_interface->ifa_addr->sa_family;
                    if (address_family == AF_INET)
                    {
                        char ipv4_buffer[INET_ADDRSTRLEN];
                        auto const *socket_address_ipv4 = reinterpret_cast<struct sockaddr_in const *>(current_interface->ifa_addr);
                        if (inet_ntop(AF_INET, &(socket_address_ipv4->sin_addr), ipv4_buffer, sizeof(ipv4_buffer)) != nullptr)
                        {
                            std::string const ip_string(ipv4_buffer);
                            if ((ip_string != "127.0.0.1") && discovered_ip_addresses.insert(ip_string).second)
                            {
                                subject_alternative_names += ",IP:";
                                subject_alternative_names += ip_string;
                            }
                        }
                    }
                    else if (address_family == AF_INET6)
                    {
                        char ipv6_buffer[INET6_ADDRSTRLEN];
                        auto const *socket_address_ipv6 = reinterpret_cast<struct sockaddr_in6 const *>(current_interface->ifa_addr);
                        if (inet_ntop(AF_INET6, &(socket_address_ipv6->sin6_addr), ipv6_buffer, sizeof(ipv6_buffer)) != nullptr)
                        {
                            std::string const ip6_string(ipv6_buffer);
                            if ((ip6_string != "::1") && (ip6_string.find('%') == std::string::npos) && discovered_ip_addresses.insert(ip6_string).second)
                            {
                                subject_alternative_names += ",IP:";
                                subject_alternative_names += ip6_string;
                            }
                        }
                    }
                }
            }
        }

        if (!unbracketed_hostname.empty() && (unbracketed_hostname != "localhost") && (unbracketed_hostname != detected_system_hostname))
        {
            struct in_addr internet_address_ipv4{};
            struct in6_addr internet_address_ipv6{};
            if ((inet_pton(AF_INET, unbracketed_hostname.c_str(), &internet_address_ipv4) == 1) || (inet_pton(AF_INET6, unbracketed_hostname.c_str(), &internet_address_ipv6) == 1))
            {
                subject_alternative_names += ",IP:";
                subject_alternative_names += unbracketed_hostname;
            }
            else
            {
                subject_alternative_names += ",DNS:";
                subject_alternative_names += unbracketed_hostname;
            }
        }

        X509V3_CTX extension_context;
        X509V3_set_ctx_nodb(&extension_context);
        X509V3_set_ctx(&extension_context, x509_certificate.get(), x509_certificate.get(), nullptr, nullptr, 0);
        std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> x509_extension(X509V3_EXT_nconf_nid(nullptr, &extension_context, NID_subject_alt_name, subject_alternative_names.c_str()), &X509_EXTENSION_free);
        if (x509_extension == nullptr)
            throw std::runtime_error("Failed to allocate Subject Alternative Name extension for X509 certificate");

        if (X509_add_ext(x509_certificate.get(), x509_extension.get(), -1) != 1)
            throw std::runtime_error("Failed to add Subject Alternative Name extension to X509 certificate");
        x509_extension.reset();

        if (X509_sign(x509_certificate.get(), private_key.get(), EVP_sha256()) == 0)
            throw std::runtime_error("Failed to sign self-signed X509 certificate");

        // Serialize Private Key to RAM
        std::unique_ptr<BIO, decltype(&BIO_free)> key_bio(BIO_new(BIO_s_mem()), &BIO_free);
        if (key_bio == nullptr)
            throw std::runtime_error("Failed to allocate memory BIO for private key");
        if (PEM_write_bio_PrivateKey(key_bio.get(), private_key.get(), nullptr, nullptr, 0, nullptr, nullptr) != 1)
            throw std::runtime_error("Failed to write private key to memory BIO");

        BUF_MEM *key_buffer_pointer = nullptr;
        BIO_get_mem_ptr(key_bio.get(), &key_buffer_pointer);
        if ((key_buffer_pointer == nullptr) || (key_buffer_pointer->data == nullptr) || (key_buffer_pointer->length == 0))
            throw std::runtime_error("Failed to extract private key PEM string from memory BIO");
        std::string const private_key_pem_string(key_buffer_pointer->data, key_buffer_pointer->length);
        key_bio.reset();

        // Serialize Certificate to RAM
        std::unique_ptr<BIO, decltype(&BIO_free)> certificate_bio(BIO_new(BIO_s_mem()), &BIO_free);
        if (certificate_bio == nullptr)
            throw std::runtime_error("Failed to allocate memory BIO for certificate");
        if (PEM_write_bio_X509(certificate_bio.get(), x509_certificate.get()) != 1)
            throw std::runtime_error("Failed to write certificate to memory BIO");

        BUF_MEM *certificate_buffer_pointer = nullptr;
        BIO_get_mem_ptr(certificate_bio.get(), &certificate_buffer_pointer);
        if ((certificate_buffer_pointer == nullptr) || (certificate_buffer_pointer->data == nullptr) || (certificate_buffer_pointer->length == 0))
            throw std::runtime_error("Failed to extract certificate PEM string from memory BIO");
        std::string const certificate_pem_string(certificate_buffer_pointer->data, certificate_buffer_pointer->length);
        certificate_bio.reset();

        CertificateSha256Hash const fingerprint = compute_x509_sha256(x509_certificate.get());

        auto credentials = std::make_shared<TransportLayerSecurityCredentials>();
        credentials->certificate_pem = std::move(certificate_pem_string);
        credentials->private_key_pem = std::move(private_key_pem_string);
        credentials->sha256_hash = fingerprint;
        credentials->creation_time = creation_time;
        credentials->validity_duration = validity;
        credentials->not_after_epoch_seconds = (static_cast<int64_t>(current_epoch_time) + static_cast<int64_t>(forward_seconds));

        return credentials;
    }

    std::shared_ptr<TransportLayerSecurityCredentials const> TransportLayerSecurityCertificate::load_and_validate_from_files(std::filesystem::path const &certificate_path, std::filesystem::path const &private_key_path, std::chrono::steady_clock::time_point const creation_time)
    {
        std::string certificate_pem = read_pem_file_contents(certificate_path, "TLS certificate");
        std::string private_key_pem = read_pem_file_contents(private_key_path, "TLS private key");

        std::unique_ptr<BIO, decltype(&BIO_free)> certificate_bio(BIO_new_mem_buf(certificate_pem.data(), static_cast<int>(certificate_pem.size())), &BIO_free);
        if (certificate_bio == nullptr)
            throw std::runtime_error("Failed to allocate memory BIO for TLS certificate file validation");

        ERR_clear_error();
        std::unique_ptr<X509, decltype(&X509_free)> leaf_certificate(PEM_read_bio_X509(certificate_bio.get(), nullptr, nullptr, nullptr), &X509_free);
        if (leaf_certificate == nullptr)
        {
            ERR_clear_error();
            throw std::runtime_error("Failed to parse PEM X.509 certificate from file: " + certificate_path.string());
        }

        // Drain optional intermediate CA blocks so malformed chain entries fail immediately.
        do
        {
            std::unique_ptr<X509, decltype(&X509_free)> chain_certificate(PEM_read_bio_X509(certificate_bio.get(), nullptr, nullptr, nullptr), &X509_free);
            if (chain_certificate == nullptr)
            {
                unsigned long const last_error = ERR_peek_last_error();
                bool const is_normal_end = ((last_error == 0UL) || ((ERR_GET_LIB(last_error) == ERR_LIB_PEM) && (ERR_GET_REASON(last_error) == PEM_R_NO_START_LINE)));
                ERR_clear_error();
                if (!is_normal_end)
                    throw std::runtime_error("TLS certificate chain contains a malformed intermediate certificate: " + certificate_path.string());
                break;
            }
        } while (true);

        ASN1_TIME const *const not_before = X509_get0_notBefore(leaf_certificate.get());
        ASN1_TIME const *const not_after = X509_get0_notAfter(leaf_certificate.get());
        if ((not_before == nullptr) || (not_after == nullptr) || (X509_cmp_current_time(not_before) >= 0) || (X509_cmp_current_time(not_after) <= 0))
            throw std::runtime_error("TLS certificate is expired or not yet valid: " + certificate_path.string());

        int64_t const not_after_epoch_seconds = extract_not_after_epoch_seconds(not_after);

        std::unique_ptr<BIO, decltype(&BIO_free)> key_bio(BIO_new_mem_buf(private_key_pem.data(), static_cast<int>(private_key_pem.size())), &BIO_free);
        if (key_bio == nullptr)
            throw std::runtime_error("Failed to allocate memory BIO for TLS private key file validation");

        ERR_clear_error();
        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> private_key(PEM_read_bio_PrivateKey(key_bio.get(), nullptr, nullptr, nullptr), &EVP_PKEY_free);
        if (private_key == nullptr)
        {
            ERR_clear_error();
            throw std::runtime_error("Failed to parse PEM private key from file: " + private_key_path.string());
        }

        if (X509_check_private_key(leaf_certificate.get(), private_key.get()) != 1)
            throw std::runtime_error("TLS private key does not match certificate: " + certificate_path.string());

        CertificateSha256Hash const fingerprint = compute_x509_sha256(leaf_certificate.get());

        auto credentials = std::make_shared<TransportLayerSecurityCredentials>();
        credentials->certificate_pem = std::move(certificate_pem);
        credentials->private_key_pem = std::move(private_key_pem);
        credentials->sha256_hash = fingerprint;
        credentials->creation_time = creation_time;
        credentials->validity_duration = DEFAULT_CERTIFICATE_VALIDITY;
        credentials->not_after_epoch_seconds = not_after_epoch_seconds;
        return credentials;
    }

    void TransportLayerSecurityCertificate::background_worker_loop()
    {
        if (this->m_source_mode == CertificateSourceMode::FILE_BACKED)
        {
            this->run_file_backed_worker_loop();
            return;
        }
        this->run_self_signed_worker_loop();
    }

    void TransportLayerSecurityCertificate::run_file_backed_worker_loop()
    {
        while (!this->m_stop_worker.load(std::memory_order_acquire))
        {
            std::filesystem::path certificate_path_snapshot;
            std::filesystem::path private_key_path_snapshot;
            CertificateFileIdentity baseline_certificate_identity;
            CertificateFileIdentity baseline_private_key_identity;
            {
                std::unique_lock<std::mutex> stage_lock(this->m_stage_mutex);
                this->m_worker_condition_variable.wait_for(stage_lock, this->m_file_poll_interval,
                                                           [this]()
                                                           {
                                                               return (this->m_stop_worker.load(std::memory_order_acquire) || this->m_reload_requested);
                                                           });
                if (this->m_stop_worker.load(std::memory_order_acquire))
                    break;

                this->m_reload_requested = false;
                certificate_path_snapshot = this->m_certificate_path;
                private_key_path_snapshot = this->m_private_key_path;
                if (this->m_staged_credentials != nullptr)
                {
                    baseline_certificate_identity = this->m_staged_certificate_file_identity;
                    baseline_private_key_identity = this->m_staged_private_key_file_identity;
                }
                else
                {
                    baseline_certificate_identity = this->m_certificate_file_identity;
                    baseline_private_key_identity = this->m_private_key_file_identity;
                }
            }

            if (certificate_path_snapshot.empty() || private_key_path_snapshot.empty())
                continue;

            CertificateFileIdentity const current_certificate_identity = read_certificate_file_identity(certificate_path_snapshot);
            CertificateFileIdentity const current_private_key_identity = read_certificate_file_identity(private_key_path_snapshot);
            if (!current_certificate_identity.is_valid || !current_private_key_identity.is_valid)
                continue;

            if (file_identities_equal(current_certificate_identity, baseline_certificate_identity) && file_identities_equal(current_private_key_identity, baseline_private_key_identity))
                continue;

            try
            {
                std::shared_ptr<TransportLayerSecurityCredentials const> reloaded_credentials = TransportLayerSecurityCertificate::load_and_validate_from_files(certificate_path_snapshot, private_key_path_snapshot, std::chrono::steady_clock::now());
                std::unique_lock<std::mutex> stage_lock(this->m_stage_mutex);
                if (this->m_stop_worker.load(std::memory_order_acquire))
                    break;

                if ((this->m_active_credentials != nullptr) && credentials_content_equal(*(reloaded_credentials.get()), *(this->m_active_credentials.get())))
                {
                    // Skip SSL_CTX rotation when only file metadata (for example touch or chmod) changed.
                    this->m_certificate_file_identity = current_certificate_identity;
                    this->m_private_key_file_identity = current_private_key_identity;
                    this->m_staged_credentials = nullptr;
                    this->m_staged_certificate_file_identity = CertificateFileIdentity{};
                    this->m_staged_private_key_file_identity = CertificateFileIdentity{};
                }
                else
                {
                    this->m_staged_credentials = std::move(reloaded_credentials);
                    this->m_staged_certificate_file_identity = current_certificate_identity;
                    this->m_staged_private_key_file_identity = current_private_key_identity;
                }
            }
            catch (std::exception const &)
            {
                // Leave active credentials and prior identities untouched so subsequent polls retry.
            }
        }
    }

    void TransportLayerSecurityCertificate::run_self_signed_worker_loop()
    {
        while (!this->m_stop_worker.load(std::memory_order_acquire))
        {
            bool need_generate = false;
            std::string hostname_snapshot;
            std::chrono::seconds validity_duration_snapshot{0};
            std::chrono::seconds rotation_interval_snapshot{0};
            {
                std::unique_lock<std::mutex> stage_lock(this->m_stage_mutex);
                if (this->m_stop_worker.load(std::memory_order_acquire))
                    break;

                hostname_snapshot = this->m_hostname;
                validity_duration_snapshot = this->m_validity_duration;
                rotation_interval_snapshot = this->m_rotation_interval;
                auto const refresh_threshold = std::max(std::chrono::milliseconds(500), (std::chrono::duration_cast<std::chrono::milliseconds>(rotation_interval_snapshot) / 2));
                auto const check_interval = std::min(std::chrono::duration_cast<std::chrono::milliseconds>(CERTIFICATE_CHECK_INTERVAL), refresh_threshold);

                if (this->m_staged_credentials == nullptr)
                    need_generate = true;
                else
                {
                    auto const current_time = std::chrono::steady_clock::now();
                    if ((current_time >= this->m_staged_credentials->creation_time) && ((current_time - this->m_staged_credentials->creation_time) >= refresh_threshold))
                    {
                        // Staged credentials have aged past half of rotation interval; refresh proactively
                        need_generate = true;
                    }
                    else
                    {
                        this->m_worker_condition_variable.wait_for(stage_lock, check_interval,
                                                                   [this]()
                                                                   {
                                                                       return (this->m_stop_worker.load(std::memory_order_acquire) || (this->m_staged_credentials == nullptr));
                                                                   });
                        if (this->m_stop_worker.load(std::memory_order_acquire))
                            break;
                        if (this->m_staged_credentials == nullptr)
                        {
                            need_generate = true;
                            hostname_snapshot = this->m_hostname;
                            validity_duration_snapshot = this->m_validity_duration;
                            rotation_interval_snapshot = this->m_rotation_interval;
                        }
                    }
                }
            }

            if (need_generate && !this->m_stop_worker.load(std::memory_order_acquire))
            {
                try
                {
                    auto next_credentials = TransportLayerSecurityCertificate::generate_in_memory(hostname_snapshot, std::chrono::steady_clock::now(), validity_duration_snapshot);
                    {
                        std::unique_lock<std::mutex> stage_lock(this->m_stage_mutex);
                        if (!this->m_stop_worker.load(std::memory_order_acquire))
                            this->m_staged_credentials = std::move(next_credentials);
                    }
                }
                catch (std::exception const &)
                {
                    // Defer generation to subsequent worker cycle
                }
            }
        }
    }

    TransportLayerSecurityCertificate::TransportLayerSecurityCertificate(std::string const &hostname, std::chrono::seconds const validity_duration, std::chrono::seconds const rotation_interval)
        : m_source_mode(CertificateSourceMode::SELF_SIGNED),
          m_hostname((hostname.empty() ? TransportLayerSecurityCertificate::detect_system_hostname() : strip_brackets(hostname))),
          m_validity_duration(std::max(std::chrono::seconds(2), validity_duration)),
          m_rotation_interval(resolve_rotation_interval(validity_duration, rotation_interval)),
          m_file_poll_interval(DEFAULT_FILE_POLL_INTERVAL),
          m_certificate_path(),
          m_private_key_path(),
          m_certificate_file_identity{},
          m_private_key_file_identity{},
          m_staged_certificate_file_identity{},
          m_staged_private_key_file_identity{},
          m_active_credentials(TransportLayerSecurityCertificate::generate_in_memory(this->m_hostname, std::chrono::steady_clock::now(), this->m_validity_duration)),
          m_staged_credentials(nullptr),
          m_retired_credentials(),
          m_stage_mutex(),
          m_worker_condition_variable(),
          m_reload_requested(false),
          m_stop_worker(false),
          m_worker_thread(&TransportLayerSecurityCertificate::background_worker_loop, this)
    {
    }

    TransportLayerSecurityCertificate::TransportLayerSecurityCertificate(std::filesystem::path const &certificate_path, std::filesystem::path const &private_key_path, std::chrono::milliseconds const file_poll_interval)
        : m_source_mode(CertificateSourceMode::FILE_BACKED),
          m_hostname(),
          m_validity_duration(DEFAULT_CERTIFICATE_VALIDITY),
          m_rotation_interval(DEFAULT_CERTIFICATE_ROTATION_INTERVAL),
          m_file_poll_interval(std::max(MINIMUM_FILE_POLL_INTERVAL, file_poll_interval)),
          m_certificate_path(certificate_path),
          m_private_key_path(private_key_path),
          m_certificate_file_identity(read_certificate_file_identity(certificate_path)),
          m_private_key_file_identity(read_certificate_file_identity(private_key_path)),
          m_staged_certificate_file_identity{},
          m_staged_private_key_file_identity{},
          m_active_credentials(TransportLayerSecurityCertificate::load_and_validate_from_files(certificate_path, private_key_path, std::chrono::steady_clock::now())),
          m_staged_credentials(nullptr),
          m_retired_credentials(),
          m_stage_mutex(),
          m_worker_condition_variable(),
          m_reload_requested(false),
          m_stop_worker(false),
          m_worker_thread(&TransportLayerSecurityCertificate::background_worker_loop, this)
    {
    }

    TransportLayerSecurityCertificate::TransportLayerSecurityCertificate()
        : TransportLayerSecurityCertificate(detect_system_hostname(), DEFAULT_CERTIFICATE_VALIDITY, DEFAULT_CERTIFICATE_ROTATION_INTERVAL)
    {
    }

    TransportLayerSecurityCertificate::~TransportLayerSecurityCertificate()
    {
        {
            std::unique_lock<std::mutex> stage_lock(this->m_stage_mutex);
            this->m_stop_worker.store(true, std::memory_order_release);
        }
        this->m_worker_condition_variable.notify_all();
        if (this->m_worker_thread.joinable())
            this->m_worker_thread.join();
    }

    TransportLayerSecurityCertificate::TransportLayerSecurityCertificate(TransportLayerSecurityCertificate &&other)
        : m_source_mode(CertificateSourceMode::SELF_SIGNED),
          m_hostname(),
          m_validity_duration(DEFAULT_CERTIFICATE_VALIDITY),
          m_rotation_interval(DEFAULT_CERTIFICATE_ROTATION_INTERVAL),
          m_file_poll_interval(DEFAULT_FILE_POLL_INTERVAL),
          m_certificate_path(),
          m_private_key_path(),
          m_certificate_file_identity{},
          m_private_key_file_identity{},
          m_staged_certificate_file_identity{},
          m_staged_private_key_file_identity{},
          m_active_credentials(nullptr),
          m_staged_credentials(nullptr),
          m_retired_credentials(),
          m_stage_mutex(),
          m_worker_condition_variable(),
          m_reload_requested(false),
          m_stop_worker(false),
          m_worker_thread()
    {
        {
            std::unique_lock<std::mutex> other_shutdown_lock(other.m_stage_mutex);
            other.m_stop_worker.store(true, std::memory_order_release);
        }
        other.m_worker_condition_variable.notify_all();
        if (other.m_worker_thread.joinable())
            other.m_worker_thread.join();

        {
            std::unique_lock<std::mutex> other_data_lock(other.m_stage_mutex);
            this->m_source_mode = other.m_source_mode;
            this->m_hostname = std::move(other.m_hostname);
            this->m_validity_duration = other.m_validity_duration;
            this->m_rotation_interval = other.m_rotation_interval;
            this->m_file_poll_interval = other.m_file_poll_interval;
            this->m_certificate_path = std::move(other.m_certificate_path);
            this->m_private_key_path = std::move(other.m_private_key_path);
            this->m_certificate_file_identity = other.m_certificate_file_identity;
            this->m_private_key_file_identity = other.m_private_key_file_identity;
            this->m_staged_certificate_file_identity = other.m_staged_certificate_file_identity;
            this->m_staged_private_key_file_identity = other.m_staged_private_key_file_identity;
            this->m_active_credentials = std::move(other.m_active_credentials);
            this->m_staged_credentials = std::move(other.m_staged_credentials);
            this->m_retired_credentials = std::move(other.m_retired_credentials);
            this->m_reload_requested = other.m_reload_requested;
            other.m_reload_requested = false;
        }

        if (((this->m_source_mode == CertificateSourceMode::SELF_SIGNED) && !this->m_hostname.empty()) || ((this->m_source_mode == CertificateSourceMode::FILE_BACKED) && !this->m_certificate_path.empty() && !this->m_private_key_path.empty()))
            this->m_worker_thread = std::thread(&TransportLayerSecurityCertificate::background_worker_loop, this);
    }

    TransportLayerSecurityCertificate &TransportLayerSecurityCertificate::operator=(TransportLayerSecurityCertificate &&other)
    {
        if (this != &other)
        {
            {
                std::unique_lock<std::mutex> stage_lock(this->m_stage_mutex);
                this->m_stop_worker.store(true, std::memory_order_release);
            }
            this->m_worker_condition_variable.notify_all();
            if (this->m_worker_thread.joinable())
                this->m_worker_thread.join();

            {
                std::unique_lock<std::mutex> other_shutdown_lock(other.m_stage_mutex);
                other.m_stop_worker.store(true, std::memory_order_release);
            }
            other.m_worker_condition_variable.notify_all();
            if (other.m_worker_thread.joinable())
                other.m_worker_thread.join();

            {
                std::unique_lock<std::mutex> other_data_lock(other.m_stage_mutex);
                this->m_source_mode = other.m_source_mode;
                this->m_hostname = std::move(other.m_hostname);
                this->m_validity_duration = other.m_validity_duration;
                this->m_rotation_interval = other.m_rotation_interval;
                this->m_file_poll_interval = other.m_file_poll_interval;
                this->m_certificate_path = std::move(other.m_certificate_path);
                this->m_private_key_path = std::move(other.m_private_key_path);
                this->m_certificate_file_identity = other.m_certificate_file_identity;
                this->m_private_key_file_identity = other.m_private_key_file_identity;
                this->m_staged_certificate_file_identity = other.m_staged_certificate_file_identity;
                this->m_staged_private_key_file_identity = other.m_staged_private_key_file_identity;
                if (this->m_active_credentials != nullptr)
                    this->m_retired_credentials.push_back(std::move(this->m_active_credentials));
                for (auto &retired_credential : other.m_retired_credentials)
                    this->m_retired_credentials.push_back(std::move(retired_credential));
                other.m_retired_credentials.clear();
                while (this->m_retired_credentials.size() > MAXIMUM_RETIRED_CREDENTIALS)
                    this->m_retired_credentials.erase(this->m_retired_credentials.begin());
                this->m_active_credentials = std::move(other.m_active_credentials);
                this->m_staged_credentials = std::move(other.m_staged_credentials);
                this->m_reload_requested = other.m_reload_requested;
                other.m_reload_requested = false;
            }

            if (((this->m_source_mode == CertificateSourceMode::SELF_SIGNED) && !this->m_hostname.empty()) || ((this->m_source_mode == CertificateSourceMode::FILE_BACKED) && !this->m_certificate_path.empty() && !this->m_private_key_path.empty()))
            {
                this->m_stop_worker.store(false, std::memory_order_release);
                this->m_worker_thread = std::thread(&TransportLayerSecurityCertificate::background_worker_loop, this);
            }
            else
            {
                this->m_stop_worker.store(true, std::memory_order_release);
            }
        }
        return *this;
    }

    std::string const &TransportLayerSecurityCertificate::certificate_pem() const noexcept
    {
        static std::string const empty_certificate;
        std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
        return ((this->m_active_credentials != nullptr) ? this->m_active_credentials->certificate_pem : empty_certificate);
    }

    std::string const &TransportLayerSecurityCertificate::private_key_pem() const noexcept
    {
        static std::string const empty_private_key;
        std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
        return ((this->m_active_credentials != nullptr) ? this->m_active_credentials->private_key_pem : empty_private_key);
    }

    std::shared_ptr<TransportLayerSecurityCredentials const> TransportLayerSecurityCertificate::active_credentials() const noexcept
    {
        std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
        return this->m_active_credentials;
    }

    bool TransportLayerSecurityCertificate::needs_rotation(std::chrono::steady_clock::time_point const current_time) const noexcept
    {
        std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
        if (this->m_source_mode == CertificateSourceMode::FILE_BACKED)
            return (this->m_staged_credentials != nullptr);

        if (this->m_active_credentials == nullptr)
            return true;
        auto const elapsed_duration = (current_time - this->m_active_credentials->creation_time);
        return (elapsed_duration >= this->m_rotation_interval);
    }

    void TransportLayerSecurityCertificate::request_reload() noexcept
    {
        if (this->m_source_mode != CertificateSourceMode::FILE_BACKED)
            return;

        {
            std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
            this->m_reload_requested = true;
        }
        this->m_worker_condition_variable.notify_one();
    }

    bool TransportLayerSecurityCertificate::rotate(std::chrono::steady_clock::time_point const current_time)
    {
        if (this->m_source_mode == CertificateSourceMode::FILE_BACKED)
        {
            std::filesystem::path certificate_path_snapshot;
            std::filesystem::path private_key_path_snapshot;
            {
                std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
                if (this->m_staged_credentials != nullptr)
                {
                    std::shared_ptr<TransportLayerSecurityCredentials const> staged_credentials = std::move(this->m_staged_credentials);
                    CertificateFileIdentity const staged_certificate_identity = this->m_staged_certificate_file_identity;
                    CertificateFileIdentity const staged_private_key_identity = this->m_staged_private_key_file_identity;
                    this->m_staged_credentials = nullptr;
                    this->m_staged_certificate_file_identity = CertificateFileIdentity{};
                    this->m_staged_private_key_file_identity = CertificateFileIdentity{};

                    if ((this->m_active_credentials != nullptr) && credentials_content_equal(*(staged_credentials.get()), *(this->m_active_credentials.get())))
                    {
                        this->m_certificate_file_identity = staged_certificate_identity;
                        this->m_private_key_file_identity = staged_private_key_identity;
                        return false;
                    }

                    if (this->m_active_credentials != nullptr)
                    {
                        if (this->m_retired_credentials.size() >= MAXIMUM_RETIRED_CREDENTIALS)
                            this->m_retired_credentials.erase(this->m_retired_credentials.begin());
                        this->m_retired_credentials.push_back(this->m_active_credentials);
                    }
                    this->m_active_credentials = std::move(staged_credentials);
                    this->m_certificate_file_identity = staged_certificate_identity;
                    this->m_private_key_file_identity = staged_private_key_identity;
                    return true;
                }
                certificate_path_snapshot = this->m_certificate_path;
                private_key_path_snapshot = this->m_private_key_path;
            }

            CertificateFileIdentity const pre_load_certificate_identity = read_certificate_file_identity(certificate_path_snapshot);
            CertificateFileIdentity const pre_load_private_key_identity = read_certificate_file_identity(private_key_path_snapshot);
            if (!pre_load_certificate_identity.is_valid || !pre_load_private_key_identity.is_valid)
                return false;

            try
            {
                std::shared_ptr<TransportLayerSecurityCredentials const> reloaded_credentials = TransportLayerSecurityCertificate::load_and_validate_from_files(certificate_path_snapshot, private_key_path_snapshot, current_time);
                std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
                if ((this->m_active_credentials != nullptr) && credentials_content_equal(*(reloaded_credentials.get()), *(this->m_active_credentials.get())))
                {
                    this->m_certificate_file_identity = pre_load_certificate_identity;
                    this->m_private_key_file_identity = pre_load_private_key_identity;
                    return false;
                }

                if (this->m_active_credentials != nullptr)
                {
                    if (this->m_retired_credentials.size() >= MAXIMUM_RETIRED_CREDENTIALS)
                        this->m_retired_credentials.erase(this->m_retired_credentials.begin());
                    this->m_retired_credentials.push_back(this->m_active_credentials);
                }
                this->m_active_credentials = std::move(reloaded_credentials);
                this->m_certificate_file_identity = pre_load_certificate_identity;
                this->m_private_key_file_identity = pre_load_private_key_identity;
                return true;
            }
            catch (std::exception const &)
            {
                // Keep active credentials live and preserve previous file identity so subsequent checks retry.
                return false;
            }
        }

        std::shared_ptr<TransportLayerSecurityCredentials const> next_credentials;
        std::string hostname_snapshot;
        std::chrono::seconds validity_duration_snapshot(0);
        std::chrono::seconds rotation_interval_snapshot(0);
        {
            std::unique_lock<std::mutex> stage_lock(this->m_stage_mutex);
            hostname_snapshot = this->m_hostname;
            validity_duration_snapshot = this->m_validity_duration;
            rotation_interval_snapshot = this->m_rotation_interval;
            if (this->m_staged_credentials != nullptr)
            {
                next_credentials = std::move(this->m_staged_credentials);
                this->m_staged_credentials = nullptr;
            }
        }

        if (next_credentials != nullptr)
        {
            if ((current_time >= next_credentials->creation_time) && ((current_time - next_credentials->creation_time) >= rotation_interval_snapshot))
            {
                next_credentials = TransportLayerSecurityCertificate::generate_in_memory(hostname_snapshot, current_time, validity_duration_snapshot);
            }
            else
            {
                auto updated_credentials = std::make_shared<TransportLayerSecurityCredentials>(*(next_credentials.get()));
                updated_credentials->creation_time = current_time;
                next_credentials = std::move(updated_credentials);
            }
        }
        else
        {
            next_credentials = TransportLayerSecurityCertificate::generate_in_memory(hostname_snapshot, current_time, validity_duration_snapshot);
        }

        if ((next_credentials == nullptr) || next_credentials->certificate_pem.empty() || next_credentials->private_key_pem.empty())
            throw std::runtime_error("TLS certificate rotation failed: generated credentials are invalid");

        {
            std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
            if (this->m_active_credentials != nullptr)
            {
                if (this->m_retired_credentials.size() >= MAXIMUM_RETIRED_CREDENTIALS)
                    this->m_retired_credentials.erase(this->m_retired_credentials.begin());
                this->m_retired_credentials.push_back(this->m_active_credentials);
            }
            this->m_active_credentials = std::move(next_credentials);
        }

        // Wake worker to immediately prepare the next cycle
        this->m_worker_condition_variable.notify_one();
        return true;
    }

    std::string const &TransportLayerSecurityCertificate::hostname() const noexcept
    {
        return this->m_hostname;
    }

    std::chrono::seconds TransportLayerSecurityCertificate::validity_duration() const noexcept
    {
        return this->m_validity_duration;
    }

    std::chrono::seconds TransportLayerSecurityCertificate::rotation_interval() const noexcept
    {
        return this->m_rotation_interval;
    }

    bool TransportLayerSecurityCertificate::is_self_signed() const noexcept
    {
        return (this->m_source_mode == CertificateSourceMode::SELF_SIGNED);
    }

    std::filesystem::path const &TransportLayerSecurityCertificate::certificate_path() const noexcept
    {
        return this->m_certificate_path;
    }

    std::filesystem::path const &TransportLayerSecurityCertificate::private_key_path() const noexcept
    {
        return this->m_private_key_path;
    }

    bool TransportLayerSecurityCertificate::is_expired(std::time_t const current_epoch_time) const noexcept
    {
        std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
        if (this->m_active_credentials == nullptr)
            return true;

        return ((this->m_active_credentials->not_after_epoch_seconds > 0) && (static_cast<int64_t>(current_epoch_time) >= this->m_active_credentials->not_after_epoch_seconds));
    }

    std::optional<CertificateSha256Hash> TransportLayerSecurityCertificate::active_certificate_hash() const noexcept
    {
        std::lock_guard<std::mutex> stage_lock(this->m_stage_mutex);
        if (this->m_active_credentials == nullptr)
            return std::nullopt;
        return this->m_active_credentials->sha256_hash;
    }
} // namespace sss::communication
