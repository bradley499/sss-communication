#include "transport/transport_layer_security_certificate.hpp"

#include <openssl/bio.h>
#include <openssl/bn.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/nid.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <cstring>
#include <set>
#include <stdexcept>
#include <utility>

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netinet/in.h>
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
         * @brief Default lifetime validity duration for self-signed certificates (7 days = 168 hours).
         */
        constexpr std::chrono::hours DEFAULT_CERTIFICATE_VALIDITY(24 * 7);

        /**
         * @brief Maximum count of retired TLS credential pairs retained to prevent dangling references.
         */
        constexpr std::size_t MAXIMUM_RETIRED_CREDENTIALS = 32;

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
        EC_KEY *elliptic_curve_key = EC_KEY_new_by_curve_name(NID_X9_62_prime256v1);
        if (!elliptic_curve_key)
            throw std::runtime_error("Failed to allocate EC_KEY");

        if (!EC_KEY_generate_key(elliptic_curve_key))
        {
            EC_KEY_free(elliptic_curve_key);
            throw std::runtime_error("Failed to generate EC key pair");
        }

        EVP_PKEY *private_key = EVP_PKEY_new();
        if (!private_key || !EVP_PKEY_assign_EC_KEY(private_key, elliptic_curve_key))
        {
            if (private_key)
                EVP_PKEY_free(private_key);
            else
                EC_KEY_free(elliptic_curve_key);
            throw std::runtime_error("Failed to assign EC key to EVP_PKEY");
        }

        X509 *x509_certificate = X509_new();
        if (!x509_certificate)
        {
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to allocate X509 structure");
        }

        X509_set_version(x509_certificate, X509_VERSION_THREE); // X509v3 for extensions
        ASN1_INTEGER_set(X509_get_serialNumber(x509_certificate), X509_SERIAL_NUMBER);
        X509_gmtime_adj(X509_get_notBefore(x509_certificate), -X509_CLOCK_SKEW_TOLERANCE_SECONDS); // Clock skew tolerance
        long const effective_validity_seconds = std::max<long>(2, (static_cast<long>(validity.count()) * 2));
        X509_gmtime_adj(X509_get_notAfter(x509_certificate), effective_validity_seconds);

        X509_set_pubkey(x509_certificate, private_key);

        X509_NAME *subject_name = X509_get_subject_name(x509_certificate);
        X509_NAME_add_entry_by_txt(subject_name, "C", MBSTRING_ASC, reinterpret_cast<unsigned char const *>("US"), -1, -1, 0);
        X509_NAME_add_entry_by_txt(subject_name, "O", MBSTRING_ASC, reinterpret_cast<unsigned char const *>("SSS"), -1, -1, 0);

        std::string const unbracketed_hostname = strip_brackets(hostname);
        std::string const effective_common_name = (unbracketed_hostname.empty() ? "localhost" : unbracketed_hostname);
        X509_NAME_add_entry_by_txt(subject_name, "CN", MBSTRING_ASC, reinterpret_cast<unsigned char const *>(effective_common_name.c_str()), -1, -1, 0);
        X509_set_issuer_name(x509_certificate, subject_name);

        // Construct dynamic Subject Alternative Name (SAN) list
        std::string subject_alternative_names = "DNS:localhost,IP:127.0.0.1,IP:::1";

        std::string const detected_system_hostname = detect_system_hostname();
        if (detected_system_hostname != "localhost")
        {
            subject_alternative_names += ",DNS:";
            subject_alternative_names += detected_system_hostname;
        }

        // Auto-detect network interface IP addresses
        struct ifaddrs *interface_address_list = nullptr;
        if ((getifaddrs(&interface_address_list) == 0) && (interface_address_list != nullptr))
        {
            std::set<std::string> discovered_ip_addresses;
            for (struct ifaddrs *current_interface = interface_address_list; current_interface != nullptr; current_interface = current_interface->ifa_next)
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
            freeifaddrs(interface_address_list);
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
        X509V3_set_ctx(&extension_context, x509_certificate, x509_certificate, nullptr, nullptr, 0);
        X509_EXTENSION *x509_extension = X509V3_EXT_nconf_nid(nullptr, &extension_context, NID_subject_alt_name, subject_alternative_names.c_str());
        if (x509_extension == nullptr)
        {
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to allocate Subject Alternative Name extension for X509 certificate");
        }

        if (X509_add_ext(x509_certificate, x509_extension, -1) != 1)
        {
            X509_EXTENSION_free(x509_extension);
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to add Subject Alternative Name extension to X509 certificate");
        }
        X509_EXTENSION_free(x509_extension);

        if (!X509_sign(x509_certificate, private_key, EVP_sha256()))
        {
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to sign self-signed X509 certificate");
        }

        // Serialize Private Key to RAM
        BIO *key_bio = BIO_new(BIO_s_mem());
        if (key_bio == nullptr)
        {
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to allocate memory BIO for private key");
        }
        if (PEM_write_bio_PrivateKey(key_bio, private_key, nullptr, nullptr, 0, nullptr, nullptr) != 1)
        {
            BIO_free(key_bio);
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to write private key to memory BIO");
        }
        BUF_MEM *key_buffer_pointer = nullptr;
        BIO_get_mem_ptr(key_bio, &key_buffer_pointer);
        if ((key_buffer_pointer == nullptr) || (key_buffer_pointer->data == nullptr) || (key_buffer_pointer->length == 0))
        {
            BIO_free(key_bio);
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to extract private key PEM string from memory BIO");
        }
        std::string const private_key_pem_string(key_buffer_pointer->data, key_buffer_pointer->length);
        BIO_free(key_bio);

        // Serialize Certificate to RAM
        BIO *certificate_bio = BIO_new(BIO_s_mem());
        if (certificate_bio == nullptr)
        {
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to allocate memory BIO for certificate");
        }
        if (PEM_write_bio_X509(certificate_bio, x509_certificate) != 1)
        {
            BIO_free(certificate_bio);
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to write certificate to memory BIO");
        }
        BUF_MEM *certificate_buffer_pointer = nullptr;
        BIO_get_mem_ptr(certificate_bio, &certificate_buffer_pointer);
        if ((certificate_buffer_pointer == nullptr) || (certificate_buffer_pointer->data == nullptr) || (certificate_buffer_pointer->length == 0))
        {
            BIO_free(certificate_bio);
            X509_free(x509_certificate);
            EVP_PKEY_free(private_key);
            throw std::runtime_error("Failed to extract certificate PEM string from memory BIO");
        }
        std::string const certificate_pem_string(certificate_buffer_pointer->data, certificate_buffer_pointer->length);
        BIO_free(certificate_bio);

        X509_free(x509_certificate);
        EVP_PKEY_free(private_key);

        auto credentials = std::make_shared<TransportLayerSecurityCredentials>();
        credentials->certificate_pem = std::move(certificate_pem_string);
        credentials->private_key_pem = std::move(private_key_pem_string);
        credentials->creation_time = creation_time;
        credentials->validity_duration = validity;

        return credentials;
    }

    void TransportLayerSecurityCertificate::background_worker_loop()
    {
        while (!this->m_stop_worker.load(std::memory_order_acquire))
        {
            bool need_generate = false;
            std::string hostname_snapshot;
            std::chrono::seconds validity_duration_snapshot{0};
            {
                std::unique_lock<concurrency::Mutex> stage_lock(this->m_stage_mutex);
                if (this->m_stop_worker.load(std::memory_order_acquire))
                    break;

                hostname_snapshot = this->m_hostname;
                validity_duration_snapshot = this->m_validity_duration;
                auto const refresh_threshold = std::max(std::chrono::milliseconds(500), (std::chrono::duration_cast<std::chrono::milliseconds>(validity_duration_snapshot) / 2));
                auto const check_interval = std::min(std::chrono::duration_cast<std::chrono::milliseconds>(CERTIFICATE_CHECK_INTERVAL), refresh_threshold);

                if (!this->m_staged_credentials)
                    need_generate = true;
                else
                {
                    auto const current_time = std::chrono::steady_clock::now();
                    if ((current_time >= this->m_staged_credentials->creation_time) && ((current_time - this->m_staged_credentials->creation_time) >= refresh_threshold))
                    {
                        // Staged credentials have aged past half of validity lifetime; refresh proactively
                        need_generate = true;
                    }
                    else
                    {
                        this->m_worker_condition_variable.wait_for(stage_lock, check_interval,
                                                                   [this]()
                                                                   {
                                                                       return (this->m_stop_worker.load(std::memory_order_acquire) || !this->m_staged_credentials);
                                                                   });
                        if (this->m_stop_worker.load(std::memory_order_acquire))
                            break;
                        if (!this->m_staged_credentials)
                        {
                            need_generate = true;
                            hostname_snapshot = this->m_hostname;
                            validity_duration_snapshot = this->m_validity_duration;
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
                        std::unique_lock<concurrency::Mutex> stage_lock(this->m_stage_mutex);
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

    TransportLayerSecurityCertificate::TransportLayerSecurityCertificate(std::string const &hostname, std::chrono::seconds const validity_duration)
        : m_hostname((hostname.empty() ? TransportLayerSecurityCertificate::detect_system_hostname() : strip_brackets(hostname))),
          m_validity_duration(validity_duration),
          m_active_credentials(TransportLayerSecurityCertificate::generate_in_memory(this->m_hostname, std::chrono::steady_clock::now(), validity_duration)),
          m_staged_credentials(nullptr),
          m_retired_credentials(),
          m_stage_mutex(),
          m_worker_condition_variable(),
          m_stop_worker(false),
          m_worker_thread(&TransportLayerSecurityCertificate::background_worker_loop, this)
    {
    }

    TransportLayerSecurityCertificate::TransportLayerSecurityCertificate()
        : TransportLayerSecurityCertificate(detect_system_hostname(), DEFAULT_CERTIFICATE_VALIDITY)
    {
    }

    TransportLayerSecurityCertificate::~TransportLayerSecurityCertificate()
    {
        {
            std::unique_lock<concurrency::Mutex> stage_lock(this->m_stage_mutex);
            this->m_stop_worker.store(true, std::memory_order_release);
        }
        this->m_worker_condition_variable.notify_all();
        if (this->m_worker_thread.joinable())
            this->m_worker_thread.join();
    }

    TransportLayerSecurityCertificate::TransportLayerSecurityCertificate(TransportLayerSecurityCertificate &&other)
        : m_hostname(),
          m_validity_duration(DEFAULT_CERTIFICATE_VALIDITY),
          m_active_credentials(nullptr),
          m_staged_credentials(nullptr),
          m_retired_credentials(),
          m_stage_mutex(),
          m_worker_condition_variable(),
          m_stop_worker(false),
          m_worker_thread()
    {
        {
            std::unique_lock<concurrency::Mutex> other_shutdown_lock(other.m_stage_mutex);
            other.m_stop_worker.store(true, std::memory_order_release);
        }
        other.m_worker_condition_variable.notify_all();
        if (other.m_worker_thread.joinable())
            other.m_worker_thread.join();

        {
            std::unique_lock<concurrency::Mutex> other_data_lock(other.m_stage_mutex);
            this->m_hostname = std::move(other.m_hostname);
            this->m_validity_duration = other.m_validity_duration;
            this->m_active_credentials = std::move(other.m_active_credentials);
            this->m_staged_credentials = std::move(other.m_staged_credentials);
            this->m_retired_credentials = std::move(other.m_retired_credentials);
        }

        if (!this->m_hostname.empty())
            this->m_worker_thread = std::thread(&TransportLayerSecurityCertificate::background_worker_loop, this);
    }

    TransportLayerSecurityCertificate &TransportLayerSecurityCertificate::operator=(TransportLayerSecurityCertificate &&other)
    {
        if (this != &other)
        {
            {
                std::unique_lock<concurrency::Mutex> stage_lock(this->m_stage_mutex);
                this->m_stop_worker.store(true, std::memory_order_release);
            }
            this->m_worker_condition_variable.notify_all();
            if (this->m_worker_thread.joinable())
                this->m_worker_thread.join();

            {
                std::unique_lock<concurrency::Mutex> other_shutdown_lock(other.m_stage_mutex);
                other.m_stop_worker.store(true, std::memory_order_release);
            }
            other.m_worker_condition_variable.notify_all();
            if (other.m_worker_thread.joinable())
                other.m_worker_thread.join();

            {
                std::unique_lock<concurrency::Mutex> other_data_lock(other.m_stage_mutex);
                this->m_hostname = std::move(other.m_hostname);
                this->m_validity_duration = other.m_validity_duration;
                if (this->m_active_credentials)
                    this->m_retired_credentials.push_back(std::move(this->m_active_credentials));
                for (auto &retired_credential : other.m_retired_credentials)
                    this->m_retired_credentials.push_back(std::move(retired_credential));
                other.m_retired_credentials.clear();
                while (this->m_retired_credentials.size() > MAXIMUM_RETIRED_CREDENTIALS)
                    this->m_retired_credentials.erase(this->m_retired_credentials.begin());
                this->m_active_credentials = std::move(other.m_active_credentials);
                this->m_staged_credentials = std::move(other.m_staged_credentials);
            }

            this->m_stop_worker.store(false, std::memory_order_release);
            if (!this->m_hostname.empty())
                this->m_worker_thread = std::thread(&TransportLayerSecurityCertificate::background_worker_loop, this);
        }
        return *this;
    }

    std::string const &TransportLayerSecurityCertificate::certificate_pem() const noexcept
    {
        static std::string const empty_certificate;
        std::lock_guard<concurrency::Mutex> stage_lock(this->m_stage_mutex);
        return (this->m_active_credentials ? this->m_active_credentials->certificate_pem : empty_certificate);
    }

    std::string const &TransportLayerSecurityCertificate::private_key_pem() const noexcept
    {
        static std::string const empty_private_key;
        std::lock_guard<concurrency::Mutex> stage_lock(this->m_stage_mutex);
        return (this->m_active_credentials ? this->m_active_credentials->private_key_pem : empty_private_key);
    }

    std::shared_ptr<TransportLayerSecurityCredentials const> TransportLayerSecurityCertificate::active_credentials() const noexcept
    {
        std::lock_guard<concurrency::Mutex> stage_lock(this->m_stage_mutex);
        return this->m_active_credentials;
    }

    bool TransportLayerSecurityCertificate::needs_rotation(std::chrono::steady_clock::time_point const current_time) const noexcept
    {
        std::lock_guard<concurrency::Mutex> stage_lock(this->m_stage_mutex);
        if (!this->m_active_credentials)
            return true;
        auto const elapsed_duration = (current_time - this->m_active_credentials->creation_time);
        return (elapsed_duration >= this->m_validity_duration);
    }

    bool TransportLayerSecurityCertificate::rotate(std::chrono::steady_clock::time_point const current_time)
    {
        std::shared_ptr<TransportLayerSecurityCredentials const> next_credentials;
        std::string hostname_snapshot;
        std::chrono::seconds validity_duration_snapshot(0);
        {
            std::unique_lock<concurrency::Mutex> stage_lock(this->m_stage_mutex);
            hostname_snapshot = this->m_hostname;
            validity_duration_snapshot = this->m_validity_duration;
            if (this->m_staged_credentials)
            {
                next_credentials = std::move(this->m_staged_credentials);
                this->m_staged_credentials = nullptr;
            }
        }

        if (next_credentials)
        {
            if ((current_time >= next_credentials->creation_time) && ((current_time - next_credentials->creation_time) >= validity_duration_snapshot))
            {
                next_credentials = TransportLayerSecurityCertificate::generate_in_memory(hostname_snapshot, current_time, validity_duration_snapshot);
            }
            else
            {
                auto updated_credentials = std::make_shared<TransportLayerSecurityCredentials>(*next_credentials);
                updated_credentials->creation_time = current_time;
                next_credentials = std::move(updated_credentials);
            }
        }
        else
        {
            next_credentials = TransportLayerSecurityCertificate::generate_in_memory(hostname_snapshot, current_time, validity_duration_snapshot);
        }

        if (!next_credentials || next_credentials->certificate_pem.empty() || next_credentials->private_key_pem.empty())
            throw std::runtime_error("TLS certificate rotation failed: generated credentials are invalid");

        {
            std::lock_guard<concurrency::Mutex> stage_lock(this->m_stage_mutex);
            if (this->m_active_credentials)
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
} // namespace sss::communication
