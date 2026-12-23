#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace sss::communication
{
    /**
     * @brief 256-bit SHA-256 fingerprint of a DER-encoded X.509 certificate leaf.
     */
    using CertificateSha256Hash = std::array<uint8_t, 32>;

    /**
     * @brief Source backing TLS credentials for incoming QUIC/WebTransport connections.
     */
    enum class CertificateSourceMode
    {
        /**
         * @brief Ephemeral 14-day in-memory self-signed ECDSA P-256 credentials rotated automatically.
         */
        SELF_SIGNED = 0,

        /**
         * @brief External CA-signed or custom PEM certificate chain and private key loaded from files.
         */
        FILE_BACKED = 1
    };

    /**
     * @brief Immutable POSIX file metadata identity used to detect certificate file replacements on disk.
     */
    struct CertificateFileIdentity
    {
        /**
         * @brief Filesystem device identifier containing the file.
         */
        uint64_t device_identifier{0};

        /**
         * @brief Inode number of the resolved file target.
         */
        uint64_t inode_number{0};

        /**
         * @brief Total size of the file in bytes.
         */
        int64_t file_size_bytes{0};

        /**
         * @brief Whole seconds component of last content modification timestamp.
         */
        int64_t modification_seconds{0};

        /**
         * @brief Nanosecond component of last content modification timestamp.
         */
        int64_t modification_nanoseconds{0};

        /**
         * @brief Whole seconds component of last metadata status change timestamp.
         */
        int64_t status_change_seconds{0};

        /**
         * @brief Nanosecond component of last metadata status change timestamp.
         */
        int64_t status_change_nanoseconds{0};

        /**
         * @brief True when file metadata was read successfully.
         */
        bool is_valid{false};
    };

    /**
     * @brief Immutable container holding in-memory TLS certificate and private key credentials.
     */
    struct TransportLayerSecurityCredentials
    {
        /**
         * @brief X.509 certificate data in PEM format.
         */
        std::string certificate_pem;

        /**
         * @brief Private key data in PEM format.
         */
        std::string private_key_pem;

        /**
         * @brief SHA-256 digest of the DER-encoded leaf X.509 certificate.
         */
        CertificateSha256Hash sha256_hash{};

        /**
         * @brief Monotonic clock time point when credentials were created.
         */
        std::chrono::steady_clock::time_point creation_time;

        /**
         * @brief Validity duration in seconds.
         */
        std::chrono::seconds validity_duration;

        /**
         * @brief Leaf X.509 certificate expiration timestamp in UTC seconds since Unix epoch.
         */
        int64_t not_after_epoch_seconds{0};
    };

    /**
     * @brief TLS credential manager with double-buffered background staging for self-signed and file-backed modes.
     */
    class TransportLayerSecurityCertificate
    {
    private:
        /**
         * @brief Active source mode governing credential generation or disk reload.
         */
        CertificateSourceMode m_source_mode;

        /**
         * @brief Hostname or domain for certificate subject alternative names.
         */
        std::string m_hostname;

        /**
         * @brief Certificate X.509 validity lifetime (default 14 days).
         */
        std::chrono::seconds m_validity_duration;

        /**
         * @brief Proactive server certificate rotation interval (default 7 days).
         */
        std::chrono::seconds m_rotation_interval;

        /**
         * @brief Background file metadata polling interval for FILE_BACKED mode (default 60 seconds).
         */
        std::chrono::milliseconds m_file_poll_interval;

        /**
         * @brief Filesystem path to PEM certificate chain when in FILE_BACKED mode.
         */
        std::filesystem::path m_certificate_path;

        /**
         * @brief Filesystem path to PEM private key when in FILE_BACKED mode.
         */
        std::filesystem::path m_private_key_path;

        /**
         * @brief Last observed POSIX file identity of m_certificate_path.
         */
        CertificateFileIdentity m_certificate_file_identity;

        /**
         * @brief Last observed POSIX file identity of m_private_key_path.
         */
        CertificateFileIdentity m_private_key_file_identity;

        /**
         * @brief POSIX file identity of m_certificate_path matching m_staged_credentials.
         */
        CertificateFileIdentity m_staged_certificate_file_identity;

        /**
         * @brief POSIX file identity of m_private_key_path matching m_staged_credentials.
         */
        CertificateFileIdentity m_staged_private_key_file_identity;

        /**
         * @brief Currently active TLS credentials in RAM.
         */
        std::shared_ptr<TransportLayerSecurityCredentials const> m_active_credentials;

        /**
         * @brief Staged pre-computed credentials for the next rotation cycle.
         */
        std::shared_ptr<TransportLayerSecurityCredentials const> m_staged_credentials;

        /**
         * @brief Retired TLS credentials retained to prevent dangling references during rotation.
         */
        std::vector<std::shared_ptr<TransportLayerSecurityCredentials const>> m_retired_credentials;

        /**
         * @brief Mutex protecting staged credentials access between background worker and reactor.
         */
        mutable std::mutex m_stage_mutex;

        /**
         * @brief Condition variable to wake background worker thread.
         */
        std::condition_variable_any m_worker_condition_variable;

        /**
         * @brief Flag requesting an immediate background file check in FILE_BACKED mode.
         */
        bool m_reload_requested;

        /**
         * @brief Flag indicating background worker thread must terminate.
         */
        std::atomic<bool> m_stop_worker;

        /**
         * @brief Background pre-computation worker thread.
         */
        std::thread m_worker_thread;

        /**
         * @brief Background worker loop dispatching to self-signed generation or file-backed reload staging.
         */
        void background_worker_loop();

        /**
         * @brief Background worker loop executing proactive self-signed generation ahead of deadline.
         */
        void run_self_signed_worker_loop();

        /**
         * @brief Background worker loop polling certificate and key files and pre-staging validated reloads.
         */
        void run_file_backed_worker_loop();

        /**
         * @brief Query the host operating system's configured network hostname.
         * @returns Discovered system hostname string, or "localhost" if query fails.
         */
        [[nodiscard]] static std::string detect_system_hostname();

        /**
         * @brief Internal helper to generate a complete in-memory credential pair.
         * @param hostname Subject Alternative Name hostname.
         * @param creation_time Timestamp of generation.
         * @param validity Validity duration in seconds.
         * @returns Fully populated TransportLayerSecurityCredentials instance.
         */
        [[nodiscard]] static std::shared_ptr<TransportLayerSecurityCredentials const> generate_in_memory(std::string const &hostname, std::chrono::steady_clock::time_point creation_time, std::chrono::seconds validity);

        /**
         * @brief Load and strictly validate a PEM certificate chain and private key from disk.
         * @param certificate_path Filesystem path to PEM certificate or fullchain file.
         * @param private_key_path Filesystem path to PEM private key file.
         * @param creation_time Monotonic timestamp associated with this load pass.
         * @returns Validated TransportLayerSecurityCredentials instance.
         * @throws std::runtime_error If files are unreadable, malformed, expired, or key-mismatched.
         */
        [[nodiscard]] static std::shared_ptr<TransportLayerSecurityCredentials const> load_and_validate_from_files(std::filesystem::path const &certificate_path, std::filesystem::path const &private_key_path, std::chrono::steady_clock::time_point creation_time);

    public:
        /**
         * @brief Construct TLS credential manager in memory with auto-detected host, 14-day validity, and 7-day rotation interval.
         */
        TransportLayerSecurityCertificate();

        /**
         * @brief Construct TLS credential manager with custom hostname, X.509 validity duration, and rotation interval.
         * @param hostname Subject Alternative Name hostname or IP address.
         * @param validity_duration Total X.509 certificate validity lifetime duration in seconds (default 14 days).
         * @param rotation_interval Proactive rotation cadence in seconds (zero selects half of validity_duration).
         */
        explicit TransportLayerSecurityCertificate(std::string const &hostname, std::chrono::seconds const validity_duration = std::chrono::hours((24 * 14)), std::chrono::seconds const rotation_interval = std::chrono::seconds(0));

        /**
         * @brief Construct TLS credential manager backed by external PEM certificate chain and private key files.
         * @param certificate_path Filesystem path to PEM leaf or fullchain certificate.
         * @param private_key_path Filesystem path to PEM private key.
         * @param file_poll_interval Background file metadata polling interval (default 60 seconds).
         * @throws std::runtime_error If either file is missing, invalid, expired, or key-mismatched.
         */
        explicit TransportLayerSecurityCertificate(std::filesystem::path const &certificate_path, std::filesystem::path const &private_key_path, std::chrono::milliseconds const file_poll_interval = std::chrono::seconds(60));

        /**
         * @brief Destruct manager and join background worker thread.
         */
        ~TransportLayerSecurityCertificate();

        /**
         * @brief Deleted copy constructor.
         */
        TransportLayerSecurityCertificate(TransportLayerSecurityCertificate const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        TransportLayerSecurityCertificate &operator=(TransportLayerSecurityCertificate const &) = delete;

        /**
         * @brief Move constructor.
         * @param other Source instance to move from.
         * @throws std::runtime_error If background worker thread creation fails.
         */
        TransportLayerSecurityCertificate(TransportLayerSecurityCertificate &&other);

        /**
         * @brief Move assignment operator.
         * @param other Source instance to move from.
         * @returns Reference to this instance.
         * @throws std::runtime_error If background worker thread creation fails.
         */
        TransportLayerSecurityCertificate &operator=(TransportLayerSecurityCertificate &&other);

        /**
         * @brief Get currently active PEM certificate string in memory.
         * @returns Reference to certificate PEM string.
         */
        [[nodiscard]] std::string const &certificate_pem() const noexcept;

        /**
         * @brief Get currently active PEM private key string in memory.
         * @returns Reference to private key PEM string.
         */
        [[nodiscard]] std::string const &private_key_pem() const noexcept;

        /**
         * @brief Get shared pointer to currently active TLS credentials.
         * @returns Shared pointer to immutable active credentials.
         */
        [[nodiscard]] std::shared_ptr<TransportLayerSecurityCredentials const> active_credentials() const noexcept;

        /**
         * @brief Check if active certificate has reached its rotation threshold or has pre-staged file-backed credentials ready.
         * @param current_time Monotonic clock time point.
         * @returns True if rotation swap is ready, false otherwise.
         */
        [[nodiscard]] bool needs_rotation(std::chrono::steady_clock::time_point const current_time) const noexcept;

        /**
         * @brief Wake the background worker to perform an immediate off-thread file check in FILE_BACKED mode.
         */
        void request_reload() noexcept;

        /**
         * @brief Swap in pre-staged credentials in O(1) on the reactor thread, with fallback load when unstaged.
         * @param current_time Monotonic clock time point.
         * @returns True if credentials changed and rotated successfully, false otherwise.
         * @throws std::runtime_error If self-signed certificate or private key generation fails.
         */
        bool rotate(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Get currently configured hostname.
         * @returns Hostname string.
         */
        [[nodiscard]] std::string const &hostname() const noexcept;

        /**
         * @brief Get configured X.509 certificate validity lifetime.
         * @returns Validity duration in seconds.
         */
        [[nodiscard]] std::chrono::seconds validity_duration() const noexcept;

        /**
         * @brief Get configured server rotation interval.
         * @returns Rotation interval in seconds.
         */
        [[nodiscard]] std::chrono::seconds rotation_interval() const noexcept;

        /**
         * @brief Query whether ephemeral in-memory self-signed credentials are active.
         * @returns True if self-signed mode is active, false if file-backed external credentials are active.
         */
        [[nodiscard]] bool is_self_signed() const noexcept;

        /**
         * @brief Get configured PEM certificate chain file path (empty in self-signed mode).
         * @returns Reference to the certificate path.
         */
        [[nodiscard]] std::filesystem::path const &certificate_path() const noexcept;

        /**
         * @brief Get configured PEM private key file path (empty in self-signed mode).
         * @returns Reference to the private key path.
         */
        [[nodiscard]] std::filesystem::path const &private_key_path() const noexcept;

        /**
         * @brief Check whether active credentials are missing or have reached their X.509 notAfter expiration timestamp.
         * @param current_epoch_time Current UTC epoch timestamp in seconds to evaluate against notAfter.
         * @returns True if credentials are expired or absent, false otherwise.
         */
        [[nodiscard]] bool is_expired(std::time_t const current_epoch_time = std::time(nullptr)) const noexcept;

        /**
         * @brief Snapshot active SHA-256 leaf certificate fingerprint.
         * @returns Active SHA-256 leaf fingerprint, or std::nullopt when absent.
         */
        [[nodiscard]] std::optional<CertificateSha256Hash> active_certificate_hash() const noexcept;
    };
} // namespace sss::communication
