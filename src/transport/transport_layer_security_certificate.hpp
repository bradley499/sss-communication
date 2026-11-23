#pragma once

#include "utility/concurrency.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace sss::communication
{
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
         * @brief Monotonic clock time point when credentials were created.
         */
        std::chrono::steady_clock::time_point creation_time;

        /**
         * @brief Validity duration in seconds.
         */
        std::chrono::seconds validity_duration;
    };

    /**
     * @brief Self-signed in-memory TLS credential manager with proactive double-buffered pre-rotation.
     */
    class TransportLayerSecurityCertificate
    {
    private:
        /**
         * @brief Hostname or domain for certificate subject alternative names.
         */
        std::string m_hostname;

        /**
         * @brief Certificate validity lifetime (default 7 days).
         */
        std::chrono::seconds m_validity_duration;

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
        mutable concurrency::Mutex m_stage_mutex;

        /**
         * @brief Condition variable to wake background worker thread.
         */
        concurrency::ConditionVariable m_worker_condition_variable;

        /**
         * @brief Flag indicating background worker thread must terminate.
         */
        std::atomic<bool> m_stop_worker;

        /**
         * @brief Background pre-computation worker thread.
         */
        std::thread m_worker_thread;

        /**
         * @brief Background worker loop executing proactive generation ahead of deadline.
         */
        void background_worker_loop();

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

    public:
        /**
         * @brief Construct TLS credential manager in memory with auto-detected host and 7-day validity.
         */
        TransportLayerSecurityCertificate();

        /**
         * @brief Construct TLS credential manager with custom hostname and validity duration.
         * @param hostname Subject Alternative Name hostname or IP address.
         * @param validity_duration Certificate validity lifetime duration in seconds.
         */
        explicit TransportLayerSecurityCertificate(std::string const &hostname, std::chrono::seconds const validity_duration = std::chrono::hours(24 * 7));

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
         * @brief Check if active certificate has reached or exceeded its rotation threshold.
         * @param current_time Monotonic clock time point.
         * @returns True if rotation is required, false otherwise.
         */
        [[nodiscard]] bool needs_rotation(std::chrono::steady_clock::time_point const current_time) const noexcept;

        /**
         * @brief Perform O(1) atomic rotation swap on the reactor thread (< 1 microsecond).
         * @param current_time Monotonic clock time point.
         * @returns True if rotated successfully, false otherwise.
         * @throws std::runtime_error If certificate or private key generation fails.
         */
        bool rotate(std::chrono::steady_clock::time_point const current_time);

        /**
         * @brief Get currently configured hostname.
         * @returns Hostname string.
         */
        [[nodiscard]] std::string const &hostname() const noexcept;
    };
} // namespace sss::communication
