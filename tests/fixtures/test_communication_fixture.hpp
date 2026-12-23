#pragma once

#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>

#include "../communication_test_access.hpp"
#include "../unit_test_fixture.hpp"

namespace sss::communication
{
    /**
     * @brief Standardized test fixture providing an initialized TestCommunicationManager.
     */
    class TestCommunicationFixture : public ::testing::Test
    {
    protected:
        std::filesystem::path m_configuration_path;
        std::unique_ptr<TestCommunicationManager> m_communication_manager;

        void SetUp() override
        {
            static std::atomic<uint16_t> port_counter{27400};
            uint16_t const port = port_counter.fetch_add(1);
            std::filesystem::path const temporary_directory = (std::filesystem::temp_directory_path() / "sss_tests");
            std::filesystem::create_directories(temporary_directory);
            this->m_configuration_path = (temporary_directory / ("test_config_" + std::to_string(port) + ".yaml"));

            std::ofstream configuration_file(this->m_configuration_path);
            configuration_file << "listen_port: " << port << "\n";
            configuration_file << "listen_address: \"0.0.0.0\"\n";
            configuration_file << "known_peers: []\n";
            configuration_file << "unknown_peers:\n";
            configuration_file << "  allowed: true\n";
            configuration_file << "prefer_shared_memory: true\n";
            configuration_file << "tuning:\n";
            configuration_file << "  arena_size_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
            configuration_file << "  buffer_size_bytes: 65536\n";
            configuration_file << "  maximum_heap_overflow_bytes: " << (16ULL * 1024ULL * 1024ULL) << "\n";
            configuration_file << "  maximum_message_size_bytes: " << (4ULL * 1024ULL * 1024ULL) << "\n";
            configuration_file << "  maximum_outbound_queue_depth: 4096\n";
            configuration_file << "  maximum_orphaned_packets_per_peer: 64\n";
            configuration_file << "  maximum_pending_packets_per_peer: 1024\n";
            configuration_file.close();

            this->m_communication_manager = std::make_unique<TestCommunicationManager>(this->m_configuration_path);
        }

        void TearDown() override
        {
            this->m_communication_manager.reset();
            std::error_code error_code;
            std::filesystem::remove(this->m_configuration_path, error_code);
        }
    };
} // namespace sss::communication
