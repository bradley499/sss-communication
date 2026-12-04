#pragma once

#include <cstdint>
#include <mutex>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Lockable queue collecting retired MeshCore buffer lease tokens from off-thread deleters
     *        so Message and MessageDescriptor destructors never touch MeshCore's mutex directly.
     */
    struct RetiredBufferTokenQueue
    {
        /**
         * @brief Mutex serializing off-thread token pushes and batch drain swaps.
         */
        std::mutex mutex{};

        /**
         * @brief Accumulated buffer lease tokens awaiting release inside MeshCore.
         */
        std::vector<uint64_t> tokens{};
    };
} // namespace sss::communication
