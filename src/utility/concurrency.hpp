#pragma once

#include "utility/null_mutex.hpp"

#include <mutex>

#if !defined(SSS_DISABLE_CONCURRENCY)
#include <condition_variable>
#endif

namespace sss::communication::concurrency
{
#if defined(SSS_DISABLE_CONCURRENCY)
    /**
     * @brief No-op mutex alias used when concurrency synchronization is disabled.
     */
    using Mutex = NullMutex;

    /**
     * @brief No-op recursive mutex alias used when concurrency synchronization is disabled.
     */
    using RecursiveMutex = NullMutex;

    /**
     * @brief No-op condition variable alias used when concurrency synchronization is disabled.
     */
    using ConditionVariable = NullConditionVariable;
#else
    /**
     * @brief Standard mutex alias for thread synchronization.
     */
    using Mutex = std::mutex;

    /**
     * @brief Standard recursive mutex alias for reentrant thread synchronization.
     */
    using RecursiveMutex = std::recursive_mutex;

    /**
     * @brief Standard condition variable alias supporting any lockable mutex type.
     */
    using ConditionVariable = std::condition_variable_any;
#endif
} // namespace sss::communication::concurrency
