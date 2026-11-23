#pragma once

#include <chrono>

#if !defined(SSS_DISABLE_CONCURRENCY)
#include <condition_variable>
#endif

namespace sss::communication
{
    /**
     * @brief No-operation synchronization primitive satisfying C++ BasicLockable and Lockable concepts.
     *
     * Eliminates synchronization overhead in single-threaded environments while maintaining
     * compatibility with standard locking wrappers such as std::lock_guard and std::unique_lock.
     */
    class NullMutex
    {
    public:
        /**
         * @brief Construct a new NullMutex instance.
         */
        constexpr NullMutex() noexcept = default;

        /**
         * @brief Destroy the NullMutex instance.
         */
        ~NullMutex() noexcept = default;

        NullMutex(NullMutex const &) = delete;
        NullMutex &operator=(NullMutex const &) = delete;
        NullMutex(NullMutex &&) = delete;
        NullMutex &operator=(NullMutex &&) = delete;

        /**
         * @brief Acquire the lock (no-operation).
         */
        constexpr void lock() const noexcept
        {
        }

        /**
         * @brief Attempt to acquire the lock (always succeeds).
         * @returns True always.
         */
        [[nodiscard]] constexpr bool try_lock() const noexcept
        {
            return true;
        }

        /**
         * @brief Release the lock (no-operation).
         */
        constexpr void unlock() const noexcept
        {
        }
    };

    /**
     * @brief No-operation condition variable satisfying wait and notify semantics in single-threaded runtimes.
     */
    class NullConditionVariable
    {
    public:
        /**
         * @brief Construct a new NullConditionVariable instance.
         */
        constexpr NullConditionVariable() noexcept = default;

        /**
         * @brief Destroy the NullConditionVariable instance.
         */
        ~NullConditionVariable() noexcept = default;

        NullConditionVariable(NullConditionVariable const &) = delete;
        NullConditionVariable &operator=(NullConditionVariable const &) = delete;
        NullConditionVariable(NullConditionVariable &&) = delete;
        NullConditionVariable &operator=(NullConditionVariable &&) = delete;

        /**
         * @brief Notify one waiting thread (no-operation).
         */
        constexpr void notify_one() noexcept
        {
        }

        /**
         * @brief Notify all waiting threads (no-operation).
         */
        constexpr void notify_all() noexcept
        {
        }

        /**
         * @brief Wait without blocking in single-threaded runtimes.
         * @tparam LockType Lock wrapper type.
         * @param lock Lock reference (unused).
         */
        template <typename LockType> void wait(LockType &lock) noexcept
        {
            (void)lock;
        }

        /**
         * @brief Wait on predicate without blocking in single-threaded runtimes.
         * @tparam LockType Lock wrapper type.
         * @tparam PredicateType Predicate callable type.
         * @param lock Lock reference (unused).
         * @param predicate Predicate to evaluate.
         */
        template <typename LockType, typename PredicateType> void wait(LockType &lock, PredicateType predicate)
        {
            (void)lock;
            (void)predicate();
        }

#if !defined(SSS_DISABLE_CONCURRENCY)
        /**
         * @brief Wait for duration without blocking in single-threaded runtimes.
         * @tparam LockType Lock wrapper type.
         * @tparam RepType Duration representation type.
         * @tparam PeriodType Duration period ratio type.
         * @param lock Lock reference (unused).
         * @param duration Maximum wait duration (unused).
         * @returns std::cv_status::timeout unconditionally.
         */
        template <typename LockType, typename RepType, typename PeriodType> [[nodiscard]] std::cv_status wait_for(LockType &lock, std::chrono::duration<RepType, PeriodType> const &duration) noexcept
        {
            (void)lock;
            (void)duration;
            return std::cv_status::timeout;
        }
#endif

        /**
         * @brief Wait for a duration or predicate without blocking in single-threaded runtimes.
         * @tparam LockType Lock wrapper type.
         * @tparam RepType Duration representation type.
         * @tparam PeriodType Duration period ratio type.
         * @tparam PredicateType Predicate callable type.
         * @param lock Lock reference (unused).
         * @param duration Maximum wait duration (unused).
         * @param predicate Predicate to evaluate.
         * @returns Result of predicate evaluation.
         */
        template <typename LockType, typename RepType, typename PeriodType, typename PredicateType> bool wait_for(LockType &lock, std::chrono::duration<RepType, PeriodType> const &duration, PredicateType predicate)
        {
            (void)lock;
            (void)duration;
            return predicate();
        }
    };
} // namespace sss::communication
