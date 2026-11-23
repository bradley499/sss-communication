#pragma once

#include "utility/concurrency.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace sss::utility
{
    /**
     * @brief Represents a periodic scheduled event descriptor.
     */
    struct ScheduledEvent
    {
        /**
         * @brief Repetition interval for periodic execution.
         */
        std::chrono::milliseconds interval;

        /**
         * @brief Next monotonic deadline when the event callback executes.
         */
        std::chrono::steady_clock::time_point deadline;

        /**
         * @brief Callback function invoked when the deadline arrives.
         */
        std::function<void(std::chrono::steady_clock::time_point const &)> callback;

        /**
         * @brief Shared cancellation flag ensuring thread-safe invocation aborts.
         */
        std::shared_ptr<std::atomic<bool>> is_cancelled;
    };

    /**
     * @brief Manages periodic time-based scheduled tasks and execution deadlines.
     */
    class ScheduledEventManager
    {
    public:
        /**
         * @brief Construct an empty scheduled event manager.
         */
        explicit ScheduledEventManager();

        /**
         * @brief Destructor.
         */
        ~ScheduledEventManager() = default;

        ScheduledEventManager(ScheduledEventManager const &) = delete;
        ScheduledEventManager &operator=(ScheduledEventManager const &) = delete;

        /**
         * @brief Schedule a periodic event.
         * @param interval Repetition interval between invocations.
         * @param callback Function invoked when the event deadline arrives.
         * @throws std::invalid_argument If the interval is less than or equal to zero or callback is empty.
         */
        void schedule_periodic(std::chrono::milliseconds const interval, std::function<void(std::chrono::steady_clock::time_point const &)> callback);

        /**
         * @brief Dispatch all events whose deadline is earlier than or equal to current time.
         * @param current_time Current monotonic timestamp.
         * @returns Number of events executed during this dispatch pass.
         * @throws Any exception thrown by an event callback after completing dispatch for all due events.
         */
        std::size_t dispatch_due_events(std::chrono::steady_clock::time_point const &current_time);

        /**
         * @brief Get earliest deadline of any currently scheduled event.
         * @returns Optional timestamp of next deadline, or std::nullopt if no events are scheduled.
         */
        [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> next_due_deadline() const noexcept;

        /**
         * @brief Check whether any events are scheduled.
         * @returns True if event queue is empty, false otherwise.
         */
        [[nodiscard]] bool is_empty() const noexcept;

        /**
         * @brief Get count of currently scheduled events.
         * @returns Number of scheduled events.
         */
        [[nodiscard]] std::size_t size() const noexcept;

        /**
         * @brief Clear all scheduled events.
         */
        void clear() noexcept;

    private:
        /**
         * @brief Sort scheduled events in ascending order of execution deadline.
         */
        void sort_events() noexcept;

        /**
         * @brief Mutex protecting concurrent access to scheduled events collections.
         */
        mutable communication::concurrency::Mutex m_mutex;

        /**
         * @brief Collection of active scheduled events ordered by deadline.
         */
        std::vector<ScheduledEvent> m_events;
    };
} // namespace sss::utility
