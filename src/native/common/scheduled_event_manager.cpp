#include "common/scheduled_event_manager.hpp"

#include <algorithm>
#include <stdexcept>

namespace
{
    struct PendingCallbackInvocation
    {
        std::function<void(std::chrono::steady_clock::time_point const &)> callback;
        std::chrono::steady_clock::time_point execution_time;
        std::shared_ptr<std::atomic<bool>> is_cancelled;
    };
} // namespace

namespace sss::utility
{
    ScheduledEventManager::ScheduledEventManager()
        : m_events()
    {
    }

    void ScheduledEventManager::schedule_periodic(std::chrono::milliseconds const interval, std::function<void(std::chrono::steady_clock::time_point const &)> callback)
    {
        if (interval <= std::chrono::milliseconds(0))
            throw std::invalid_argument("ScheduledEventManager: interval must be greater than zero.");

        if (callback == nullptr)
            throw std::invalid_argument("ScheduledEventManager: callback must not be empty.");

        ScheduledEvent new_event;
        new_event.interval = interval;
        new_event.deadline = (std::chrono::steady_clock::now() + interval);
        new_event.callback = std::move(callback);
        new_event.is_cancelled = std::make_shared<std::atomic<bool>>(false);

        this->m_events.push_back(std::move(new_event));
        this->sort_events();
    }

    std::size_t ScheduledEventManager::dispatch_due_events(std::chrono::steady_clock::time_point const &current_time)
    {
        std::vector<PendingCallbackInvocation> callbacks_to_invoke;
        for (ScheduledEvent &event : this->m_events)
        {
            if (event.deadline <= current_time)
            {
                if (event.callback != nullptr)
                    callbacks_to_invoke.push_back({event.callback, current_time, event.is_cancelled});
                if (event.interval > std::chrono::milliseconds(0))
                {
                    auto const elapsed_duration = (current_time - event.deadline);
                    uint64_t const step_count = (static_cast<uint64_t>((elapsed_duration / event.interval)) + 1);
                    event.deadline += (event.interval * step_count);
                }
            }
        }

        this->sort_events();

        std::size_t invoked_callback_count = 0;
        std::exception_ptr first_exception = nullptr;
        for (auto const &callback_entry : callbacks_to_invoke)
        {
            if ((callback_entry.is_cancelled == nullptr) || !callback_entry.is_cancelled->load())
            {
                try
                {
                    callback_entry.callback(callback_entry.execution_time);
                    ++invoked_callback_count;
                }
                catch (...)
                {
                    if (first_exception == nullptr)
                        first_exception = std::current_exception();
                }
            }
        }

        if (first_exception != nullptr)
            std::rethrow_exception(first_exception);

        return invoked_callback_count;
    }

    std::optional<std::chrono::steady_clock::time_point> ScheduledEventManager::next_due_deadline() const noexcept
    {
        if (this->m_events.empty())
            return std::nullopt;
        return this->m_events.front().deadline;
    }

    bool ScheduledEventManager::is_empty() const noexcept
    {
        return this->m_events.empty();
    }

    std::size_t ScheduledEventManager::size() const noexcept
    {
        return this->m_events.size();
    }

    void ScheduledEventManager::clear() noexcept
    {
        for (auto &event : this->m_events)
            if (event.is_cancelled != nullptr)
                event.is_cancelled->store(true);
        this->m_events.clear();
    }

    void ScheduledEventManager::sort_events() noexcept
    {
        std::sort(this->m_events.begin(), this->m_events.end(),
                  [](ScheduledEvent const &left_event, ScheduledEvent const &right_event) noexcept
                  {
                      return (left_event.deadline < right_event.deadline);
                  });
    }
} // namespace sss::utility
