#pragma once

#include <cstddef>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Default preallocated circular queue capacity.
     */
    constexpr std::size_t DEFAULT_CIRCULAR_QUEUE_CAPACITY = 64;

    /**
     * @brief Minimum allocation capacity floor when growing or initializing.
     */
    constexpr std::size_t MINIMUM_CIRCULAR_QUEUE_CAPACITY = 16;

    /**
     * @brief Multiplier factor when expanding queue storage capacity.
     */
    constexpr std::size_t CAPACITY_GROWTH_FACTOR = 2;

    /**
     * @brief Maximum capacity ceiling for a circular FIFO queue (1048576 elements).
     */
    constexpr std::size_t MAXIMUM_CIRCULAR_QUEUE_CAPACITY = 1048576;

    /**
     * @brief Increment step size for index advancement.
     */
    constexpr std::size_t CIRCULAR_QUEUE_INDEX_INCREMENT = 1;

    /**
     * @brief Preallocated circular FIFO queue supporting in-place element removal.
     * @tparam ElementType Type of elements stored in the queue.
     */
    template <typename ElementType> class CircularFifoQueue
    {
        static_assert(std::is_nothrow_move_constructible_v<ElementType>, "ElementType must be nothrow move constructible");
        static_assert(std::is_nothrow_move_assignable_v<ElementType>, "ElementType must be nothrow move assignable");
        static_assert(std::is_nothrow_destructible_v<ElementType>, "ElementType must be nothrow destructible");

    private:
        /**
         * @brief Vector of preallocated storage slots for elements.
         */
        std::vector<std::optional<ElementType>> m_storage;

        /**
         * @brief Maximum storage capacity of the circular queue.
         */
        std::size_t m_capacity;

        /**
         * @brief Index of the oldest element at the front of the queue.
         */
        std::size_t m_head_index;

        /**
         * @brief Index where the next element will be written at the back.
         */
        std::size_t m_tail_index;

        /**
         * @brief Count of active elements currently contained in the queue.
         */
        std::size_t m_size;

        /**
         * @brief Double the storage capacity when queue becomes full.
         */
        void grow_capacity()
        {
            if (this->m_capacity >= MAXIMUM_CIRCULAR_QUEUE_CAPACITY)
                throw std::overflow_error("CircularFifoQueue capacity ceiling reached");

            std::size_t new_capacity = ((this->m_capacity == 0) ? MINIMUM_CIRCULAR_QUEUE_CAPACITY : (this->m_capacity * CAPACITY_GROWTH_FACTOR));
            if (new_capacity > MAXIMUM_CIRCULAR_QUEUE_CAPACITY)
                new_capacity = MAXIMUM_CIRCULAR_QUEUE_CAPACITY;
            if (new_capacity <= this->m_capacity)
                throw std::overflow_error("CircularFifoQueue capacity overflow");

            std::vector<std::optional<ElementType>> new_storage(new_capacity);

            if (this->m_capacity > 0)
            {
                std::size_t read_index = this->m_head_index;
                for (std::size_t write_index = 0; write_index < this->m_size; ++write_index)
                {
                    new_storage[write_index] = std::move(this->m_storage[read_index]);
                    read_index = ((read_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
                }
            }

            this->m_storage = std::move(new_storage);
            this->m_capacity = new_capacity;
            this->m_head_index = 0;
            this->m_tail_index = this->m_size;
        }

    public:
        /**
         * @brief Construct an empty circular queue with specified initial capacity.
         * @param initial_capacity Initial element capacity.
         */
        explicit CircularFifoQueue(std::size_t const initial_capacity = DEFAULT_CIRCULAR_QUEUE_CAPACITY)
            : m_storage(0),
              m_capacity(0),
              m_head_index(0),
              m_tail_index(0),
              m_size(0)
        {
            if (initial_capacity > MAXIMUM_CIRCULAR_QUEUE_CAPACITY)
                throw std::invalid_argument("initial_capacity exceeds MAXIMUM_CIRCULAR_QUEUE_CAPACITY");
            std::size_t const effective_capacity = ((initial_capacity > 0) ? initial_capacity : MINIMUM_CIRCULAR_QUEUE_CAPACITY);
            this->m_storage.resize(effective_capacity);
            this->m_capacity = effective_capacity;
        }

        /**
         * @brief Destroy queue and release all elements.
         */
        ~CircularFifoQueue() = default;

        /**
         * @brief Move constructor.
         * @param other Source queue to move from.
         */
        CircularFifoQueue(CircularFifoQueue &&other) noexcept
            : m_storage(std::move(other.m_storage)),
              m_capacity(other.m_capacity),
              m_head_index(other.m_head_index),
              m_tail_index(other.m_tail_index),
              m_size(other.m_size)
        {
            other.m_storage.clear();
            other.m_capacity = 0;
            other.m_head_index = 0;
            other.m_tail_index = 0;
            other.m_size = 0;
        }

        /**
         * @brief Move assignment operator.
         * @param other Source queue to move from.
         * @returns Reference to this queue.
         */
        CircularFifoQueue &operator=(CircularFifoQueue &&other) noexcept
        {
            if (this != &other)
            {
                this->m_storage = std::move(other.m_storage);
                this->m_capacity = other.m_capacity;
                this->m_head_index = other.m_head_index;
                this->m_tail_index = other.m_tail_index;
                this->m_size = other.m_size;

                other.m_storage.clear();
                other.m_capacity = 0;
                other.m_head_index = 0;
                other.m_tail_index = 0;
                other.m_size = 0;
            }
            return *this;
        }

        /**
         * @brief Copy constructor.
         * @param other Source queue to copy from.
         */
        CircularFifoQueue(CircularFifoQueue const &other) = default;

        /**
         * @brief Copy assignment operator.
         * @param other Source queue to copy from.
         * @returns Reference to this queue.
         */
        CircularFifoQueue &operator=(CircularFifoQueue const &other) = default;

        /**
         * @brief Push an element to the back of the queue.
         * @param element Element value to insert.
         */
        void push_back(ElementType const &element)
        {
            if (this->m_size >= this->m_capacity)
                this->grow_capacity();

            this->m_storage[this->m_tail_index].emplace(element);
            this->m_tail_index = ((this->m_tail_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            ++this->m_size;
        }

        /**
         * @brief Push an rvalue element to the back of the queue by moving.
         * @param element Rvalue element to move into the queue.
         */
        void push_back(ElementType &&element)
        {
            if (this->m_size >= this->m_capacity)
                this->grow_capacity();

            this->m_storage[this->m_tail_index].emplace(std::move(element));
            this->m_tail_index = ((this->m_tail_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            ++this->m_size;
        }

        /**
         * @brief Pop the oldest element from the front of the queue.
         * @returns Moved element from the front.
         * @throws std::runtime_error If queue is empty.
         */
        ElementType pop_front()
        {
            if (this->m_size == 0)
                throw std::runtime_error("Cannot pop from an empty circular queue");

            ElementType element = std::move(*this->m_storage[this->m_head_index]);
            this->m_storage[this->m_head_index].reset();
            this->m_head_index = ((this->m_head_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            --this->m_size;
            return element;
        }

        /**
         * @brief Access the oldest element at the front of the queue.
         * @returns Reference to front element.
         * @throws std::runtime_error If queue is empty.
         */
        [[nodiscard]] ElementType &front()
        {
            if (this->m_size == 0)
                throw std::runtime_error("Cannot inspect front of an empty circular queue");
            return *this->m_storage[this->m_head_index];
        }

        /**
         * @brief Access the oldest element at the front of the queue (const overload).
         * @returns Const reference to front element.
         * @throws std::runtime_error If queue is empty.
         */
        [[nodiscard]] ElementType const &front() const
        {
            if (this->m_size == 0)
                throw std::runtime_error("Cannot inspect front of an empty circular queue");
            return *this->m_storage[this->m_head_index];
        }

        /**
         * @brief Check whether the queue contains zero elements.
         * @returns True if empty, false otherwise.
         */
        [[nodiscard]] bool empty() const noexcept
        {
            return (this->m_size == 0);
        }

        /**
         * @brief Get the current number of elements contained in the queue.
         * @returns Active element count.
         */
        [[nodiscard]] std::size_t size() const noexcept
        {
            return this->m_size;
        }

        /**
         * @brief Get the current allocated capacity of the queue.
         * @returns Allocated capacity count.
         */
        [[nodiscard]] std::size_t capacity() const noexcept
        {
            return this->m_capacity;
        }

        /**
         * @brief Clear all elements from the queue and reset pointers.
         */
        void clear() noexcept
        {
            if (this->m_capacity == 0)
            {
                this->m_size = 0;
                this->m_head_index = 0;
                this->m_tail_index = 0;
                return;
            }

            while (this->m_size > 0)
            {
                this->m_storage[this->m_head_index].reset();
                this->m_head_index = ((this->m_head_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
                --this->m_size;
            }
            this->m_head_index = 0;
            this->m_tail_index = 0;
        }

        /**
         * @brief Remove all elements matching a predicate in-place.
         * @tparam Predicate Callable accepting ElementType const & and returning bool.
         * @param predicate Predicate returning true for elements to remove.
         * @returns Count of removed elements.
         */
        template <typename Predicate> std::size_t remove_if(Predicate const &predicate)
        {
            if (this->m_size == 0)
                return 0;

            std::size_t read_index = this->m_head_index;
            std::size_t write_index = this->m_head_index;
            std::size_t const original_size = this->m_size;
            std::size_t kept_count = 0;

            for (std::size_t iteration = 0; iteration < original_size; ++iteration)
            {
                if (this->m_storage[read_index].has_value())
                {
                    if (predicate(*this->m_storage[read_index]))
                    {
                        this->m_storage[read_index].reset();
                    }
                    else
                    {
                        if (write_index != read_index)
                        {
                            this->m_storage[write_index] = std::move(this->m_storage[read_index]);
                            this->m_storage[read_index].reset();
                        }
                        write_index = ((write_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
                        ++kept_count;
                    }
                }
                read_index = ((read_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            }

            this->m_tail_index = write_index;
            this->m_size = kept_count;
            return (original_size - kept_count);
        }

        /**
         * @brief Find the first element satisfying a predicate without removing it.
         * @tparam Predicate Callable accepting ElementType const & and returning bool.
         * @param predicate Predicate function returning true for target element.
         * @returns Optional containing copy of element, or empty optional if not found.
         */
        template <typename Predicate> [[nodiscard]] std::optional<ElementType> find_first_if(Predicate const &predicate) const
        {
            if (this->m_size == 0)
                return std::nullopt;

            std::size_t read_index = this->m_head_index;
            for (std::size_t iteration_count = 0; iteration_count < this->m_size; ++iteration_count)
            {
                if (this->m_storage[read_index].has_value() && predicate(*this->m_storage[read_index]))
                    return *this->m_storage[read_index];

                read_index = ((read_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            }
            return std::nullopt;
        }

        /**
         * @brief Remove and return the first element satisfying a predicate.
         * @tparam Predicate Callable accepting ElementType const & and returning bool.
         * @param predicate Predicate function returning true for target element.
         * @returns Optional containing popped element, or empty optional if not found.
         */
        template <typename Predicate> std::optional<ElementType> pop_first_if(Predicate const &predicate)
        {
            if (this->m_size == 0)
                return std::nullopt;

            std::size_t read_index = this->m_head_index;
            std::size_t target_index = this->m_capacity;

            for (std::size_t iteration_count = 0; iteration_count < this->m_size; ++iteration_count)
            {
                if (this->m_storage[read_index].has_value() && predicate(*this->m_storage[read_index]))
                {
                    target_index = read_index;
                    break;
                }
                read_index = ((read_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            }

            if (target_index >= this->m_capacity)
                return std::nullopt;

            ElementType extracted_element = std::move(*this->m_storage[target_index]);
            this->m_storage[target_index].reset();

            if (target_index == this->m_head_index)
            {
                this->m_head_index = ((this->m_head_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
                --this->m_size;
                return extracted_element;
            }

            std::size_t current_index = target_index;
            std::size_t next_index = ((current_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);

            while (next_index != this->m_tail_index)
            {
                this->m_storage[current_index] = std::move(this->m_storage[next_index]);
                this->m_storage[next_index].reset();
                current_index = next_index;
                next_index = ((next_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            }

            this->m_tail_index = current_index;
            --this->m_size;
            return extracted_element;
        }

        /**
         * @brief Visit all active elements in FIFO order without removing them.
         * @tparam Visitor Callable accepting ElementType const &.
         * @param visitor Visitor callback invoked for each element in the queue.
         */
        template <typename Visitor> void for_each(Visitor const &visitor) const
        {
            if (this->m_size == 0)
                return;

            std::size_t read_index = this->m_head_index;
            for (std::size_t iteration_count = 0; iteration_count < this->m_size; ++iteration_count)
            {
                if (this->m_storage[read_index].has_value())
                    visitor(*this->m_storage[read_index]);

                read_index = ((read_index + CIRCULAR_QUEUE_INDEX_INCREMENT) % this->m_capacity);
            }
        }
    };
} // namespace sss::communication
