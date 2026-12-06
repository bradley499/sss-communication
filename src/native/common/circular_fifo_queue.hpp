#pragma once

#include <cassert>
#include <cstddef>
#include <limits>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Default initial capacity for circular FIFO queues.
     */
    constexpr std::size_t DEFAULT_CIRCULAR_QUEUE_CAPACITY = 64;

    /**
     * @brief Minimum positive capacity enforced by circular FIFO queues.
     */
    constexpr std::size_t MINIMUM_CIRCULAR_QUEUE_CAPACITY = 16;

    /**
     * @brief Multiplication factor used when resizing full circular FIFO queues.
     */
    constexpr std::size_t CAPACITY_GROWTH_FACTOR = 2;

    /**
     * @brief Maximum permitted capacity for circular FIFO queues to avoid excessive memory growth.
     */
    constexpr std::size_t MAXIMUM_CIRCULAR_QUEUE_CAPACITY = 1048576;

    /**
     * @brief Single-allocation contiguous ring buffer FIFO queue with dynamic growth and selective filtering.
     * @tparam ElementType Type of queued elements; move operations must be noexcept.
     */
    template <typename ElementType> class CircularFifoQueue
    {
        static_assert(std::is_nothrow_move_constructible_v<ElementType>, "CircularFifoQueue ElementType must be nothrow move constructible");
        static_assert(std::is_nothrow_move_assignable_v<ElementType>, "CircularFifoQueue ElementType must be nothrow move assignable");

    private:
        /**
         * @brief Contiguous slot storage backing the ring buffer.
         */
        std::vector<std::optional<ElementType>> m_storage;

        /**
         * @brief Allocated slot count in m_storage.
         */
        std::size_t m_capacity;

        /**
         * @brief Index of the oldest occupied slot.
         */
        std::size_t m_head_index;

        /**
         * @brief Current count of occupied slots.
         */
        std::size_t m_size;

        /**
         * @brief Map a logical offset from m_head_index into a physical slot index without modulo division.
         * @param logical_offset Offset in the range [0, this->m_size].
         * @returns Wrapped slot index within [0, this->m_capacity - 1].
         */
        [[nodiscard]] std::size_t physical_index(std::size_t const logical_offset) const noexcept
        {
            std::size_t const raw_index = (this->m_head_index + logical_offset);
            return ((raw_index >= this->m_capacity) ? (raw_index - this->m_capacity) : raw_index);
        }

        /**
         * @brief Double storage capacity up to MAXIMUM_CIRCULAR_QUEUE_CAPACITY and linearize active slots.
         * @throws std::overflow_error When capacity is already at MAXIMUM_CIRCULAR_QUEUE_CAPACITY or size overflows.
         */
        void grow_capacity()
        {
            if (this->m_capacity >= MAXIMUM_CIRCULAR_QUEUE_CAPACITY)
                throw std::overflow_error("CircularFifoQueue capacity ceiling reached");

            if (this->m_capacity > (std::numeric_limits<std::size_t>::max() / CAPACITY_GROWTH_FACTOR))
                throw std::overflow_error("CircularFifoQueue capacity overflow");

            std::size_t new_capacity = ((this->m_capacity == 0) ? MINIMUM_CIRCULAR_QUEUE_CAPACITY : (this->m_capacity * CAPACITY_GROWTH_FACTOR));
            if (new_capacity > MAXIMUM_CIRCULAR_QUEUE_CAPACITY)
                new_capacity = MAXIMUM_CIRCULAR_QUEUE_CAPACITY;

            std::vector<std::optional<ElementType>> new_storage(new_capacity);
            for (std::size_t element_index = 0; element_index < this->m_size; ++element_index)
            {
                std::size_t const source_index = this->physical_index(element_index);
                new_storage[element_index].emplace(std::move(this->m_storage[source_index].value()));
                this->m_storage[source_index].reset();
            }

            this->m_storage = std::move(new_storage);
            this->m_capacity = new_capacity;
            this->m_head_index = 0;
        }

        /**
         * @brief Advance m_head_index by one slot without modulo division.
         */
        void advance_head() noexcept
        {
            this->m_head_index = (((this->m_head_index + 1) >= this->m_capacity) ? 0 : (this->m_head_index + 1));
        }

    public:
        /**
         * @brief Construct a CircularFifoQueue with a given initial slot capacity.
         * @param initial_capacity Requested initial slot count.
         * @throws std::invalid_argument If initial_capacity exceeds MAXIMUM_CIRCULAR_QUEUE_CAPACITY.
         */
        explicit CircularFifoQueue(std::size_t const initial_capacity = DEFAULT_CIRCULAR_QUEUE_CAPACITY)
            : m_storage(),
              m_capacity(0),
              m_head_index(0),
              m_size(0)
        {
            if (initial_capacity > MAXIMUM_CIRCULAR_QUEUE_CAPACITY)
                throw std::invalid_argument("initial_capacity exceeds MAXIMUM_CIRCULAR_QUEUE_CAPACITY");

            std::size_t const effective_capacity = ((initial_capacity > 0) ? initial_capacity : MINIMUM_CIRCULAR_QUEUE_CAPACITY);
            this->m_storage.resize(effective_capacity);
            this->m_capacity = effective_capacity;
        }

        /**
         * @brief Default destructor.
         */
        ~CircularFifoQueue() = default;

        /**
         * @brief Move-construct a CircularFifoQueue, resetting the source to an empty zero-capacity state.
         * @param other Source queue to move from.
         */
        CircularFifoQueue(CircularFifoQueue &&other) noexcept
            : m_storage(std::move(other.m_storage)),
              m_capacity(other.m_capacity),
              m_head_index(other.m_head_index),
              m_size(other.m_size)
        {
            other.m_capacity = 0;
            other.m_head_index = 0;
            other.m_size = 0;
        }

        /**
         * @brief Move-assign a CircularFifoQueue, resetting the source to an empty zero-capacity state.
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
                this->m_size = other.m_size;

                other.m_capacity = 0;
                other.m_head_index = 0;
                other.m_size = 0;
            }
            return *this;
        }

        /**
         * @brief Copy-construct a CircularFifoQueue.
         * @param other Source queue to copy from.
         */
        CircularFifoQueue(CircularFifoQueue const &other) = default;

        /**
         * @brief Copy-assign a CircularFifoQueue.
         * @param other Source queue to copy from.
         * @returns Reference to this queue.
         */
        CircularFifoQueue &operator=(CircularFifoQueue const &other) = default;

        /**
         * @brief Construct an element in place at the tail, growing capacity when full.
         * @tparam ArgumentTypes Constructor argument types for ElementType.
         * @param arguments Arguments forwarded to the ElementType constructor.
         * @throws std::overflow_error If growth exceeds MAXIMUM_CIRCULAR_QUEUE_CAPACITY.
         */
        template <typename... ArgumentTypes> void emplace_back(ArgumentTypes &&...arguments)
        {
            if (this->m_size == this->m_capacity)
                this->grow_capacity();

            std::size_t const tail_index = this->physical_index(this->m_size);
            this->m_storage[tail_index].emplace(std::forward<ArgumentTypes>(arguments)...);
            ++this->m_size;
        }

        /**
         * @brief Try to construct an element in place within current capacity without growing.
         * @tparam ArgumentTypes Constructor argument types for ElementType.
         * @param arguments Arguments forwarded to the ElementType constructor.
         * @returns True if the element fits within current capacity and was inserted, false if full.
         */
        template <typename... ArgumentTypes> [[nodiscard]] bool try_emplace_back(ArgumentTypes &&...arguments) noexcept
        {
            if (this->m_size >= this->m_capacity)
                return false;

            std::size_t const tail_index = this->physical_index(this->m_size);
            this->m_storage[tail_index].emplace(std::forward<ArgumentTypes>(arguments)...);
            ++this->m_size;
            return true;
        }

        /**
         * @brief Append a copied element to the back of the queue, growing if needed.
         * @param item Element to copy into the queue.
         * @throws std::overflow_error If growth exceeds MAXIMUM_CIRCULAR_QUEUE_CAPACITY.
         */
        void push_back(ElementType const &item)
        {
            this->emplace_back(item);
        }

        /**
         * @brief Append a moved element to the back of the queue, growing if needed.
         * @param item Element to move into the queue.
         * @throws std::overflow_error If growth exceeds MAXIMUM_CIRCULAR_QUEUE_CAPACITY.
         */
        void push_back(ElementType &&item)
        {
            this->emplace_back(std::move(item));
        }

        /**
         * @brief Try to remove and output the oldest element without throwing when empty.
         * @param output_item Destination variable receiving the moved element on success.
         * @returns True if an element was popped, false when empty.
         */
        [[nodiscard]] bool try_pop(ElementType &output_item) noexcept
        {
            if (this->m_size == 0)
                return false;

            assert(this->m_storage[this->m_head_index].has_value());
            output_item = std::move(this->m_storage[this->m_head_index].value());
            this->m_storage[this->m_head_index].reset();
            this->advance_head();
            --this->m_size;
            return true;
        }

        /**
         * @brief Remove and return the oldest element at the front of the queue.
         * @returns Moved oldest element.
         * @throws std::underflow_error If the queue is empty.
         */
        [[nodiscard]] ElementType pop_front()
        {
            if (this->m_size == 0)
                throw std::underflow_error("pop_front on empty CircularFifoQueue");

            assert(this->m_storage[this->m_head_index].has_value());
            ElementType result = std::move(this->m_storage[this->m_head_index].value());
            this->m_storage[this->m_head_index].reset();
            this->advance_head();
            --this->m_size;
            return result;
        }

        /**
         * @brief Access the oldest element without removing it.
         * @returns Mutable reference to the front element.
         * @throws std::underflow_error If the queue is empty.
         */
        [[nodiscard]] ElementType &front()
        {
            if (this->m_size == 0)
                throw std::underflow_error("front on empty CircularFifoQueue");

            assert(this->m_storage[this->m_head_index].has_value());
            return this->m_storage[this->m_head_index].value();
        }

        /**
         * @brief Access the oldest element without removing it.
         * @returns Constant reference to the front element.
         * @throws std::underflow_error If the queue is empty.
         */
        [[nodiscard]] ElementType const &front() const
        {
            if (this->m_size == 0)
                throw std::underflow_error("front on empty CircularFifoQueue");

            assert(this->m_storage[this->m_head_index].has_value());
            return this->m_storage[this->m_head_index].value();
        }

        /**
         * @brief Test whether the queue holds zero elements.
         * @returns True if size equals zero.
         */
        [[nodiscard]] bool empty() const noexcept
        {
            return (this->m_size == 0);
        }

        /**
         * @brief Query the current number of stored elements.
         * @returns Active element count.
         */
        [[nodiscard]] std::size_t size() const noexcept
        {
            return this->m_size;
        }

        /**
         * @brief Query current slot capacity without dynamic reallocation.
         * @returns Slot count allocated in m_storage.
         */
        [[nodiscard]] std::size_t capacity() const noexcept
        {
            return this->m_capacity;
        }

        /**
         * @brief Destroy all active elements and reset indices to zero.
         */
        void clear() noexcept
        {
            for (std::size_t element_index = 0; element_index < this->m_size; ++element_index)
                this->m_storage[this->physical_index(element_index)].reset();

            this->m_head_index = 0;
            this->m_size = 0;
        }

        /**
         * @brief Remove all elements matching a predicate while preserving FIFO order of remaining items.
         * @tparam PredicateCallable Callable accepting ElementType const & and returning bool.
         * @param predicate Predicate returning true for elements to remove.
         * @returns Count of removed elements.
         */
        template <typename PredicateCallable> std::size_t remove_if(PredicateCallable &&predicate) noexcept
        {
            std::size_t kept_count = 0;
            std::size_t removed_count = 0;

            for (std::size_t element_index = 0; element_index < this->m_size; ++element_index)
            {
                std::size_t const source_index = this->physical_index(element_index);
                ElementType &item = this->m_storage[source_index].value();

                if (predicate(item))
                {
                    this->m_storage[source_index].reset();
                    ++removed_count;
                }
                else
                {
                    if (kept_count != element_index)
                    {
                        std::size_t const destination_index = this->physical_index(kept_count);
                        this->m_storage[destination_index].emplace(std::move(item));
                        this->m_storage[source_index].reset();
                    }
                    ++kept_count;
                }
            }

            this->m_size = kept_count;
            if (this->m_size == 0)
                this->m_head_index = 0;

            return removed_count;
        }

        /**
         * @brief Find the first element matching a predicate without removing it.
         * @tparam PredicateCallable Callable accepting ElementType const & and returning bool.
         * @param predicate Predicate returning true for the target element.
         * @returns Copy of the first matching element, or std::nullopt if not found.
         */
        template <typename PredicateCallable> [[nodiscard]] std::optional<ElementType> find_first_if(PredicateCallable &&predicate) const noexcept
        {
            for (std::size_t element_index = 0; element_index < this->m_size; ++element_index)
            {
                std::size_t const slot_index = this->physical_index(element_index);
                if (predicate(this->m_storage[slot_index].value()))
                    return this->m_storage[slot_index].value();
            }
            return std::nullopt;
        }

        /**
         * @brief Pop the first element matching a predicate while preserving FIFO order of remaining items.
         * @tparam PredicateCallable Callable accepting ElementType const & and returning bool.
         * @param predicate Predicate returning true for the element to pop.
         * @returns Matched element wrapped in std::optional, or std::nullopt if none matches.
         */
        template <typename PredicateCallable> [[nodiscard]] std::optional<ElementType> pop_first_if(PredicateCallable &&predicate) noexcept
        {
            for (std::size_t element_index = 0; element_index < this->m_size; ++element_index)
            {
                std::size_t const slot_index = this->physical_index(element_index);
                if (predicate(this->m_storage[slot_index].value()))
                {
                    std::optional<ElementType> matched_item = std::move(this->m_storage[slot_index]);
                    this->m_storage[slot_index].reset();

                    for (std::size_t shift_index = (element_index + 1); shift_index < this->m_size; ++shift_index)
                    {
                        std::size_t const source_index = this->physical_index(shift_index);
                        std::size_t const destination_index = this->physical_index((shift_index - 1));
                        this->m_storage[destination_index].emplace(std::move(this->m_storage[source_index].value()));
                        this->m_storage[source_index].reset();
                    }

                    --this->m_size;
                    if (this->m_size == 0)
                        this->m_head_index = 0;

                    return matched_item;
                }
            }

            return std::nullopt;
        }

        /**
         * @brief Visit every queued element in FIFO order with a callback.
         * @tparam VisitorCallable Callable accepting ElementType const &.
         * @param visitor Visitor invoked for each occupied slot.
         */
        template <typename VisitorCallable> void for_each(VisitorCallable &&visitor) const noexcept
        {
            for (std::size_t element_index = 0; element_index < this->m_size; ++element_index)
                visitor(this->m_storage[this->physical_index(element_index)].value());
        }
    };
} // namespace sss::communication
