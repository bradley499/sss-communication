#pragma once

#include <atomic>
#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

namespace sss::communication
{
    /**
     * @brief A preallocated bounded lock-free Multi-Producer Multi-Consumer ring buffer.
     * @tparam ElementType Type of elements stored in the queue.
     */
    template <typename ElementType> class MultiProducerMultiConsumerQueue
    {
        static_assert(std::is_nothrow_move_constructible_v<ElementType>, "ElementType must be nothrow move constructible");
        static_assert(std::is_nothrow_move_assignable_v<ElementType>, "ElementType must be nothrow move assignable");
        static_assert(std::is_nothrow_destructible_v<ElementType>, "ElementType must be nothrow destructible");

    private:
        /**
         * @brief Internal cell holding element data and sequence state.
         */
        struct alignas(64) Cell
        {
            /**
             * @brief Atomic sequence counter for synchronization.
             */
            std::atomic<std::size_t> sequence;

            /**
             * @brief Storage buffer for element of type ElementType.
             */
            alignas(alignof(ElementType)) uint8_t storage[sizeof(ElementType)];
        };

        /**
         * @brief Pointer to the contiguous preallocated array of cells.
         */
        Cell *m_buffer;

        /**
         * @brief Bitmask for wrapping buffer index operations.
         */
        std::size_t m_buffer_mask;

        /**
         * @brief Total power-of-two capacity of the ring buffer.
         */
        std::size_t m_capacity;

        /**
         * @brief Maximum logical element count configured by the caller.
         */
        std::size_t m_maximum_elements;

        /**
         * @brief Atomic enqueue position counter aligned to cache line.
         */
        alignas(64) std::atomic<std::size_t> m_enqueue_position;

        /**
         * @brief Atomic dequeue position counter aligned to cache line.
         */
        alignas(64) std::atomic<std::size_t> m_dequeue_position;

        /**
         * @brief Helper to round up an integer to the nearest power of two.
         * @param value Input integer.
         * @returns Nearest power of two greater than or equal to value.
         */
        static std::size_t round_up_power_of_two(std::size_t const value) noexcept
        {
            if (value < 2)
                return 2;
            std::size_t const maximum_allowed = (static_cast<std::size_t>(1) << ((sizeof(std::size_t) * 8) - 1));
            if (value >= maximum_allowed)
                return maximum_allowed;
            // Smear the highest set bit downward across all lower bits to reach (2^n - 1).
            std::size_t working_value = (value - 1);
            working_value |= (working_value >> 1);
            working_value |= (working_value >> 2);
            working_value |= (working_value >> 4);
            working_value |= (working_value >> 8);
            working_value |= (working_value >> 16);
            if constexpr (sizeof(std::size_t) >= 8)
                working_value |= (working_value >> (sizeof(std::size_t) * 4));
            return (working_value + 1);
        }

        /**
         * @brief Allocate raw cell storage.
         * @param capacity Number of cells.
         * @returns Pointer to allocated cells.
         */
        static Cell *allocate_cells(std::size_t const capacity)
        {
            return new Cell[capacity];
        }

    public:
        /**
         * @brief Construct a MultiProducerMultiConsumerQueue with a designated capacity.
         * @param requested_capacity Desired buffer capacity.
         */
        explicit MultiProducerMultiConsumerQueue(std::size_t const requested_capacity)
            : m_buffer(allocate_cells(round_up_power_of_two(requested_capacity))),
              m_buffer_mask((round_up_power_of_two(requested_capacity) - 1)),
              m_capacity(round_up_power_of_two(requested_capacity)),
              m_maximum_elements(((requested_capacity > 0) ? requested_capacity : 1)),
              m_enqueue_position(0),
              m_dequeue_position(0)
        {
            for (std::size_t cell_index = 0; cell_index < this->m_capacity; ++cell_index)
                this->m_buffer[cell_index].sequence.store(cell_index, std::memory_order_relaxed);
        }

        /**
         * @brief Destroy the ring buffer and destruct remaining elements.
         */
        ~MultiProducerMultiConsumerQueue()
        {
            // Destroy unpopped elements whose cell sequence indicates a completed write (position + 1).
            std::size_t current_position = this->m_dequeue_position.load(std::memory_order_relaxed);
            while (true)
            {
                Cell *cell = &this->m_buffer[(current_position & this->m_buffer_mask)];
                std::size_t const sequence_number = cell->sequence.load(std::memory_order_acquire);
                intptr_t const sequence_difference = static_cast<intptr_t>((sequence_number - (current_position + 1)));
                if (sequence_difference == 0)
                {
                    ElementType *element = reinterpret_cast<ElementType *>(cell->storage);
                    element->~ElementType();
                    ++current_position;
                }
                else
                {
                    break;
                }
            }
            delete[] this->m_buffer;
        }

        /**
         * @brief Deleted copy constructor.
         */
        MultiProducerMultiConsumerQueue(MultiProducerMultiConsumerQueue const &) = delete;

        /**
         * @brief Deleted copy assignment operator.
         */
        MultiProducerMultiConsumerQueue &operator=(MultiProducerMultiConsumerQueue const &) = delete;

        /**
         * @brief Deleted move constructor.
         */
        MultiProducerMultiConsumerQueue(MultiProducerMultiConsumerQueue &&) = delete;

        /**
         * @brief Deleted move assignment operator.
         */
        MultiProducerMultiConsumerQueue &operator=(MultiProducerMultiConsumerQueue &&) = delete;

        /**
         * @brief Attempt to push an element by copying.
         * @param data Data element to enqueue.
         * @returns True if successfully enqueued, false if queue is saturated.
         */
        bool push(ElementType const &data)
        {
            static_assert(std::is_nothrow_copy_constructible_v<ElementType>, "ElementType must be nothrow copy constructible to push by copy");
            Cell *cell = nullptr;
            std::size_t current_position = this->m_enqueue_position.load(std::memory_order_relaxed);

            do
            {
                std::size_t const dequeue_position = this->m_dequeue_position.load(std::memory_order_acquire);
                if (current_position < dequeue_position)
                {
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
                    continue;
                }
                if ((current_position - dequeue_position) >= this->m_maximum_elements)
                    return false;

                cell = &this->m_buffer[(current_position & this->m_buffer_mask)];
                std::size_t const sequence_number = cell->sequence.load(std::memory_order_acquire);
                // Vyukov slot protocol: difference == 0 means writable, < 0 means still occupied (full), > 0 means contended by another producer.
                intptr_t const sequence_difference = static_cast<intptr_t>((sequence_number - current_position));

                if (sequence_difference == 0)
                {
                    if (this->m_enqueue_position.compare_exchange_weak(current_position, (current_position + 1), std::memory_order_relaxed))
                        break;
                }
                else if (sequence_difference < 0)
                    return false;
                else
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
            } while (true);

            new (static_cast<void *>(cell->storage)) ElementType(data);
            cell->sequence.store((current_position + 1), std::memory_order_release);
            return true;
        }

        /**
         * @brief Attempt to push an element by moving.
         * @param data Data element to enqueue.
         * @returns True if successfully enqueued, false if queue is saturated.
         */
        bool push(ElementType &&data) noexcept
        {
            Cell *cell = nullptr;
            std::size_t current_position = this->m_enqueue_position.load(std::memory_order_relaxed);

            do
            {
                std::size_t const dequeue_position = this->m_dequeue_position.load(std::memory_order_acquire);
                if (current_position < dequeue_position)
                {
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
                    continue;
                }
                if ((current_position - dequeue_position) >= this->m_maximum_elements)
                    return false;

                cell = &this->m_buffer[(current_position & this->m_buffer_mask)];
                std::size_t const sequence_number = cell->sequence.load(std::memory_order_acquire);
                intptr_t const sequence_difference = static_cast<intptr_t>((sequence_number - current_position));

                if (sequence_difference == 0)
                {
                    if (this->m_enqueue_position.compare_exchange_weak(current_position, (current_position + 1), std::memory_order_relaxed))
                        break;
                }
                else if (sequence_difference < 0)
                    return false;
                else
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
            } while (true);

            new (static_cast<void *>(cell->storage)) ElementType(std::move(data));
            cell->sequence.store((current_position + 1), std::memory_order_release);
            return true;
        }

        /**
         * @brief Attempt to push a batch of elements atomically by copying.
         * @param items Vector of items to enqueue.
         * @returns True if all items were enqueued, false if queue has insufficient capacity.
         */
        bool push_batch(std::vector<ElementType> const &items)
        {
            static_assert(std::is_nothrow_copy_constructible_v<ElementType>, "ElementType must be nothrow copy constructible to push batch by copy");
            std::size_t const batch_size = items.size();
            if (batch_size == 0)
                return true;
            if ((batch_size > this->m_maximum_elements) || (batch_size > this->m_capacity))
                return false;

            std::size_t current_position = this->m_enqueue_position.load(std::memory_order_relaxed);

            do
            {
                std::size_t const dequeue_position = this->m_dequeue_position.load(std::memory_order_acquire);
                if (current_position < dequeue_position)
                {
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
                    continue;
                }
                if (((current_position - dequeue_position) + batch_size) > this->m_maximum_elements)
                    return false;

                bool all_cells_available = true;
                for (std::size_t item_index = 0; item_index < batch_size; ++item_index)
                {
                    Cell *candidate_cell = &this->m_buffer[((current_position + item_index) & this->m_buffer_mask)];
                    std::size_t const sequence_number = candidate_cell->sequence.load(std::memory_order_acquire);
                    intptr_t const sequence_difference = static_cast<intptr_t>((sequence_number - (current_position + item_index)));

                    if (sequence_difference < 0)
                        return false;
                    if (sequence_difference > 0)
                    {
                        all_cells_available = false;
                        break;
                    }
                }

                if (all_cells_available)
                {
                    if (this->m_enqueue_position.compare_exchange_weak(current_position, (current_position + batch_size), std::memory_order_relaxed))
                        break;
                }
                else
                {
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
                }
            } while (true);

            for (std::size_t item_index = 0; item_index < batch_size; ++item_index)
            {
                std::size_t const slot_position = (current_position + item_index);
                Cell *cell = &this->m_buffer[(slot_position & this->m_buffer_mask)];
                while (cell->sequence.load(std::memory_order_acquire) != slot_position)
                {
                }
                new (static_cast<void *>(cell->storage)) ElementType(items[item_index]);
                cell->sequence.store((slot_position + 1), std::memory_order_release);
            }

            return true;
        }

        /**
         * @brief Attempt to push a batch of elements atomically by moving.
         * @param items Vector of items to enqueue.
         * @returns True if all items were enqueued, false if queue has insufficient capacity.
         */
        bool push_batch(std::vector<ElementType> &&items) noexcept
        {
            std::size_t const batch_size = items.size();
            if (batch_size == 0)
                return true;
            if ((batch_size > this->m_maximum_elements) || (batch_size > this->m_capacity))
                return false;

            std::size_t current_position = this->m_enqueue_position.load(std::memory_order_relaxed);

            do
            {
                std::size_t const dequeue_position = this->m_dequeue_position.load(std::memory_order_acquire);
                if (current_position < dequeue_position)
                {
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
                    continue;
                }
                if (((current_position - dequeue_position) + batch_size) > this->m_maximum_elements)
                    return false;

                bool all_cells_available = true;
                for (std::size_t item_index = 0; item_index < batch_size; ++item_index)
                {
                    Cell *candidate_cell = &this->m_buffer[((current_position + item_index) & this->m_buffer_mask)];
                    std::size_t const sequence_number = candidate_cell->sequence.load(std::memory_order_acquire);
                    intptr_t const sequence_difference = static_cast<intptr_t>((sequence_number - (current_position + item_index)));

                    if (sequence_difference < 0)
                        return false;
                    if (sequence_difference > 0)
                    {
                        all_cells_available = false;
                        break;
                    }
                }

                if (all_cells_available)
                {
                    if (this->m_enqueue_position.compare_exchange_weak(current_position, (current_position + batch_size), std::memory_order_relaxed))
                        break;
                }
                else
                {
                    current_position = this->m_enqueue_position.load(std::memory_order_relaxed);
                }
            } while (true);

            for (std::size_t item_index = 0; item_index < batch_size; ++item_index)
            {
                std::size_t const slot_position = (current_position + item_index);
                Cell *cell = &this->m_buffer[(slot_position & this->m_buffer_mask)];
                while (cell->sequence.load(std::memory_order_acquire) != slot_position)
                {
                }
                new (static_cast<void *>(cell->storage)) ElementType(std::move(items[item_index]));
                cell->sequence.store((slot_position + 1), std::memory_order_release);
            }

            return true;
        }

        /**
         * @brief Attempt to pop an element from the queue.
         * @param data Reference where popped element is stored.
         * @returns True if element was extracted, false if queue is empty.
         */
        bool pop(ElementType &data) noexcept
        {
            Cell *cell = nullptr;
            std::size_t current_position = this->m_dequeue_position.load(std::memory_order_relaxed);

            do
            {
                cell = &this->m_buffer[(current_position & this->m_buffer_mask)];
                std::size_t const sequence_number = cell->sequence.load(std::memory_order_acquire);
                // difference == 0 means element is committed (position + 1), < 0 means empty, > 0 means another consumer claimed it.
                intptr_t const sequence_difference = static_cast<intptr_t>((sequence_number - (current_position + 1)));

                if (sequence_difference == 0)
                {
                    if (this->m_dequeue_position.compare_exchange_weak(current_position, (current_position + 1), std::memory_order_relaxed))
                        break;
                }
                else if (sequence_difference < 0)
                    return false;
                else
                    current_position = this->m_dequeue_position.load(std::memory_order_relaxed);
            } while (true);

            ElementType *element = reinterpret_cast<ElementType *>(cell->storage);
            data = std::move(*element);
            element->~ElementType();
            cell->sequence.store((current_position + this->m_buffer_mask + 1), std::memory_order_release);
            return true;
        }

        /**
         * @brief Get the approximate current size of the queue.
         * @returns Approximate element count.
         */
        [[nodiscard]] std::size_t size() const noexcept
        {
            std::size_t const enqueue_position = this->m_enqueue_position.load(std::memory_order_relaxed);
            std::size_t const dequeue_position = this->m_dequeue_position.load(std::memory_order_relaxed);
            if (enqueue_position < dequeue_position)
                return 0;
            std::size_t const count = (enqueue_position - dequeue_position);
            return ((count <= this->m_capacity) ? count : 0);
        }

        /**
         * @brief Get the total capacity of the ring buffer.
         * @returns Buffer capacity.
         */
        [[nodiscard]] std::size_t capacity() const noexcept
        {
            return this->m_capacity;
        }

        /**
         * @brief Check whether the queue is empty.
         * @returns True if empty, false otherwise.
         */
        [[nodiscard]] bool empty() const noexcept
        {
            return (this->size() == 0);
        }
    };
} // namespace sss::communication
