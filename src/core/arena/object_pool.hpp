#pragma once

#include "arena/memory_arena.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <utility>
#include <vector>

namespace sss::communication::core
{
    /**
     * @brief Generic single-threaded preallocated object pool managing reusable instances to eliminate runtime allocations.
     * @tparam ObjectType The type of objects managed by the pool.
     */
    template <typename ObjectType> class ObjectPool
    {
    private:
        /**
         * @brief Contiguous storage owning all preallocated instances.
         */
        std::vector<ObjectType> m_storage;

        /**
         * @brief Free list maintaining pointers to currently available pooled instances.
         */
        std::vector<ObjectType *> m_available_instances;

        /**
         * @brief Bitset tracking leased state for each preallocated storage slot.
         */
        std::vector<bool> m_slot_in_use;

        /**
         * @brief Configured capacity of preallocated instances.
         */
        std::size_t m_capacity;

        /**
         * @brief Shared memory arena lifetime state for heap overflow accounting.
         */
        std::shared_ptr<ArenaLifetimeState> m_arena_lifetime_state;

    public:
        /**
         * @brief Construct an object pool with preallocated capacity.
         * @param arena Memory arena managing the heap overflow budget.
         * @param capacity Total preallocated instance count.
         */
        explicit ObjectPool(MemoryArena &arena, std::size_t const capacity)
            : m_storage(capacity),
              m_available_instances(),
              m_slot_in_use(capacity, false),
              m_capacity(capacity),
              m_arena_lifetime_state(arena.lifetime_state())
        {
            this->m_available_instances.reserve(this->m_capacity);
            for (std::size_t element_index = 0; element_index < this->m_capacity; ++element_index)
            {
                this->m_storage[element_index].set_pooled(true);
                this->m_available_instances.push_back(&this->m_storage[element_index]);
            }
        }

        /**
         * @brief Destroy the object pool and release owned storage.
         */
        ~ObjectPool() = default;

        ObjectPool(ObjectPool const &) = delete;
        ObjectPool &operator=(ObjectPool const &) = delete;

        /**
         * @brief Move constructor transferring pool resources.
         * @param other Source pool to move from.
         */
        ObjectPool(ObjectPool &&other) noexcept
            : m_storage(std::move(other.m_storage)),
              m_available_instances(std::move(other.m_available_instances)),
              m_slot_in_use(std::move(other.m_slot_in_use)),
              m_capacity(other.m_capacity),
              m_arena_lifetime_state(std::move(other.m_arena_lifetime_state))
        {
            other.m_capacity = 0;
            other.m_storage.clear();
            other.m_available_instances.clear();
            other.m_slot_in_use.clear();
            other.m_arena_lifetime_state = nullptr;
        }

        /**
         * @brief Move assignment operator transferring pool resources.
         * @param other Source pool to move from.
         * @returns Reference to this object pool.
         */
        ObjectPool &operator=(ObjectPool &&other) noexcept
        {
            if (this != &other)
            {
                this->m_storage = std::move(other.m_storage);
                this->m_available_instances = std::move(other.m_available_instances);
                this->m_slot_in_use = std::move(other.m_slot_in_use);
                this->m_capacity = other.m_capacity;
                this->m_arena_lifetime_state = std::move(other.m_arena_lifetime_state);

                other.m_capacity = 0;
                other.m_storage.clear();
                other.m_available_instances.clear();
                other.m_slot_in_use.clear();
                other.m_arena_lifetime_state = nullptr;
            }
            return *this;
        }

        /**
         * @brief Acquire a raw instance from the pool or allocate on heap overflow.
         * @returns Pointer to an available object, or nullptr if capacity and overflow are exhausted.
         */
        [[nodiscard]] ObjectType *acquire_raw()
        {
            if (!this->m_available_instances.empty())
            {
                ObjectType *object_pointer = this->m_available_instances.back();
                this->m_available_instances.pop_back();
                std::size_t const slot_index = static_cast<std::size_t>((object_pointer - this->m_storage.data()));
                if (slot_index < this->m_slot_in_use.size())
                    this->m_slot_in_use[slot_index] = true;
                object_pointer->set_pooled(true);
                return object_pointer;
            }

            if ((this->m_arena_lifetime_state == nullptr) || !this->m_arena_lifetime_state->try_reserve_heap_overflow(sizeof(ObjectType)))
                return nullptr;

            auto *fallback_pointer = new (std::nothrow) ObjectType();
            if (fallback_pointer == nullptr)
            {
                this->m_arena_lifetime_state->release_heap_overflow(sizeof(ObjectType));
                return nullptr;
            }

            fallback_pointer->set_pooled(false);
            return fallback_pointer;
        }

        /**
         * @brief Return an instance to the pool or delete it if it was heap-allocated.
         * @param object_pointer Pointer to the instance to return or delete.
         */
        void release_raw(ObjectType *object_pointer) noexcept
        {
            if (object_pointer == nullptr)
                return;

            bool is_in_storage = false;
            if (!this->m_storage.empty())
            {
                std::uintptr_t const object_address = reinterpret_cast<std::uintptr_t>(object_pointer);
                std::uintptr_t const base_address = reinterpret_cast<std::uintptr_t>(this->m_storage.data());
                std::size_t const element_size = sizeof(ObjectType);

                if ((object_pointer >= this->m_storage.data()) && (object_pointer < (this->m_storage.data() + this->m_capacity)) && (((object_address - base_address) % element_size) == 0))
                    is_in_storage = true;
            }

            if (is_in_storage)
            {
                std::size_t const slot_index = static_cast<std::size_t>((object_pointer - this->m_storage.data()));
                if ((slot_index >= this->m_slot_in_use.size()) || !this->m_slot_in_use[slot_index])
                    return;
                this->m_slot_in_use[slot_index] = false;
                object_pointer->set_pooled(true);
                this->m_available_instances.push_back(object_pointer);
            }
            else if (!object_pointer->is_pooled())
            {
                delete object_pointer;
                if (this->m_arena_lifetime_state != nullptr)
                    this->m_arena_lifetime_state->release_heap_overflow(sizeof(ObjectType));
            }
        }

        /**
         * @brief Apply a callable visitor to every preallocated element owned by the pool.
         * @tparam VisitorCallable Callable accepting a reference to ObjectType.
         * @param visitor Callable invoked once per preallocated instance in contiguous storage.
         */
        template <typename VisitorCallable> void for_each_preallocated(VisitorCallable &&visitor)
        {
            for (ObjectType &element : this->m_storage)
                visitor(element);
        }

        /**
         * @brief Get the count of currently available instances in the pool.
         * @returns Available pooled instances count.
         */
        [[nodiscard]] std::size_t available_count() const noexcept
        {
            return this->m_available_instances.size();
        }

        /**
         * @brief Get the total preallocated capacity of the pool.
         * @returns Total capacity count.
         */
        [[nodiscard]] std::size_t capacity() const noexcept
        {
            return this->m_capacity;
        }
    };
} // namespace sss::communication::core
