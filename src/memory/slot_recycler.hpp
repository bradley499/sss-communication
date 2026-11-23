#pragma once

#include <cstddef>
#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Abstract interface for returning memory slots to an allocator.
     */
    class SlotRecycler
    {
    public:
        /**
         * @brief Virtual destructor.
         */
        virtual ~SlotRecycler() = default;

        /**
         * @brief Return an acquired memory slot to the recycling manager.
         * @param buffer_pointer Pointer to the slot memory buffer.
         * @param slot_index Freelist index of the slot.
         * @param allocation_size Total size of the slot in bytes.
         * @param is_heap_fallback Flag indicating if slot was dynamically allocated.
         */
        virtual void return_slot(uint8_t *buffer_pointer, std::size_t const slot_index, std::size_t const allocation_size, bool const is_heap_fallback) noexcept = 0;
    };

} // namespace sss::communication
