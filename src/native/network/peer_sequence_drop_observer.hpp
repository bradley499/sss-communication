#pragma once

#include "core_types.hpp"

#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Observer interface notified when a peer session drops or evicts a message sequence.
     */
    class PeerSequenceDropObserver
    {
    public:
        /**
         * @brief Default virtual destructor.
         */
        virtual ~PeerSequenceDropObserver() = default;

        /**
         * @brief Invoked when a sequence is dropped or evicted on a peer session.
         * @param session_handle Transport handle of the peer session that dropped the sequence.
         * @param source_identifier Originating binary node identifier of the dropped sequence.
         * @param sequence_number Logical sequence number that was dropped.
         */
        virtual void on_sequence_dropped(core::TransportHandle session_handle, NodeIdentifier const &source_identifier, uint64_t sequence_number) noexcept = 0;
    };
} // namespace sss::communication
