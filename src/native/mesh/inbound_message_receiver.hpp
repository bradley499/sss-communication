#pragma once

#include <sss/communication/communication.hpp>

#include "core_types.hpp"

namespace sss::communication
{
    /**
     * @brief Receiver interface accepting completed inbound messages and reporting queue backpressure state.
     */
    class InboundMessageReceiver
    {
    public:
        /**
         * @brief Default virtual destructor.
         */
        virtual ~InboundMessageReceiver() = default;

        /**
         * @brief Deliver a completed inbound message to the runtime staging queue.
         * @param message Completed public Message with payload lease.
         * @param stream_handle Transport stream handle on which the message completed.
         */
        virtual void on_inbound_message(Message &&message, core::TransportHandle stream_handle) = 0;

        /**
         * @brief Query whether the receiver staging queue can accept an additional message without dropping.
         * @returns True if staging queue has available capacity.
         */
        [[nodiscard]] virtual bool can_accept_inbound_message() const noexcept = 0;
    };
} // namespace sss::communication
