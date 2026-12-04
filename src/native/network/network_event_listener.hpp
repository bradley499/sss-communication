#pragma once

#include "core_types.hpp"

#include <cstddef>
#include <cstdint>

namespace sss::communication
{
    /**
     * @brief Abstract listener interface receiving network event dispatches from NetworkReactor.
     */
    class NetworkEventListener
    {
    public:
        /**
         * @brief Virtual destructor.
         */
        virtual ~NetworkEventListener() = default;

        /**
         * @brief Invoked when a network connection is established.
         * @param transport_handle Monotonic opaque transport handle of the established connection.
         */
        virtual void on_connection_established(core::TransportHandle const transport_handle) = 0;

        /**
         * @brief Invoked when a network connection is closed or destroyed.
         * @param transport_handle Monotonic opaque transport handle of the destroyed connection.
         */
        virtual void on_connection_destroyed(core::TransportHandle const transport_handle) = 0;

        /**
         * @brief Invoked when raw wire data arrives on a connection.
         * @param transport_handle Monotonic opaque transport handle of the connection or stream.
         * @param data_buffer Pointer to the inbound data payload.
         * @param length Byte length of the inbound payload.
         */
        virtual void on_wire_data_received(core::TransportHandle const transport_handle, uint8_t const *data_buffer, std::size_t const length) = 0;

        /**
         * @brief Invoked when a network connection becomes ready to transmit outbound data.
         * @param transport_handle Monotonic opaque transport handle of the writable connection or stream.
         */
        virtual void on_peer_writable(core::TransportHandle const transport_handle) = 0;
    };
} // namespace sss::communication
