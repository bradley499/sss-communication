#pragma once

#include <cstddef>
#include <cstdint>

struct lws;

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
         * @param websocket_instance Pointer to the connection instance.
         */
        virtual void on_connection_established(struct lws *websocket_instance) = 0;

        /**
         * @brief Invoked when a network connection is closed or destroyed.
         * @param websocket_instance Pointer to the connection instance.
         */
        virtual void on_connection_destroyed(struct lws *websocket_instance) = 0;

        /**
         * @brief Invoked when raw wire data arrives on a connection.
         * @param websocket_instance Pointer to the connection instance.
         * @param data_buffer Pointer to the inbound data payload.
         * @param length Byte length of the inbound payload.
         */
        virtual void on_wire_data_received(struct lws *websocket_instance, uint8_t const *data_buffer, std::size_t const length) = 0;

        /**
         * @brief Invoked when a network connection becomes ready to transmit outbound data.
         * @param websocket_instance Pointer to the writable connection instance.
         */
        virtual void on_peer_writable(struct lws *websocket_instance) = 0;
    };
} // namespace sss::communication
