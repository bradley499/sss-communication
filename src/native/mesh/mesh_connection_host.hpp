#pragma once

#include "core_types.hpp"

namespace sss::communication
{
    /**
     * @brief Host interface notified when mesh logic closes or disconnects a transport handle.
     */
    class MeshConnectionHost
    {
    public:
        /**
         * @brief Default virtual destructor.
         */
        virtual ~MeshConnectionHost() = default;

        /**
         * @brief Notify the mesh host that a transport handle was closed or must be torn down.
         * @param transport_handle Disconnected primary or child stream transport handle.
         */
        virtual void on_transport_connection_closed(core::TransportHandle transport_handle) = 0;
    };
} // namespace sss::communication
