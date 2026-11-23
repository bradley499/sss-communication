#pragma once

#include "communication/subject_filter.hpp"

namespace sss::communication
{
    /**
     * @brief Subject transmission limit configuration per peer across directions.
     */
    struct PeerLimit
    {
        /**
         * @brief Directional limit for incoming payloads from peer to local node.
         */
        SubjectFilter incoming{};

        /**
         * @brief Directional limit for passing payloads relayed across split-horizon.
         */
        SubjectFilter passing{};

        /**
         * @brief Directional limit for outgoing payloads originating locally to peer.
         */
        SubjectFilter outgoing{};
    };
} // namespace sss::communication
