#pragma once

#include "communication/peer_limit.hpp"
#include "transport/endpoint_identifier.hpp"
#include <sss/communication/communication.hpp>

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace sss::communication
{
    /**
     * @brief Target peer candidate evaluated by mesh routing policy.
     */
    struct RoutingPeerCandidate
    {
        /**
         * @brief Strongly-typed endpoint identifier representing this peer.
         */
        EndpointIdentifier endpoint_identifier{EndpointIdentifier::INVALID};

        /**
         * @brief Binary node identifier of the peer.
         */
        NodeIdentifier node_identifier{};

        /**
         * @brief Whether the peer communicates via local shared memory.
         */
        bool is_local_shared_memory{false};

        /**
         * @brief Whether the initial connection handshake has completed.
         */
        bool is_handshake_completed{false};

        /**
         * @brief Topic filter limits configured for this peer.
         */
        PeerLimit limit{};
    };

    /**
     * @brief Immutable input descriptor for evaluating forwarding decisions.
     */
    struct RoutingEvaluationContext
    {
        /**
         * @brief Strongly-typed endpoint identifier of the ingress connection.
         */
        EndpointIdentifier ingress_endpoint{EndpointIdentifier::INVALID};

        /**
         * @brief Original source node identifier that published the message.
         */
        NodeIdentifier source_node_identifier{};

        /**
         * @brief Logical sequence number of the message.
         */
        uint64_t sequence_number{0};

        /**
         * @brief Effective topic subject string of the message.
         */
        std::string_view subject{};

        /**
         * @brief Whether shared memory transport is supported on the local node.
         */
        bool can_support_shared_memory{false};

        /**
         * @brief Snapshot of active peer candidates.
         */
        std::vector<RoutingPeerCandidate> peer_candidates{};
    };

    /**
     * @brief Pure decision output produced by mesh routing policy.
     */
    struct MeshRoutingDecision
    {
        /**
         * @brief Resolved topic subject string.
         */
        std::string resolved_subject{};

        /**
         * @brief Whether shared memory transport is enabled and available.
         */
        bool can_support_shared_memory{false};

        /**
         * @brief Whether any co-located local shared memory peers are targeted.
         */
        bool has_local_shared_memory_peers{false};

        /**
         * @brief Target node identifiers for co-located shared memory peers.
         */
        std::vector<NodeIdentifier> target_shared_memory_peers{};

        /**
         * @brief Whether any remote network peers are targeted.
         */
        bool has_remote_peers{false};

        /**
         * @brief Target remote network endpoint identifiers.
         */
        std::vector<EndpointIdentifier> target_remote_endpoints{};
    };

    /**
     * @brief Pure deterministic routing policy engine evaluating mesh forwarding rules.
     *
     * Contains no sockets, no locks, no network reactor, and no memory allocator dependencies.
     */
    class MeshRoutingPolicy
    {
    public:
        /**
         * @brief Default constructor.
         */
        explicit MeshRoutingPolicy() noexcept = default;

        /**
         * @brief Destructor.
         */
        ~MeshRoutingPolicy() noexcept = default;

        /**
         * @brief Evaluate forwarding targets for an incoming frame.
         * @param context Immutable evaluation context and peer candidate list.
         * @returns Deterministic forwarding decision.
         */
        [[nodiscard]] static MeshRoutingDecision evaluate(RoutingEvaluationContext const &context) noexcept;
    };
} // namespace sss::communication
