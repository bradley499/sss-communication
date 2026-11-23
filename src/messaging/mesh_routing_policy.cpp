#include "messaging/mesh_routing_policy.hpp"
#include "utility/node_identifier_utility.hpp"

namespace sss::communication
{
    MeshRoutingDecision MeshRoutingPolicy::evaluate(RoutingEvaluationContext const &context) noexcept
    {
        MeshRoutingDecision decision;
        decision.resolved_subject = std::string(context.subject);
        decision.can_support_shared_memory = context.can_support_shared_memory;

        std::string_view const effective_subject = context.subject;

        for (auto const &candidate : context.peer_candidates)
        {
            if ((candidate.endpoint_identifier != context.ingress_endpoint) && candidate.is_handshake_completed && (candidate.node_identifier != context.source_node_identifier))
            {
                if (!effective_subject.empty())
                {
                    if (!candidate.limit.passing.is_allowed(effective_subject))
                        continue;
                }
                else
                {
                    if (candidate.limit.passing.has_restrictions() || candidate.limit.passing.is_strict())
                        continue;
                }

                if (decision.can_support_shared_memory && candidate.is_local_shared_memory && !is_node_identifier_empty(candidate.node_identifier))
                {
                    decision.has_local_shared_memory_peers = true;
                    bool already_present = false;
                    for (NodeIdentifier const &existing_peer : decision.target_shared_memory_peers)
                    {
                        if (existing_peer == candidate.node_identifier)
                        {
                            already_present = true;
                            break;
                        }
                    }
                    if (!already_present)
                        decision.target_shared_memory_peers.push_back(candidate.node_identifier);
                }
                else
                {
                    decision.has_remote_peers = true;
                    decision.target_remote_endpoints.push_back(candidate.endpoint_identifier);
                }
            }
        }

        return decision;
    }
} // namespace sss::communication
