#pragma once

#include "public/core_types.hpp"

namespace sss::communication::embedded
{
    /**
     * @brief Embedded MeshCore observer handling peer handshake validation, deferred flat assembly, and violation tracking.
     */
    class InboundObserver final : public core::MeshCoreInboundObserver
    {
    private:
        /**
         * @brief Configured 16-byte binary identifier of the local embedded node.
         */
        NodeIdentifier m_local_node_identifier;

        /**
         * @brief True once a non-zero local node identifier has been configured.
         */
        bool m_has_local_node_identifier;

        /**
         * @brief Binary identifier of the remote native peer received during handshake.
         */
        NodeIdentifier m_remote_node_identifier;

        /**
         * @brief True once a valid peer handshake frame has been processed.
         */
        bool m_peer_handshake_completed;

        /**
         * @brief True once the local client handshake frame has been encoded for transmission.
         */
        bool m_local_handshake_sent;

        /**
         * @brief True when a reactive handshake reply should be emitted to the remote peer.
         */
        bool m_handshake_reply_pending;

        /**
         * @brief True when handshake completed after the local handshake frame was already sent.
         */
        bool m_handshake_completed_event_pending;

        /**
         * @brief True when framing or handshake validation detected a protocol violation during the active call.
         */
        bool m_protocol_violation;

    public:
        /**
         * @brief Construct an embedded inbound observer in unhandshaked initial state.
         */
        explicit InboundObserver() noexcept;

        /**
         * @brief Destroy observer instance.
         */
        ~InboundObserver() override = default;

        /**
         * @brief Record the configured permanent 16-byte local node identifier.
         * @param node_identifier Non-zero binary node identifier assigned by the host runtime.
         */
        void set_local_node_identifier(NodeIdentifier const &node_identifier) noexcept;

        /**
         * @brief Query whether a protocol violation was flagged during wire ingestion.
         * @returns True if a violation occurred, false otherwise.
         */
        [[nodiscard]] bool has_protocol_violation() const noexcept;

        /**
         * @brief Clear the per-call protocol violation flag prior to processing new wire bytes.
         */
        void clear_protocol_violation() noexcept;

        /**
         * @brief Record that the local client handshake frame has been encoded for transmission.
         */
        void mark_local_handshake_sent() noexcept;

        /**
         * @brief Query and clear the pending reactive handshake reply flag.
         * @returns True if a reactive handshake reply was triggered, false otherwise.
         */
        [[nodiscard]] bool consume_handshake_reply_pending() noexcept;

        /**
         * @brief Query and clear the pending handshake-completed event flag.
         * @returns True if handshake completed after local handshake transmission, false otherwise.
         */
        [[nodiscard]] bool consume_handshake_completed_event() noexcept;

        /**
         * @brief Record an unrecoverable stream or frame protocol violation.
         */
        void on_protocol_violation() override;

        /**
         * @brief Check whether the peer session remains valid after processing the latest frame.
         * @returns True if no protocol violation occurred, false otherwise.
         */
        [[nodiscard]] bool is_session_valid() const noexcept override;

        /**
         * @brief Check whether peer handshake negotiation has completed.
         * @returns True if handshake succeeded, false otherwise.
         */
        [[nodiscard]] bool is_handshake_completed() const override;

        /**
         * @brief Validate an incoming peer handshake frame and trigger a reactive reply.
         * @param handshake_frame Decoded handshake payload metadata.
         * @returns True if the handshake frame is valid, false on protocol violation.
         */
        [[nodiscard]] bool on_handshake_frame(core::DecodedHandshakeFrame const &handshake_frame) override;

        /**
         * @brief Indicate that completed messages should queue for flat-buffer extraction rather than arena leasing.
         * @returns Always false for flat linear-memory embedded delivery.
         */
        [[nodiscard]] bool has_inbound_delivery_capacity() const override;
    };
} // namespace sss::communication::embedded
