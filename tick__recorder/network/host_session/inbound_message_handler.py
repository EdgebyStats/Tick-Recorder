"""Incoming Open API messages and account-scoped repair triggers."""

from __future__ import annotations

from ctrader_open_api import Protobuf
from ctrader_open_api.messages.OpenApiCommonMessages_pb2 import (
    ProtoErrorRes,
    ProtoHeartbeatEvent,
)
from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOAAccountDisconnectEvent,
    ProtoOAAccountsTokenInvalidatedEvent,
    ProtoOAClientDisconnectEvent,
    ProtoOADepthEvent,
    ProtoOAErrorRes,
    ProtoOASpotEvent,
)

from tick__recorder.core.account import AccountState
from tick__recorder.utility.hostsessionbase_types import HostSessionBase

_HEARTBEAT_PT = ProtoHeartbeatEvent().payloadType
_ERROR_PTS = frozenset(
    (ProtoOAErrorRes().payloadType, ProtoErrorRes().payloadType)
)


class InboundMessageHandlerMixin(HostSessionBase):
    """Route messages without coupling account repair to transport recovery."""

    def _build_dispatch(self) -> dict:
        return {
            ProtoOASpotEvent().payloadType: self._on_spot,
            ProtoOAAccountDisconnectEvent().payloadType: self._on_account_disconnect,
            ProtoOAAccountsTokenInvalidatedEvent().payloadType: self._on_token_invalidated,
            ProtoOAClientDisconnectEvent().payloadType: self._on_client_disconnect,
            ProtoOAErrorRes().payloadType: self._on_server_error,
            ProtoErrorRes().payloadType: self._on_server_error,
            ProtoOADepthEvent().payloadType: self._on_depth,
        }

    def on_message(self, _client, message) -> None:
        if self.active_generation is None or self._stopping:
            return

        payload_type = message.payloadType
        if payload_type == _HEARTBEAT_PT:
            return

        handler = self._dispatch.get(payload_type)
        if handler is None:
            return
        if payload_type in _ERROR_PTS and message.clientMsgId:
            return

        handler(message, self.client.last_recv_ns)

    def _on_spot(self, message, ns) -> None:
        self.shared_storage.raw_spot(self.session_key, message.payload, ns)

    def _on_depth(self, message, ns) -> None:
        self.shared_storage.raw_depth(self.session_key, message.payload, ns)

    def _on_account_disconnect(self, message, _ns) -> None:
        event = Protobuf.extract(message)
        account = self.account_by_ctid(event.ctidTraderAccountId)
        generation = self.active_generation
        if account is None or generation is None:
            return

        reason = "Server reported account disconnect"
        self._set_account_state(
            account, AccountState.NOT_READY, generation, reason
        )
        self.shared_storage.event(
            "ACCOUNT_DISCONNECTED_BY_SERVER",
            session=self.session_key, 
            host=self.host_key,
            account = account,
            generation=generation,
        )
        self.alerts.send(
            alert_key=f"account_disconnected:{account.label}",
            title=f"ACCOUNT DISCONNECTED: {account.label}",
            cooldown_s=60.0,
            generation=generation,
            extra_lines=[reason, "Only this account will be repaired."],
        )
        self.message_schedule_setup(account, 1, generation)

    def _on_token_invalidated(self, message, _ns) -> None:
        event = Protobuf.extract(message)
        generation = self.active_generation
        if generation is None:
            return

        self.shared_storage.event(
            "TOKEN_INVALIDATED",
            session=self.session_key,
            host=self.host_key,
            generation=generation,
            reason=event.reason,
            ctids=list(event.ctidTraderAccountIds),
        )
        for ctid in event.ctidTraderAccountIds:
            account = self.account_by_ctid(ctid)
            if account:
                self._set_account_state(
                    account,
                    AccountState.NOT_READY,
                    generation,
                    f"Token invalidated: {event.reason}",
                )
                self.message_schedule_setup(account, 1, generation)

    def _on_client_disconnect(self, message, _ns) -> None:
        event = Protobuf.extract(message)
        generation = self.active_generation
        self.shared_storage.event(
            "CLIENT_DISCONNECTED_BY_SERVER",
            session=self.session_key,
            host=self.host_key,
            generation=generation,
            reason=event.reason,
        )
        if generation is not None:
            self.request_reconnect("server_requested_disconnect", generation)

    def _on_server_error(self, message, _ns) -> None:
        event = Protobuf.extract(message)
        self.shared_storage.event(
            "SERVER_ERROR",
            session=self.session_key,
            host=self.host_key,
            generation=self.active_generation,
            code=event.errorCode,
            description=getattr(event, "description", ""),
        )

    def message_schedule_setup(
        self, account, delay: float, generation: int
    ) -> None:
        if generation == self.active_generation:
            self.schedule_setup(account, delay, generation)
