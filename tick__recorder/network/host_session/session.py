"""HostSession — connection lifecycle, requests, and trading-readiness facts."""

from __future__ import annotations

import time
from contextlib import suppress
from typing import Any, cast

from ctrader_open_api import Client, EndPoints, Protobuf
from ctrader_open_api.messages.OpenApiCommonMessages_pb2 import (
    ProtoErrorRes,
    ProtoHeartbeatEvent,
)
from ctrader_open_api.messages.OpenApiMessages_pb2 import ProtoOAErrorRes
from twisted.internet import defer, reactor, task
from twisted.internet.defer import CancelledError
from twisted.internet.defer import TimeoutError as DeferredTimeoutError
from twisted.internet.interfaces import IAddress, IReactorTime
from twisted.python.failure import Failure

from tick__recorder.config.loader import save_config
from tick__recorder.core.account import Account
from tick__recorder.core.api_error import ApiError
from tick__recorder.core.retry_policy import RetryPolicy
from tick__recorder.core.session_deps import SessionDeps
from tick__recorder.network.host_session.health_monitor import ConnectionHealthMonitor
from tick__recorder.network.protocol import RecordingProtocol
from tick__recorder.storage.storage import SharedStorage
from tick__recorder.utility.logger import get_logger
from tick__recorder.utility.reactor_types import DelayedCall, Reactor
from tick__recorder.utility.telegram_alert_sender import TelegramAlerts

from .account_setup import AccountSetupMixin
from .inbound_message_handler import InboundMessageHandlerMixin
from .session_states import SessionState
from .token_refresh import TokenRefreshMixin

logger = get_logger("tick.session")


class HostSession(InboundMessageHandlerMixin, AccountSetupMixin, TokenRefreshMixin):
    """One independently supervised Open API connection for one host."""

    TLS_ALERT_COOLDOWN_S = 60.0
    BLACKHOLE_ALERT_COOLDOWN_S = 60.0
    OFFLINE_ALERT_AFTER_S = 45.0

    def __init__(
        self, 
        deps: SessionDeps,
        session_key: str, 
        host_key: str, 
        accounts: list[Account]
    ) -> None:
        self.deps: SessionDeps = deps
        self.shared_storage: SharedStorage = deps.shared_storage
        self.session_key = session_key
        self.host_key = host_key
        self.accounts: list[Account] = accounts
        self.generation = 0
        self.active_generation: int | None = None       # active_generation should be attached to client directly [Need Modification]
        self.state = SessionState.DISCONNECTED
        self.health_monitor = ConnectionHealthMonitor(self)

        self.alerts = TelegramAlerts(
            session_key=session_key, host_key=host_key, notifier=deps.notifier
        )

        host = (
            EndPoints.PROTOBUF_LIVE_HOST
            if host_key == "live"
            else EndPoints.PROTOBUF_DEMO_HOST
        )
        self.client: Any = Client(host, EndPoints.PROTOBUF_PORT, RecordingProtocol)
        self.client.host_key = host_key
        self.client.last_recv_ns = 0
        self.client.last_recv_mono_ns = 0
        self.client.active_transport = None
        self.client.current_generation: int | None = None   # Temp Patch
        self.client.on_tls_hang = self._handler_tls_hang
        self.client.on_tls_ready = self.on_tls_ready
        self.client.on_transport_lost = self.on_disconnected
        self.client.setConnectedCallback(self.on_connected)
        self.client.setMessageReceivedCallback(self.on_message)

        self.pending: set[defer.Deferred] = set()
        self.retry_policy = RetryPolicy()
        self._dispatch = self._build_dispatch()

        self.heartbeat_loop: task.LoopingCall | None = None
        self._bootstrap_d: defer.Deferred | None = None
        self._retry_calls: set[Any] = set()
        self._retry_sleeps: set[defer.Deferred] = set()
        self._offline_alert_call: DelayedCall | None = None
        self._stop_deferred: defer.Deferred | None = None
        self._stopping = False

    def _set_state(
        self, new_state: SessionState, generation: int | None = None
    ) -> bool:
        if generation is not None and generation != self.active_generation:
            return False

        if self.state is not new_state:
            old_state = self.state
            self.state = new_state
            logger.info(
                "gen=%s state: %s -> %s",
                self.active_generation,
                old_state.name,
                new_state.name,
                enabled=False,
            )
        return True

    def _is_current(self, generation: int, transport=None) -> bool:
        return (
            not self._stopping
            and self.active_generation == generation
            and self.client.isConnected
            and (
                transport is None or self.client.active_transport is transport
            )
        )

    @property
    def is_active(self) -> bool:
        return (
            self.state is SessionState.ACTIVE
            and self.active_generation is not None
            and not self._stopping
            and self.client.isConnected
        )

    @property
    def can_probe(self) -> bool:
        return (
            self.state in (SessionState.ACCOUNT_SETUP, SessionState.ACTIVE)
            and self.active_generation is not None
            and not self._stopping
            and self.client.isConnected
        )

    @property
    def is_ready(self) -> bool:
        return self.is_active and all(a.is_ready for a in self.accounts)

    @property
    def is_degraded(self) -> bool:
        return self.is_active and any(not a.is_ready for a in self.accounts)

    def account_by_label(self, label: str) -> Account | None:
        return next((a for a in self.accounts if a.label == label), None)

    def can_trade(self, account: Account | str) -> bool:
        """Return permission for new trading on one account, not position policy."""
        a = self.account_by_label(account) if isinstance(account, str) else account
        return bool(
            self.is_active
            and a is not None
            and any(a is configured for configured in self.accounts)
            and a.is_ready
        )

    def readiness_snapshot(self) -> dict[str, Any]:
        """Immutable-by-copy facts for a future trading/risk layer."""
        return {
            "session": self.session_key,
            "host": self.host_key,
            "state": self.state.name,
            "generation": self.active_generation,
            "active": self.is_active,
            "ready": self.is_ready,
            "degraded": self.is_degraded,
            "stopping": self._stopping,
            "accounts": {
                a.label: {
                    "state": a.state.name,
                    "ready": a.is_ready,
                    "can_trade": self.can_trade(a),
                    "ready_generation": a.ready_generation,
                    "retry_count": a.retry_count,
                    "last_error": a.last_error,
                }
                for a in self.accounts
            },
        }

    def start(self) -> None:
        if self._stopping or self.state not in (
            SessionState.DISCONNECTED,
            SessionState.STOPPED,
        ):
            return

        self._stopping = False
        self._stop_deferred = None
        self._set_state(SessionState.CONNECTING)
        self.shared_storage.event(
            "STARTING",
            session=self.session_key,
            host=self.host_key,
            accounts=[a.label for a in self.accounts],
        )
        self._arm_offline_alert()
        self.client.startService()

    def _arm_offline_alert(self) -> None:
        if self._stopping or (
            self._offline_alert_call is not None
            and self._offline_alert_call.active()
        ):
            return
        self._offline_alert_call = cast(Reactor, reactor).callLater(
            self.OFFLINE_ALERT_AFTER_S, self._on_offline_timeout
        )

    def _cancel_offline_alert(self) -> None:
        if self._offline_alert_call is not None:
            if self._offline_alert_call.active():
                self._offline_alert_call.cancel()
            self._offline_alert_call = None

    def _on_offline_timeout(self) -> None:
        self._offline_alert_call = None
        if self._stopping or self.client.isConnected:
            return

        self.shared_storage.event(
            "OFFLINE_TOO_LONG",
            session=self.session_key,
            host=self.host_key,
            timeout_s=self.OFFLINE_ALERT_AFTER_S,
        )
        self.alerts.send(
            alert_key="offline_too_long",
            title=f"NO TCP CONNECTION: HOST ({self.session_key})",
            cooldown_s=self.OFFLINE_ALERT_AFTER_S,
            generation=self.generation,
            extra_lines=[
                "ClientService retry remains active; no pre-TCP attempt was aborted."
            ],
        )

    def stop(self) -> defer.Deferred:
        # [S5] see docs/session.md
        if self._stop_deferred is not None:
            return self._stop_deferred
        if self.state is SessionState.STOPPED:
            return defer.succeed(None)

        self._stopping = True
        self._cancel_offline_alert()
        if self.state is not SessionState.FATAL:
            self._set_state(SessionState.STOPPING)
        self._cancel_async_work()
        self._stop_heartbeat()
        self.health_monitor.stop()

        was_connected = self.client.isConnected
        self._stop_deferred = defer.Deferred()
        try:
            result = self.client.stopService()
        except Exception:       #noqa: BLE001
            self._complete_stop(Failure())
        else:
            if isinstance(result, defer.Deferred):
                result.addBoth(self._stop_service_finished)
            elif not was_connected:
                self._complete_stop(None)
        return self._stop_deferred

    def _stop_service_finished(self, result):
        self._complete_stop(result)
        return None

    def _complete_stop(self, result) -> None:
        if self.state is SessionState.STOPPING and not self.client.isConnected:
            self._set_state(SessionState.STOPPED)
        if self._stop_deferred is not None and not self._stop_deferred.called:
            if isinstance(result, Failure):
                self._stop_deferred.errback(result)
            else:
                self._stop_deferred.callback(None)

    def on_connected(self, _client) -> None:
        if self._stopping:
            transport = self.client.active_transport
            if transport is not None:
                transport.abortConnection()
            return

        self._cancel_offline_alert()
        self.generation += 1
        self.active_generation = self.generation
        self.client.current_generation = self.generation        # Temp Patch
        self.client.last_recv_ns = time.time_ns()
        self.client.last_recv_mono_ns = time.monotonic_ns()
        self._set_state(SessionState.TLS_HANDSHAKE)
        print(f"Active generation: {self.active_generation}")
        self.shared_storage.event(
            "TCP_CONNECTED",
            session=self.session_key, 
            host=self.host_key, 
            generation=self.generation,
        )

    def on_tls_ready(self, generation: int, transport) -> None:
        # [S3] see docs/session.md
        if not self._is_current(generation, transport):
            return
        if self.state is not SessionState.TLS_HANDSHAKE:
            return

        self._set_state(SessionState.APP_AUTH, generation)
        try:
            self.heartbeat_loop = task.LoopingCall(self.send_heartbeat)
            self.heartbeat_loop.start(10.0, now=False)
        except Exception as exc:        #noqa: BLE001
            self.shared_storage.event(
                "HEARTBEAT_START_FAILED",
                session=self.session_key, 
                host=self.host_key,
                error=str(exc),
            )

        self._bootstrap_d = self.setup_all(generation)
        self._bootstrap_d.addBoth(self._bootstrap_finished, generation)

    def _bootstrap_finished(self, result, generation: int):
        self._bootstrap_d = None
        if isinstance(result, Failure):
            if result.check(CancelledError):
                return None
            logger.error(
                "[%s] Unexpected bootstrap failure: %s",
                self.session_key,
                result.getErrorMessage(),
            )
            self.request_reconnect("unexpected_bootstrap_failure", generation)
            return None
        return result

    def _handler_tls_hang(
        self, peer: IAddress | None = None, timeout_s: float = 10.0
    ) -> None:
        self.shared_storage.event(
            "TLS_HANDSHAKE_TIMEOUT",
            session=self.session_key,
            host=self.host_key,
            generation=self.active_generation,
            timeout_s=timeout_s,
        )
        self.alerts.send(
            alert_key="tls_hang",
            title=f"TLS Handshake Hang Detected: HOST - ({self.session_key})",
            cooldown_s=self.TLS_ALERT_COOLDOWN_S,
            generation=self.generation,
            peer=peer,
            extra_lines=[
                f"Timeout: {timeout_s:.1f}s (aborting socket & reconnecting)"
            ],
        )

    def request_reconnect(
        self, reason: str, generation: int, transport=None
    ) -> bool:
        if not self._is_current(generation, transport):
            return False

        transport = transport or self.client.active_transport
        if transport is None:
            return False
        self.shared_storage.event(
            "CONNECTION_ABORT_REQUESTED",
            session = self.session_key,
            host=self.host_key,
            generation=generation,
            reason=reason,
        )
        try:
            transport.abortConnection()
        except Exception:
            logger.exception("[%s] Transport abort failed", self.session_key)
            return False
        return True

    def on_disconnected(
        self,
        _client,
        reason,
        *,
        generation: int | None,
        transport,
    ) -> None:
        """Clean one physical connection once; ignore stale or duplicate events."""
        # [S1][S2][S4] see docs/session.md
        try:
            if (
                generation is None
                or generation != self.active_generation
                or self.client.active_transport is not transport
            ):
                logger.info(
                    "[%s] Ignored stale disconnect generation=%s",
                    self.session_key,
                    generation,
                )
                return

            self.active_generation = None
            self._cancel_async_work()
            self._stop_heartbeat()
            self.health_monitor.stop()
            self.client.active_transport = None
            for account in self.accounts:
                account.reset_session()

            if self.state is SessionState.FATAL:
                pass
            elif self._stopping:
                self._set_state(SessionState.STOPPING)
            else:
                self._set_state(SessionState.DISCONNECTED)

            self.shared_storage.event(
                "DISCONNECTED",
                session = self.session_key,
                host=self.host_key,
                generation=generation,
                reason=getattr(reason, "value", reason),
            )
            if not self._stopping:
                self._arm_offline_alert()
        finally:
            if (
                self._stopping
                and self.active_generation is None
                and not self.client.isConnected
            ):
                self._complete_stop(None)

    def _stop_heartbeat(self) -> None:
        if self.heartbeat_loop and self.heartbeat_loop.running:
            with suppress(AssertionError):
                self.heartbeat_loop.stop()

    def _cancel_async_work(self, *, include_bootstrap: bool = True) -> None:
        if (
            include_bootstrap
            and self._bootstrap_d is not None
            and not self._bootstrap_d.called
        ):
            self._bootstrap_d.cancel()
        self._bootstrap_d = None

        for call in list(self._retry_calls):
            if call.active():
                call.cancel()
        self._retry_calls.clear()

        for sleep in list(self._retry_sleeps):
            if not sleep.called:
                sleep.cancel()
        self._retry_sleeps.clear()

        for d in list(self.pending):
            if not d.called:
                d.errback(ConnectionError("connection lost"))
        self.pending.clear()

    def _enter_fatal(self, reason: str, generation: int) -> None:
        if generation != self.active_generation:
            return

        self._set_state(SessionState.FATAL, generation)
        self._stopping = True
        self._cancel_offline_alert()
        self._cancel_async_work(include_bootstrap=False)
        self._stop_heartbeat()
        self.health_monitor.stop()
        self.shared_storage.event(
            "FATAL", 
            session = self.session_key,
            host=self.host_key, 
            generation=generation, 
            reason=reason,
        )
        self.alerts.send(
            alert_key="fatal_application_auth",
            title=f"FATAL APPLICATION AUTH: HOST ({self.session_key})",
            cooldown_s=0,
            generation=generation,
            extra_lines=[reason],
        )
        try:
            self.client.stopService()
        except Exception:
            logger.exception("[%s] Failed to stop fatal client", self.session_key)
        if self.deps.on_fatal is not None:
            self.deps.on_fatal(self.session_key, reason)

    def send_heartbeat(self) -> None:
        generation = self.active_generation
        if (
            generation is None
            or self._stopping
            or not self.client.isConnected
            or self.state
            not in (
                SessionState.APP_AUTH,
                SessionState.ACCOUNT_SETUP,
                SessionState.ACTIVE,
            )
        ):
            return

        try:
            d = self.client.send(ProtoHeartbeatEvent())
            d.addErrback(self._heartbeat_failed, generation)
        except Exception:
            logger.exception("[Heartbeat] sync failure")

    def _heartbeat_failed(self, failure, generation: int) -> None:
        if self._stopping or generation != self.active_generation:
            return
        if failure.check(CancelledError, DeferredTimeoutError):
            return
        self.shared_storage.event(
            "HEARTBEAT_FAILED", 
            session = self.session_key, 
            host = self.host_key, 
            error=failure.getErrorMessage(),
        )

    def _ensure_connected(self, generation: int) -> None:
        if (
            self._stopping
            or generation != self.active_generation
            or not self.client.isConnected
            or self.state
            not in (
                SessionState.APP_AUTH,
                SessionState.ACCOUNT_SETUP,
                SessionState.ACTIVE,
            )
        ):
            raise ConnectionError("Session generation changed or disconnected")

    @defer.inlineCallbacks
    def call(self, request, generation: int, retries: int | None = None):
        """Send a request with bounded retries inside one connection generation."""

        policy = self.retry_policy
        max_retries = policy.max_retries if retries is None else retries

        for attempt in range(max_retries + 1):
            self._ensure_connected(generation)
            response = yield self._send_one(
                request, policy.response_timeout_s, generation
            )

            if not isinstance(response, (ProtoOAErrorRes, ProtoErrorRes)):
                return response

            retry_after = getattr(response, "retryAfter", 0)
            if response.errorCode in policy.retryable_codes and attempt < max_retries:
                delay = max(retry_after, policy.min_retry_delay_s)
                sleep = task.deferLater(cast(IReactorTime,reactor), delay, lambda: None)
                self._retry_sleeps.add(sleep)
                try:
                    yield sleep
                finally:
                    self._retry_sleeps.discard(sleep)
                continue

            raise ApiError.from_response(response, retry_after)

    @defer.inlineCallbacks
    def _send_one(self, request, timeout_s: float, generation: int):
        self._ensure_connected(generation)
        transport = self.client.active_transport
        d = self.client.send(request, responseTimeoutInSeconds=timeout_s)
        if not d.called:
            self.pending.add(d)
            d.addBoth(self._forget, d)
        message = yield d

        if (
            generation != self.active_generation
            or self._stopping
            or self.client.active_transport is not transport
        ):
            raise ConnectionError("Session changed while awaiting response")
        return Protobuf.extract(message)

    def _forget(self, result: Any, d: defer.Deferred[Any]) -> Any:
        self.pending.discard(d)
        return result

    def account_by_ctid(self, ctid: int | None):
        return next((a for a in self.accounts if a.ctid == ctid), None)

    def save_tokens(self) -> None:
        """Persist refreshed tokens through the existing config gateway."""

        by_label = {a.label: a for a in self.deps.all_accounts}
        for acc_cfg in self.accounts:
            a = by_label[acc_cfg.label]
            acc_cfg.access_token = a.access_token
            acc_cfg.refresh_token = a.refresh_token
        save_config(self.deps.config_path, self.deps.config)
