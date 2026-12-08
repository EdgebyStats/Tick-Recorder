"""Authenticated-connection silence detection for one HostSession."""

from __future__ import annotations

import time

from ctrader_open_api.messages.OpenApiMessages_pb2 import ProtoOAVersionReq
from twisted.internet import defer, reactor, task
from twisted.python.failure import Failure

from tick__recorder.utility.logger import FlagLogger, get_logger
from tick__recorder.utility.market_schedule import market_off_reason

logger: FlagLogger = get_logger(name="tick.sessionhealthcheck")


class ConnectionHealthMonitor:
    """Send at most one identity-bound active probe per silent period."""

    SILENCE_THRESHOLD_NS = 5_000_000_000
    QUIET_SILENCE_THRESHOLD_NS = 60_000_000_000
    PROBE_TIMEOUT_S = 5.0
    CHECK_INTERVAL_S = 2.0

    def __init__(self, session) -> None:
        self._session = session
        self._loop: task.LoopingCall | None = None
        self._probing = False
        self._probe_d: defer.Deferred | None = None
        self._probe_generation: int | None = None
        self._probe_transport = None

    def start(self) -> None:
        if self._loop is None:
            self._loop = task.LoopingCall(self._check)
        if not self._loop.running:
            self._loop.start(self.CHECK_INTERVAL_S, now=False)

    def stop(self) -> None:
        probe = self._probe_d
        self._probe_d = None
        self._probing = False
        self._probe_generation = None
        self._probe_transport = None
        if probe is not None and not probe.called:
            probe.cancel()
        if self._loop is not None and self._loop.running:
            self._loop.stop()

    def _check(self) -> None:
        s = self._session
        if not s.can_probe or self._probing:
            return

        last_recv = getattr(s.client, "last_recv_mono_ns", 0)
        if not last_recv:
            return

        silence_ns = time.monotonic_ns() - last_recv
        off_reason = market_off_reason(use_safe_open=False)
        silence_threshold_ns = (
            self.QUIET_SILENCE_THRESHOLD_NS
            if off_reason is not None
            else self.SILENCE_THRESHOLD_NS
        )
        if silence_ns < silence_threshold_ns:
            return

        generation = s.active_generation
        transport = s.client.active_transport
        if generation is None or transport is None:
            return

        probe_mode = "quiet" if off_reason is not None else "normal"
        self._probing = True
        self._probe_generation = generation
        self._probe_transport = transport
        logger.debug(
            "[%s] No traffic for %.1fs (mode=%s, market_off=%s) - sending active ping",
            s.session_key,
            silence_ns / 1e9,
            probe_mode,
            off_reason,
        )
        try:
            d = s.client.send(ProtoOAVersionReq())
            self._probe_d = d
            d.addTimeout(self.PROBE_TIMEOUT_S, reactor)
            d.addCallbacks(
                self._on_probe_ok,
                self._on_probe_failed,
                callbackArgs=(generation, transport),
                errbackArgs=(generation, transport, off_reason),
            )
            d.addBoth(self._release_probe, generation, transport)
        except Exception as exc:        #noqa: BLE001
            self._release_probe(None, generation, transport)
            logger.warning(
                "[%s] Active ping send raised synchronously: %s", s.session_key, exc
            )

    def _probe_is_current(self, generation: int, transport) -> bool:
        s = self._session
        return (
            self._probing
            and self._probe_generation == generation
            and self._probe_transport is transport
            and s.can_probe
            and s.active_generation == generation
            and s.client.active_transport is transport
        )

    def _release_probe(self, result, generation: int, transport):
        if (
            self._probe_generation == generation
            and self._probe_transport is transport
        ):
            self._probe_d = None
            self._probing = False
            self._probe_generation = None
            self._probe_transport = None
        return result

    def _on_probe_ok(self, result, _generation: int, _transport):
        return result

    def _on_probe_failed(
        self,
        failure: Failure,
        generation: int,
        transport,
        off_reason: str | None,
    ) -> None:
        # [S4] see docs/session.md
        if not self._probe_is_current(generation, transport):
            return

        s = self._session
        probe_mode = "quiet" if off_reason is not None else "normal"
        silence_threshold_s = (
            self.QUIET_SILENCE_THRESHOLD_NS / 1e9
            if off_reason is not None
            else self.SILENCE_THRESHOLD_NS / 1e9
        )
        market_context = off_reason or "MARKET_OPEN"
        logger.warning(
            "[%s] Active ping-pong failed (mode=%s, market_off=%s, err=%s) - aborting socket",
            s.session_key,
            probe_mode,
            off_reason,
            failure.getErrorMessage(),
        )
        try:
            transport.abortConnection()
        except Exception:
            logger.exception("[%s] Failed to abort unhealthy transport", s.session_key)

        s.alerts.send(
            alert_key="connection_probe_failed",
            title=f"CONNECTION PROBE FAILED: SESSION ({s.session_key})",
            cooldown_s=s.BLACKHOLE_ALERT_COOLDOWN_S,
            generation=generation,
            extra_lines=[
                f"Mode: {probe_mode}; market context: {market_context}",
                (
                    f"No correlated probe response within {self.PROBE_TIMEOUT_S:.0f}s "
                    f"after {silence_threshold_s:.0f}s of inbound silence; "
                    "aborting the current connection for reconnect."
                ),
                "The timeout does not identify whether the outbound or inbound path failed.",
            ],
        )