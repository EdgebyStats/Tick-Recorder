"""RecordingProtocol — per-connection TLS and transport lifecycle events."""

from __future__ import annotations

import time
from collections import deque
from typing import Any, cast

from ctrader_open_api import TcpProtocol
from twisted.internet import reactor
from twisted.internet.interfaces import IHandshakeListener
from zope.interface import implementer

from tick__recorder.utility.logger import FlagLogger, get_logger
from tick__recorder.utility.reactor_types import Reactor

logger: FlagLogger = get_logger("tick.protocol")


@implementer(IHandshakeListener)
class RecordingProtocol(TcpProtocol):
    """TcpProtocol with isolated send state and identity-bearing callbacks."""

    TLS_HANDSHAKE_TIMEOUT_S = 10.0

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._tls_guard = None
        self._tls_ready_notified = False
        self._generation: int | None = None
        self._disconnect_reported = False

    def _cancel_tls_guard(self) -> None:
        if self._tls_guard is not None:
            if self._tls_guard.active():
                self._tls_guard.cancel()
            self._tls_guard = None

    def connectionMade(self) -> None:
        # [P2][P3][P5] see docs/protocol.md
        self._send_queue: deque[Any] = deque()
        self._send_task = None
        self._lastSendMessageTime = None
        self._tls_ready_notified = False
        self._disconnect_reported = False
        self._tls_guard = cast(Reactor, reactor).callLater(
            self.TLS_HANDSHAKE_TIMEOUT_S, self._on_tls_hang
        )

        client = getattr(self.factory, "client", None)
        if client is not None:
            client.active_transport = self.transport

        super().connectionMade()
        if client is not None:
            self._generation = getattr(client, "current_generation", None)

    def handshakeCompleted(self) -> None:
        self._notify_tls_ready()

    def _notify_tls_ready(self) -> None:
        # [P5] see docs/protocol.md
        self._cancel_tls_guard()
        if self._tls_ready_notified:
            return

        client = getattr(self.factory, "client", None)
        generation = self._generation
        if generation is None and client is not None:
            generation = getattr(client, "current_generation", None)
        if (
            client is None
            or generation is None
            or getattr(client, "active_transport", None) is not self.transport
        ):  
            return

        self._tls_ready_notified = True
        on_tls_ready = getattr(client, "on_tls_ready", None)
        if callable(on_tls_ready):
            try:
                on_tls_ready(generation=generation, transport=self.transport)
            except Exception:
                logger.exception("TLS-ready callback failed; aborting socket")
                if self.transport is not None:
                    self.transport.abortConnection()

    def connectionLost(self, reason) -> None:  # type: ignore[override]
        # [P6] see docs/protocol.md
        self._cancel_tls_guard()
        client = getattr(self.factory, "client", None)
        transport = self.transport
        generation = self._generation

        try:
            super().connectionLost(reason)
        finally:
            try:
                on_transport_lost = getattr(client, "on_transport_lost", None)
                if not self._disconnect_reported and callable(on_transport_lost):
                    self._disconnect_reported = True
                    on_transport_lost(
                        client,
                        reason,
                        generation=generation,
                        transport=transport,
                    )
            finally:
                if (
                    client is not None
                    and getattr(client, "active_transport", None) is transport
                ):
                    client.active_transport = None

    def stringReceived(self, data: bytes) -> None:
        # [P2][P5] see docs/protocol.md
        client = self.factory.client
        client.last_recv_mono_ns = time.monotonic_ns()
        client.last_recv_ns = time.time_ns()
        super().stringReceived(data)

    def _on_tls_hang(self) -> None:
        # [P1] see docs/protocol.md
        self._tls_guard = None
        if self._tls_ready_notified:
            return

        logger.warning(
            "TLS HANDSHAKE timed out after %.1fs; aborting socket",
            self.TLS_HANDSHAKE_TIMEOUT_S,
        )
        client = getattr(self.factory, "client", None)
        try:
            on_tls_hang = getattr(client, "on_tls_hang", None)
            if callable(on_tls_hang):
                peer = self.transport.getPeer() if self.transport is not None else None
                on_tls_hang(peer=peer, timeout_s=self.TLS_HANDSHAKE_TIMEOUT_S)
        except Exception:
            logger.exception("Failed to dispatch on_tls_hang alert callback")
        finally:
            if self.transport is not None:
                self.transport.abortConnection()
