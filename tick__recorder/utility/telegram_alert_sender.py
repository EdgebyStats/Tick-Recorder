"""Rate-limited alert formatting, logging, and notifier dispatch."""

from __future__ import annotations

import time
from typing import Any, Protocol

from twisted.internet.interfaces import IAddress

from tick__recorder.utility.logger import get_logger

logger = get_logger("tick.alerts")

class Notifier(Protocol):
    def send(self, msg: str) -> Any: ...

class TelegramAlerts:
    """Manages cooldowns and dispatches formatted alerts for a single HostSession."""

    def __init__(
        self, 
        session_key: str, 
        host_key: str, 
        notifier: Notifier | None = None
    ) -> None:
        self.session_key = session_key
        self.host_key = host_key
        self.notifier = notifier
        self._timestamps: dict[str, float] = {}

    def send(
        self,
        alert_key: str,
        title: str,
        cooldown_s: float,
        generation: int,
        peer: IAddress | None = None,
        extra_lines: list[str] | None = None,
    ) -> bool:
        """Log and send an alert if its cooldown has elapsed. Returns True if sent."""
        now = time.monotonic()
        last_ts = self._timestamps.get(alert_key, -float("inf"))
        if (now - last_ts) < cooldown_s:
            return False
        self._timestamps[alert_key] = now

        peer_str = f"{peer.host}:{peer.port}" if peer and hasattr(peer, "host") else "unknown"
        lines = [
            f"⚠️ [Tick-Recorder] {title}",
            f"Session: {self.session_key}",
            f"Host: {self.host_key} ({peer_str})",
            f"Generation: {generation}",
        ]
        if extra_lines:
            lines.extend(extra_lines)

        msg = "\n".join(lines)
        logger.warning(msg)

        if self.notifier:
            self.notifier.send(msg)
        return True