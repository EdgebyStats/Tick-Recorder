from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol


class DelayedCall(Protocol):
    def active(self) -> bool:
        ...

    def cancel(self) -> None:
        ...


class Reactor(Protocol):
    running: bool

    def callLater(
        self,
        delay: float,
        callable: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> DelayedCall:
        ...

    def addSystemEventTrigger(
        self,
        phase: str,
        eventType: str,
        callable: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        ...

    def stop(self) -> None:
        ...