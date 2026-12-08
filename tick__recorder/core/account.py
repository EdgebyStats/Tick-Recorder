"""Account configuration, connection-scoped state, and readiness facts."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum, auto
from typing import TYPE_CHECKING, Any

from tick__recorder.config.schema import AccountConfig

if TYPE_CHECKING:
    from collections.abc import Mapping


class AccountState(Enum):
    NOT_READY = auto()
    DISCOVERING = auto()
    AUTHORIZING = auto()
    LOADING_METADATA = auto()
    SUBSCRIBING = auto()
    READY = auto()
    RETRY_WAIT = auto()
    FATAL = auto()


@dataclass
class Account:
    """One cTrader account with independent setup and readiness state."""

    label: str
    login: int
    access_token: str = field(repr=False)
    symbol_names: list[str | int]
    refresh_token: str = field(default="", repr=False)
    firm_timezone: str = "Europe/Prague"

    ctid: int | None = None
    symbols: dict[int, str] = field(default_factory=dict)
    state: AccountState = AccountState.NOT_READY
    setup_running: int | bool = False
    ready_generation: int | None = None
    retry_count: int = 0
    last_error: str | None = None

    @classmethod
    def from_config(cls, cfg: AccountConfig | Mapping[str, Any]) -> Account:
        """Build an Account from an AccountConfig model or raw config dict."""

        validated = (
            cfg
            if isinstance(cfg, AccountConfig)
            else AccountConfig.model_validate(cfg)
        )
        return cls(
            label=validated.label,
            login=validated.login,
            access_token=validated.access_token,
            refresh_token=validated.refresh_token,
            symbol_names=list(validated.symbols),
            firm_timezone=validated.firm_timezone,
        )

    @property
    def is_ready(self) -> bool:
        return self.state is AccountState.READY

    @property
    def subscribed(self) -> bool:
        """Compatibility view for older callers; AccountState is authoritative."""
        return self.is_ready

    @subscribed.setter
    def subscribed(self, value: bool) -> None:
        self.state = AccountState.READY if value else AccountState.NOT_READY
        if not value:
            self.ready_generation = None

    def reset_session(self) -> None:
        """Clear facts derived from one physical connection."""
        self.ctid = None
        self.symbols.clear()
        self.state = AccountState.NOT_READY
        self.setup_running = False
        self.ready_generation = None
        self.retry_count = 0
        self.last_error = None

    def __repr__(self) -> str:
        return (
            f"Account(label={self.label!r}, login={self.login!r}, "
            f"state={self.state.name})"
        )
