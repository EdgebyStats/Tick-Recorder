"""SessionDeps — the narrow contract HostSession receives (loose coupling)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from tick__recorder.utility.telegram_notifier import TelegramNotifier

if TYPE_CHECKING:
    from tick__recorder.config.loader import RecorderConfig
    from tick__recorder.core.account import Account
    from tick__recorder.storage.storage import SharedStorage


@dataclass(slots=True)
class SessionDeps:
    """Dependencies injected into HostSession for isolated lifecycle testing."""

    shared_storage: SharedStorage
    client_id: str
    client_secret: str
    all_accounts: list[Account]
    config: RecorderConfig
    config_path: Path
    notifier: TelegramNotifier | None = None
    on_fatal: Callable[[str, str], None] | None = None
