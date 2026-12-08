from __future__ import annotations

from typing import TYPE_CHECKING, Any

from twisted.internet import defer

from tick__recorder.utility.reactor_types import DelayedCall

from tick__recorder.network.host_session.session_states import SessionState

if TYPE_CHECKING:
    from tick__recorder.core.account import Account, AccountState
    from tick__recorder.core.session_deps import SessionDeps
    from tick__recorder.storage.storage import SharedStorage
    from tick__recorder.utility.telegram_alert_sender import TelegramAlerts


class HostSessionBase:
    deps: SessionDeps
    session_key: str
    host_key: str
    shared_storage: SharedStorage
    alerts: TelegramAlerts
    accounts: list[Account]

    client: Any
    health_monitor: Any
    state: SessionState
    active_generation: int | None

    _stopping: bool
    _dispatch: dict[int, Any]
    _retry_calls: set[DelayedCall]

    def _is_current(self, generation: int, transport: Any = None) -> bool:
        raise NotImplementedError

    def _set_state(
        self,
        new_state: SessionState,
        generation: int | None = None,
    ) -> bool:
        raise NotImplementedError

    def call(
        self,
        request: Any,
        generation: int,
        retries: int | None = None,
    ) -> defer.Deferred[Any]:
        raise NotImplementedError

    def schedule_setup(
        self,
        account: Account,
        delay: float,
        generation: int,
    ) -> None:
        raise NotImplementedError

    def _set_account_state(
        self,
        account: Account,
        new_state: AccountState,
        generation: int,
        error: str | None = None,
    ) -> bool:
        raise NotImplementedError

    def request_reconnect(self, reason: str, generation: int, transport: Any = None) -> bool:
        raise NotImplementedError

    def account_by_ctid(self, ctid: int) -> Account | None: 
        raise NotImplementedError
    
    def _enter_fatal(self, reason: str, generation: int) -> None: 
        raise NotImplementedError

    def refresh_token(self, a: Account, generation: int) -> defer.Deferred[Any]:
        raise NotImplementedError