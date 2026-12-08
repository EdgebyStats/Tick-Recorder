"""Recorder — process lifecycle and top-level fatal-error policy."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from twisted.internet import defer, reactor, task

from tick__recorder.config.loader import ConfigError, load_config
from tick__recorder.config.schema import RecorderConfig
from tick__recorder.core.account import Account
from tick__recorder.core.session_deps import SessionDeps
from tick__recorder.network.host_session.session import HostSession
from tick__recorder.storage.constants import (
    BUFFER_FLUSH_INTERVAL_S,
    POSIX_CALL_INTERVAL_S,
)
from tick__recorder.storage.storage import SharedStorage
from tick__recorder.utility.logger import FlagLogger, get_logger
from tick__recorder.utility.reactor_types import Reactor
from tick__recorder.utility.telegram_notifier import TelegramNotifier

logger: FlagLogger = get_logger(name="tick.recorder")


class Recorder:
    """Own all host sessions and their process-wide shutdown policy."""

    def __init__(self, config_path: str | Path) -> None:
        self.config_path = Path(config_path).resolve()
        try:
            self.config: RecorderConfig = load_config(self.config_path)
        except ConfigError as exc:
            raise SystemExit(str(exc)) from exc

        self.client_id = self.config.client_id
        self.client_secret = self.config.client_secret
        
        accounts_by_session = {
            session.key: [Account.from_config(account) for account in session.accounts]
            for session in self.config.sessions
        }
        self.all_accounts = [
            account
            for session in self.config.sessions
            for account in accounts_by_session[session.key]
        ]

        self.shared_storage = SharedStorage(self.config.data_dir)
        notifier = TelegramNotifier(
            bot_token=self.config.telegram_bot_token,
            chat_id=self.config.telegram_chat_id,
        )
        deps = SessionDeps(
            shared_storage=self.shared_storage,
            client_id=self.client_id,
            client_secret=self.client_secret,
            all_accounts=self.all_accounts,
            config=self.config,
            config_path=self.config_path,
            notifier=notifier,
            on_fatal=self._on_session_fatal,
        )

        # [C1] see docs/config.md
        self.sessions: list[HostSession] = []
        self.sessions_by_key: dict[str, HostSession] = {}
        self.session_groups: dict[str, str] = {}
        for session_config in self.config.sessions:
            session = HostSession(
                deps,
                session_key=session_config.key,
                host_key=session_config.environment,
                accounts=accounts_by_session[session_config.key],
            )
            self.sessions.append(session)
            self.sessions_by_key[session_config.key] = session
            self.session_groups[session_config.key] = session_config.strategy_group

        self._storage_flusher: task.LoopingCall | None = None
        self._posix_call: task.LoopingCall | None = None
        self._shutdown_started = False

    def start(self) -> None:
        self._register_shutdown_hook()
        for session in self.sessions:
            session.start()
        self._start_storage_flusher()
        self._start_posix_call()

    def _start_storage_flusher(self) -> None:
        self._storage_flusher = task.LoopingCall(self.shared_storage.drain_buffers)
        self._storage_flusher.start(BUFFER_FLUSH_INTERVAL_S, now=False)

    def _start_posix_call(self) -> None:
        self._posix_call = task.LoopingCall(self.shared_storage.evict_page_cache)
        self._posix_call.start(POSIX_CALL_INTERVAL_S, now=False)

    def _register_shutdown_hook(self) -> None:
        cast(Reactor, reactor).addSystemEventTrigger(
            "before", "shutdown", lambda: self.shutdown()
        )

    def _on_session_fatal(self, host_key: str, reason: str) -> None:
        logger.error("Fatal host=%s reason=%s", host_key, reason)
        core = cast(Reactor, reactor)
        if core.running:
            core.stop()

    @defer.inlineCallbacks
    def shutdown(self):
        if self._shutdown_started:
            return
        self._shutdown_started = True

        stop_requests = []
        for session in self.sessions:
            try:
                stop_requests.append((session, session.stop()))
            except Exception as exc:        #noqa: BLE001
                logger.error("session_stop_failed host=%s error=%r", session.host_key, exc)

        if stop_requests:
            results: list[tuple[bool, Any]] = yield defer.DeferredList(
                [d for _session, d in stop_requests], consumeErrors=True
            )
            for (session, _stop_d), (succeeded, result) in zip(
                stop_requests, results, strict=True
            ):
                if not succeeded:
                    logger.error(
                        "session_stop_failed host=%s error=%r",
                        session.host_key,
                        result,
                    )

        if self._storage_flusher and self._storage_flusher.running:
            self._storage_flusher.stop()
        if self._posix_call and self._posix_call.running:
            self._posix_call.stop()

        self.shared_storage.event("SHUTDOWN_TRIGGERED")
        try:
            yield self.shared_storage.close_s()
            logger.info("storage_closed")
        except Exception as exc:    #noqa: BLE001
            cause = exc.subFailure.value if hasattr(exc, "subFailure") else exc
            logger.error("storage_close_failed_error=%r", cause)
