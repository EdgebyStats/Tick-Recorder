"""Application bootstrap and independent per-account setup state machines."""

from __future__ import annotations

import logging
from typing import cast

from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOAAccountAuthReq,
    ProtoOAApplicationAuthReq,
    ProtoOAGetAccountListByAccessTokenReq,
    ProtoOASubscribeDepthQuotesReq,
    ProtoOASubscribeSpotsReq,
    ProtoOASymbolByIdReq,
    ProtoOASymbolsListReq,
    ProtoOATraderReq,
)
from google.protobuf.json_format import MessageToDict
from twisted.internet import defer, reactor

from tick__recorder.core.account import Account, AccountState
from tick__recorder.core.api_error import (
    AlreadyInStateError,
    ApiError,
    AuthConfigError,
    NoConfiguredSymbolsError,
    SymbolMarketError,
    TransientApiError,
)
from tick__recorder.storage.constants import SETUP_RETRY_DELAY_S
from tick__recorder.utility.error_codes import CALL_ERRORS
from tick__recorder.utility.reactor_types import Reactor
from tick__recorder.utility.time_utils import utc_now_iso
from tick__recorder.utility.hostsessionbase_types import HostSessionBase

from .session_states import SessionState

logger = logging.getLogger("tick.network")


class AccountSetupMixin(HostSessionBase):
    """Run application bootstrap once and repair accounts independently."""

    @defer.inlineCallbacks
    def setup_all(self, generation: int):
        if not self._is_current(generation):
            return
        self._set_state(SessionState.APP_AUTH, generation)
        try:
            yield self.call(
                ProtoOAApplicationAuthReq(
                    clientId=self.deps.client_id,
                    clientSecret=self.deps.client_secret,
                ),
                generation=generation,
            )
        except CALL_ERRORS as exc:
            logger.warning("[%s] Application auth incomplete: %r", self.session_key, exc)
            self.request_reconnect("application_auth_incomplete", generation)
            return
        except AuthConfigError as exc:
            reason = f"{exc.error_code}: {exc.description}"
            logger.warning("[%s] Fatal application auth: %s", self.session_key, reason)
            self._enter_fatal(reason, generation)
            return
        except TransientApiError as exc:
            logger.warning(
                "[%s] Application auth transient failure: %s",
                self.session_key,
                exc.error_code,
            )
            self.request_reconnect("application_auth_transient_failure", generation)
            return

        if not self._is_current(generation):
            return
        self.shared_storage.event(
            "APP_AUTHORIZED", 
            session = self.session_key,
            host=self.host_key, 
            generation=generation,
        )
        self.health_monitor.start()
        if not self._set_state(SessionState.ACCOUNT_SETUP, generation):
            return

        for account in self.accounts:
            if generation != self.active_generation or self._stopping:
                return
            yield self.setup_account(account, generation)

        self._set_state(SessionState.ACTIVE, generation)

    @defer.inlineCallbacks
    def setup_account(self, a: Account, generation: int):
        # [S3][S4] see docs/session.md
        if (
            not self._is_current(generation)
            or self.state not in (SessionState.ACCOUNT_SETUP, SessionState.ACTIVE)
            or a.is_ready
            or a.state is AccountState.FATAL
        ):
            return

        if a.setup_running == generation:
            return
        a.setup_running = generation

        try:
            yield self._setup_account(a, generation)
        except CALL_ERRORS as exc:
            logger.warning(
                "[%s/%s] Setup connection/timeout: %r",
                self.session_key,
                a.label,
                exc,
            )
            self._retry_account(a, generation, repr(exc))
        except NoConfiguredSymbolsError as exc:
            self._account_fatal(a, generation, exc.description)
        except AuthConfigError as exc:
            reason = f"{exc.error_code}: {exc.description}"
            self._account_fatal(a, generation, reason)
        except TransientApiError as exc:
            reason = f"{exc.error_code}: {exc.description}"
            logger.warning(
                "[%s/%s] Transient setup failure: %s",
                self.session_key,
                a.label,
                reason,
            )
            self._retry_account(a, generation, reason)
        except SymbolMarketError as exc:
            reason = f"{exc.error_code}: {exc.description}"
            logger.warning(
                "[%s/%s] Symbol/market setup issue: %s",
                self.session_key,
                a.label,
                reason,
            )
            self._retry_account(a, generation, reason)
        finally:
            if a.setup_running == generation:
                a.setup_running = False

    def _set_account_state(
        self,
        a: Account,
        new_state: AccountState,
        generation: int,
        error: str | None = None,
    ) -> bool:
        if generation != self.active_generation or self._stopping:
            return False
        a.state = new_state
        a.last_error = error
        if new_state is AccountState.READY:
            a.ready_generation = generation
        else:
            a.ready_generation = None
        return True

    def _retry_account(self, a: Account, generation: int, reason: str) -> None:
        if not self._is_current(generation):
            return
        a.retry_count += 1
        self._set_account_state(a, AccountState.RETRY_WAIT, generation, reason)
        self.schedule_setup(a, SETUP_RETRY_DELAY_S, generation)

    def _account_fatal(
        self, a: Account, generation: int, reason: str
    ) -> None:
        if not self._set_account_state(a, AccountState.FATAL, generation, reason):
            return
        self.shared_storage.event(
            "ACCOUNT_FATAL",
            session = self.session_key,
            host=self.host_key,
            generation=generation,
            label=a.label,
            reason=reason,
        )
        self.alerts.send(
            alert_key=f"account_fatal:{a.label}",
            title=f"ACCOUNT SETUP FATAL: {a.label}",
            cooldown_s=60.0,
            generation=generation,
            extra_lines=[reason, "Other accounts remain independent."],
        )

    def schedule_setup(self, a: Account, delay: float, generation: int) -> None:
        # [S4] see docs/session.md
        if not self._is_current(generation):
            return
        delayed = cast(Reactor, reactor).callLater(
            delay, self._run_scheduled_setup, a, generation
        )
        self._retry_calls.add(delayed)
        self.shared_storage.event(
            "ACCOUNT_RETRY_SCHEDULED",
            session = self.session_key,
            host=self.host_key,
            generation=generation,
            label=a.label,
            delay_s=delay,
            retry_count=a.retry_count,
        )

    def _run_scheduled_setup(self, a: Account, generation: int) -> None:
        self._retry_calls = {call for call in self._retry_calls if call.active()}
        if not self._is_current(generation):
            return
        d = self.setup_account(a, generation)
        d.addErrback(self._unexpected_account_failure, a, generation)

    def _unexpected_account_failure(
        self, failure, a: Account, generation: int
    ) -> None:
        logger.error(
            "[%s/%s/%s] Unexpected setup failure: %s",
            self.session_key, 
            self.host_key,
            a.label,
            failure.getErrorMessage(),
        )
        self._retry_account(a, generation, failure.getErrorMessage())
        return None

    @defer.inlineCallbacks
    def _setup_account(self, a: Account, generation: int):
        self._set_account_state(a, AccountState.DISCOVERING, generation)
        try:
            accounts_list = yield self.call(
                ProtoOAGetAccountListByAccessTokenReq(accessToken=a.access_token),
                generation=generation,
            )
        except ApiError as exc:
            if exc.error_code == "CH_ACCESS_TOKEN_INVALID" and a.refresh_token:
                yield self.refresh_token(a, generation)
                accounts_list = yield self.call(
                    ProtoOAGetAccountListByAccessTokenReq(
                        accessToken=a.access_token
                    ),
                    generation=generation,
                )
            else:
                raise

        entry = next(
            (
                item
                for item in accounts_list.ctidTraderAccount
                if item.traderLogin == a.login
            ),
            None,
        )
        if entry is None:
            from tick__recorder.core.api_error import AccountNotOnTokenError

            raise AccountNotOnTokenError(a.login)
        if entry.isLive != (self.host_key == "live"):
            from tick__recorder.core.api_error import EnvironmentMismatchError

            raise EnvironmentMismatchError(a.login, entry.isLive)

        a.ctid = entry.ctidTraderAccountId
        self._set_account_state(a, AccountState.AUTHORIZING, generation)
        yield self.call(
            ProtoOAAccountAuthReq(
                ctidTraderAccountId=a.ctid, accessToken=a.access_token
            ),
            generation=generation,
        )
        self.shared_storage.event(
            "ACCOUNT_AUTHORIZED",
            session=self.session_key, 
            host=self.host_key,
            label=a.label,
            login=a.login,
            ctid=a.ctid,
            generation=generation,
        )

        self._set_account_state(a, AccountState.LOADING_METADATA, generation)
        trader = yield self.call(
            ProtoOATraderReq(ctidTraderAccountId=a.ctid), generation=generation
        )
        symbols = yield self.call(
            ProtoOASymbolsListReq(ctidTraderAccountId=a.ctid),
            generation=generation,
        )

        by_name = {s.symbolName.upper(): s for s in symbols.symbol}
        wanted = []
        for name in a.symbol_names:
            symbol = by_name.get(str(name).upper())
            if symbol is None:
                logger.warning("[%s/%s] Symbol not found: %s", 
                    self.session_key, 
                    a.label,
                    name,
                )
            else:
                wanted.append(symbol)
        if not wanted:
            raise NoConfiguredSymbolsError(a.login)

        details = yield self.call(
            ProtoOASymbolByIdReq(
                ctidTraderAccountId=a.ctid,
                symbolId=[s.symbolId for s in wanted],
            ),
            generation=generation,
        )
        a.symbols = {s.symbolId: s.symbolName for s in wanted}

        self.shared_storage.meta(
            a.label,
            {
                "recorded_utc": utc_now_iso(),
                "session": self.session_key,
                "environment": self.host_key,
                "generation": generation,
                "account": MessageToDict(entry),
                "trader": MessageToDict(trader.trader),
                "recorded_symbols": [MessageToDict(s) for s in details.symbol],
                "all_symbols": [MessageToDict(s) for s in symbols.symbol],
            },
        )

        self._set_account_state(a, AccountState.SUBSCRIBING, generation)
        try:
            yield self.call(
                ProtoOASubscribeSpotsReq(
                    ctidTraderAccountId=a.ctid,
                    symbolId=list(a.symbols),
                    subscribeToSpotTimestamp=True,
                ),
                generation=generation,
            )
        except AlreadyInStateError:
            pass

        try:
            yield self.call(
                ProtoOASubscribeDepthQuotesReq(
                    ctidTraderAccountId=a.ctid,
                    symbolId=[next(iter(a.symbols))],
                ),
                generation=generation,
            )
        except ApiError as exc:
            self.shared_storage.event(
                "DEPTH_SUBSCRIBE_FAILED",
                session=self.session_key, 
                host=self.host_key,
                label=a.label,
                code=exc.error_code,
                generation=generation,
            )

        a.retry_count = 0
        self._set_account_state(a, AccountState.READY, generation)
