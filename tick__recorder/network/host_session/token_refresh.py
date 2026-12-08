"""Token refresh logic -- TokenRefreshMixin."""

from __future__ import annotations

from typing import ClassVar

from ctrader_open_api.messages.OpenApiMessages_pb2 import ProtoOARefreshTokenReq
from twisted.internet import defer


class TokenRefreshMixin:
    """Token refresh logic. 

    Mixed into HostSession, provides:
    - refresh_token(a): refreshes an expired access token, updates all accounts sharing that token,
    persists to config.
    """
    _refresh_locks: ClassVar[dict[str, defer.DeferredLock]] = {} 

    @defer.inlineCallbacks
    def refresh_token(self, a, generation):
        token_before_lock = a.access_token 
        lock = self._refresh_locks.setdefault(token_before_lock, defer.DeferredLock())

        # 1. Acquire the lock (if another account is refreshing this token, pause here)
        yield lock.acquire()
        try:
            if a.access_token != token_before_lock:
                return 

            res = yield self.call(ProtoOARefreshTokenReq(refreshToken= a.refresh_token),
            generation = generation,
            )

            for acc in self.deps.all_accounts:
                if acc.access_token == token_before_lock:
                    acc.access_token = res.accessToken
                    acc.refresh_token = res.refreshToken 

            self.save_tokens()
            self.shared_storage.event(
                "TOKEN_REFRESHED",
                session=self.session_key,
                host=self.host_key,
                label=a.label, 
                expires_in_s=res.expiresIn,
            )

        finally:
            # Always release the lock 
            lock.release()

            self._refresh_locks.pop(token_before_lock, None)
