"""Retry policy and API error class."""

from __future__ import annotations

from tick__recorder.utility.error_codes import (
    AUTH_AND_CONFIG_ERRORS,
    IGNORABLE_STATE_ERRORS,
    SYMBOL_OR_MARKET_ERRORS,
)


class ApiError(Exception):
    """Raised when the cTrader server returns an error response."""

    def __init__(self, error_code: str,  description: str = "", retry_after: int = 0):
        super().__init__(f"{error_code}: {description}")
        self.error_code = error_code 
        self.retry_after = retry_after
        self.description = description

    @classmethod 
    def from_response(cls, response, retry_after) -> ApiError:
        code = response.errorCode
        desc = getattr(response, "description", "")

        if code in AUTH_AND_CONFIG_ERRORS:
            return AuthConfigError(code, desc, retry_after)
        if code in SYMBOL_OR_MARKET_ERRORS: 
            return SymbolMarketError(code, desc, retry_after)
        if code in IGNORABLE_STATE_ERRORS:
            return AlreadyInStateError(code, desc, retry_after)
        return TransientApiError(code, desc, retry_after)


class AuthConfigError(ApiError):
    """Wrong clientId/secret, expired token, invalid account ID."""

class SymbolMarketError(ApiError):
    """Bad symbolId or market/symbol closed."""

class AlreadyInStateError(ApiError):
    """Already subscribed or already subscribed to spots -> Already authenticated or already subscribed to spots"""


class TransientApiError(ApiError):
    """Rate limit, server maintenance, or temporary routing issue."""

class AccountNotOnTokenError(AuthConfigError):
    """Configured trading login is missing from the OAuth access token."""
    def __init__(self, login: int):
        super().__init__(
            error_code = "ACCOUNT_NOT_ON_TOKEN", 
            description = (
                f"login {login} is not on this access token; "
                "regenerate it and tick this account on the consent screen"
            ),
        )

class EnvironmentMismatchError(AuthConfigError):
    """Account is live/demo, which does not match the configured host environment."""
    def __init__(self, login: int, is_live: bool):
        env = "live" if is_live else "demo"
        super().__init__(
            error_code="ENVIRONMENT_MISMATCH",
            description=f'login {login} is {env}; set host to "{env}" in the config',
        )


class NoConfiguredSymbolsError(SymbolMarketError):
    """None of the configured symbols exist on this broker/account."""
    def __init__(self, login: int | None = None):
        prefix = f"login {login}: " if login is not None else ""
        super().__init__(
            error_code="NO_CONFIGURED_SYMBOLS",
            description=f"{prefix}none of the configured symbols exist on this account",
        )

