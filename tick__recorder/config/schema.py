"""Pydantic schemas for the recorder/bot configuration."""

from __future__ import annotations

from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_KEY_PATTERN = r"^[A-Za-z0-9_-]+$"

class _ConfigBase(BaseModel):
    """Shared config settings and _comment stripping for all schema models."""

    model_config = ConfigDict(
    extra="forbid",     # Reject unknown fields - catches typos
    str_strip_whitespace=True, 
    )

    @model_validator(mode="before")
    @classmethod 
    def strip_underscored_fields(cls, data: object) -> object: 
        """Allow _comment and similar documentation fields by stripping them."""

        if isinstance(data, dict):
            return {k: v for k, v in data.items() if not k.startswith("_")}
        return data

class AccountConfig(_ConfigBase):
    """One cTrader account to be recorded/traded."""

    label: str = Field(
                ...,
                min_length = 1, 
                pattern=_KEY_PATTERN,
                description="Globally unique human-readable account identifier",
    )
    login: int = Field(..., gt=0, description="cTrader login (traderLogin) of Broker - Numeric Value")
    access_token: str = Field(..., min_length=1, repr=False, description="cTrader OAuth access token")
    refresh_token: str = Field(..., min_length=1, repr=False, description="cTrader OAuth refresh token")
    host: Literal["demo", "live"] = Field(default="demo", description="Broker environment ('demo' or 'live')")
    symbols: list[str] = Field(..., min_length=1, description="Symbols to record")
    firm_timezone: str = Field(
        default = "Europe/Prague",
        description=("IANA timezone name for firm's trading day boundary."),
    )
    
    @field_validator("symbols")
    @classmethod
    def normalize_symbols(cls, symbols: list[str]) -> list[str]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for symbol in symbols:
            cleaned_symbol = symbol.strip()
            if not cleaned_symbol:
                raise ValueError("symbol entries must not be empty")
            if cleaned_symbol not in seen:
                seen.add(cleaned_symbol)
                cleaned.append(cleaned_symbol)
        return cleaned

    @field_validator("firm_timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(
                f"Invalid IANA timezone: {value!r}; use 'Europe/Prague', "
                "'Asia/Jerusalem', etc."
            ) from exc
        return value


class SessionConfig(_ConfigBase):
    """One logical connection with its environment and strategy assignment."""

    key: str = Field(..., min_length=1, pattern=_KEY_PATTERN)
    environment: Literal["demo", "live"]
    strategy_group: str = Field(..., min_length=1, pattern=_KEY_PATTERN)
    accounts: list[AccountConfig] = Field(..., min_length=1)

    @field_validator("environment", mode="before")
    @classmethod
    def normalize_environment(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value
    


class RecorderConfig(_ConfigBase):
    """Top-level configuration containing one or more logical sessions."""

    client_id: str = Field(..., min_length=1, description="cTrader application OAuth ID")
    client_secret: str = Field(
        ..., min_length=1, repr=False, description="cTrader application OAuth secret"
    )
    sessions: list[SessionConfig] = Field(..., min_length=1)
    data_dir: str = Field(default="ticks", min_length=1)
    telegram_bot_token: str | None = Field(
        default=None, repr=False, description="Telegram bot token for alerts"
    )
    telegram_chat_id: str | int | None = Field(
        default=None, description="Telegram chat ID for alerts"
    )

    @model_validator(mode="before")
    @classmethod
    def reject_flat_accounts(cls, data: object) -> object:
        # [C2] see docs/config.md
        if isinstance(data, dict) and "accounts" in data:
            raise ValueError(
                "top-level 'accounts' is no longer supported; move every account "
                "under 'sessions' and configure each session's key, environment, "
                "and strategy_group"
            )
        return data

    @model_validator(mode="after")
    def validate_unique_identities(self) -> RecorderConfig:
        # [C2] see docs/config.md
        session_keys = [session.key for session in self.sessions]
        duplicate_keys = sorted(
            {key for key in session_keys if session_keys.count(key) > 1}
        )
        if duplicate_keys:
            raise ValueError(f"duplicate session keys: {duplicate_keys}")

        accounts = [
            (session, account)
            for session in self.sessions
            for account in session.accounts
        ]
        labels = [account.label for _session, account in accounts]
        duplicate_labels = sorted(
            {label for label in labels if labels.count(label) > 1}
        )
        if duplicate_labels:
            raise ValueError(f"duplicate account labels: {duplicate_labels}")

        identities = [
            (session.environment, account.login) for session, account in accounts
        ]
        duplicate_identities = sorted(
            {identity for identity in identities if identities.count(identity) > 1}
        )
        if duplicate_identities:
            raise ValueError(
                "duplicate account assignments (environment, login): "
                f"{duplicate_identities}"
            )
        return self