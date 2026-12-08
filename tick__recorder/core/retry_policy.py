"""Retry policy and API error class."""

from __future__ import annotations

from dataclasses import dataclass

from tick__recorder.storage.constants import REQUEST_TIMEOUT_S
from tick__recorder.utility.error_codes import RETRYABLE_SERVER_ERRORS


@dataclass
class RetryPolicy:
    response_timeout_s: float = REQUEST_TIMEOUT_S
    max_retries: int = 5
    retryable_codes: frozenset[str] = RETRYABLE_SERVER_ERRORS
    min_retry_delay_s: float = 1.0 
