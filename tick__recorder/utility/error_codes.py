from twisted.internet import defer
from twisted.internet.error import ConnectionDone, ConnectionLost

# TWISTED LIBRARY ERRORS AND CONNECTION ERROR 
CALL_ERRORS = (
    defer.TimeoutError,
    defer.CancelledError,
    ConnectionLost,
    ConnectionDone, 
    ConnectionError, 
    TimeoutError,
)

# -------------------------------------------------------------------------------------
# cTRADER API ERRORS 
# -------------------------------------------------------------------------------------

# 1. FATAL AUTH / CREDENTIAL / CONFIG ERRORS
# Do NOT retry blindly—stop session, refresh access token, or fix config/account ID.
AUTH_AND_CONFIG_ERRORS = frozenset({
    "OA_AUTH_TOKEN_EXPIRED",
    "ACCOUNT_NOT_AUTHORIZED",
    "CH_CLIENT_AUTH_FAILURE",
    "CH_CLIENT_NOT_AUTHENTICATED",
    "CH_ACCESS_TOKEN_INVALID",
    "CH_CTID_TRADER_ACCOUNT_NOT_FOUND",
    "CH_OA_CLIENT_NOT_FOUND",
    "CHANNEL_IS_BLOCKED",
    "ENTITY_NOT_FOUND",
    "INVALID_REQUEST",
    "UNSUPPORTED_MESSAGE",
    "BLOCKED_PAYLOAD_TYPE",
    "FRAME_TOO_LONG",
})

# 2. TRANSIENT / RATE-LIMIT / SERVER ERRORS
# Safe to retry in call() with backoff / retryAfter delay.
RETRYABLE_SERVER_ERRORS = frozenset({
    "TIMEOUT_ERROR",
    "CANT_ROUTE_REQUEST",
    "CH_SERVER_NOT_REACHABLE",
    "REQUEST_FREQUENCY_EXCEEDED",
    "SERVER_IS_UNDER_MAINTENANCE",
    "CONNECTIONS_LIMIT_EXCEEDED",
    "CONCURRENT_MODIFICATION",
    "UNKNOWN_ERROR",
})

# 3. IDEMPOTENT / NON-FATAL STATE ERRORS (Tick Recorder Specific)
# Safe to ignore or log as warning without crashing or retrying.
IGNORABLE_STATE_ERRORS = frozenset({
    "ALREADY_SUBSCRIBED",
    "NOT_SUBSCRIBED_TO_SPOTS",
    "ALREADY_LOGGED_IN",
    "CH_CLIENT_ALREADY_AUTHENTICATED",
})

# 4. SYMBOL / MARKET STATE ERRORS
# Specific symbol is invalid or closed—skip that symbol rather than killing the whole connection.
SYMBOL_OR_MARKET_ERRORS = frozenset({
    "SYMBOL_NOT_FOUND",
    "UNKNOWN_SYMBOL",
    "MARKET_CLOSED",
    "SYMBOL_HAS_HOLIDAY",
    "NO_QUOTES",
    "INCORRECT_BOUNDARIES",
})
