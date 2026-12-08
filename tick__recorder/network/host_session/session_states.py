from enum import Enum, auto


class SessionState(Enum):
    DISCONNECTED = auto()
    CONNECTING = auto()
    TLS_HANDSHAKE = auto()
    APP_AUTH = auto()
    ACCOUNT_SETUP = auto()
    ACTIVE = auto()
    STOPPING = auto()
    STOPPED = auto()
    FATAL = auto()
