# cTrader Logical-Session Tick Recorder

A Twisted-based market-data recorder for one or more cTrader Open API accounts, with independently supervised logical sessions, account-local lifecycle state, raw protobuf payload capture, and a foundational strategy/risk pipeline for a future trading bot.

The project was designed for FTMO and other cTrader environments. It supports multiple logical sessions such as `fx-live`, `metals-demo`, and `indices-demo`, including several independent sessions connected to the same `demo` or `live` environment.

>**Linux environment with Python 3.12** is the recommended deployment platform. Windows and macOS have not been validated.

## Current status

| Area | Status |
|---|---|
| Nested logical-session configuration | Implemented and tested |
| Multiple sessions using the same environment | Implemented and tested |
| TCP/TLS/application/account lifecycle | Implemented and tested |
| Raw spot and depth payload capture | Implemented |
| UTC daily rollover for raw spot files | Implemented |
| Session-specific raw storage paths | Implemented and tested |
| Token refresh and nested-config persistence | Implemented and tested |

**The Timestamp Bottleneck**: This recorder uses Python's time.time_ns(). Because the Twisted reactor runs in user-space, there is an inherent software jitter of 10–50 milliseconds between when the network card receives the packet and when Python stamps it. We accept this limitation for medium-frequency strategies. Implementing kernel-level hardware timestamping (SO_TIMESTAMPNS) is reserved for future high-frequency trading (HFT) optimizations using Rust.

## Main features

### Logical sessions, not just demo/live

Each configured session has three separate identities:

- **Session key:** unique routing, storage, logging, and coordination identity, such as `fx-demo`.
- **Environment:** `demo` or `live`; selects the cTrader endpoint and expected account type.
- **Strategy group:** selects strategy factories, such as `fx`, `metals`,`indices` or any other.

Every session owns a separate `HostSession`, client connection, reconnection supervisor, connection generation, and account collection. Two sessions using same environment do not share connection state or raw output files.

### Independent account lifecycle

- Application authentication is distinct from account authentication.
- Each account has independent discovery, authorization, metadata, subscription, readiness, retry, and fatal states.
- One account's failure does not force healthy accounts on the same connection to reconnect.
- `can_trade(account)` is a fail-closed readiness check, not a complete trading-risk decision.

### Stale-callback protection

- Every physical connection receives a new generation.
- Health probes and request responses validate generation and transport identity.
- Disconnect cleanup is idempotent and ignores stale or duplicate notifications.
- Pending requests, retry timers, retry sleeps, and bootstrap work are tracked and cancelled during cleanup.
- Account setup begins after TLS readiness, not immediately after TCP connection establishment.

### Buffered raw storage

- Spot and depth payloads are stored separately by logical session.
- Each record contains a wall-clock receive timestamp and the original protobuf payload bytes.
- Raw spot writes use ping-pong buffers and Twisted worker threads rather than performing every disk write on the reactor.
- Raw spot files roll over at UTC day boundaries using the receive timestamp.
- Critical events and metadata use tracked worker-thread writes with `fsync`.
- Refreshed OAuth tokens are persisted through atomic config replacement with a `.bak` backup.

## Architecture

```text
config.json
    |
    v
Recorder
    |-- sessions_by_key: session key -> HostSession
    |-- session_groups: session key -> strategy group
    |
    +-- fx-demo HostSession ----> demo endpoint
    |       |-- FX account A
    |       |-- FX account B
    |
    +-- metals-demo HostSession -> demo endpoint
    |       |-- Metals account A
    |
    +-- indices-live HostSession -> live endpoint
            |-- Indices account A

Inbound protobuf payloads
    |
    +-- raw spot/depth payloads -> SharedStorage -> session-specific files
```

### Project layout

```text
.
├── config.example.json
└── tick__recorder/
    ├── main.py
    ├── cli/
    │   ├── parser.py
    │   └── commands.py
    ├── config/
    │   ├── schema.py
    │   └── loader.py
    ├── core/
    │   ├── account.py
    │   ├── api_error.py
    │   ├── retry_policy.py
    │   └── session_deps.py
    ├── network/
    │   ├── protocol.py
    │   └── host_session/
    │       ├── session.py
    │       ├── session_states.py
    │       ├── account_setup.py
    │       ├── health_monitor.py
    │       ├── inbound_message_handler.py
    │       └── token_refresh.py
    ├── recorder/
    │   ├── recorder.py
    │   └── inspect.py
    ├── storage/
    │   ├── buffered_file.py
    │   ├── storage.py
    │   └── constants.py
    ├── utility/
    └── docs/
        ├── config.md
        ├── session.md
        ├── protocol.md
        ├── buffer_file.md
        └── trading.md
```

## Quick start on Linux

### 1. Create and activate a virtual environment

Python 3.12 is the tested version.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
```

### 2. Install dependencies

```bash
python -m pip install \
  "pydantic>=2,<3" \
  "twisted==24.3.0" \
  "service-identity==24.1.0" \
  "ctrader-open-api"
```

`service-identity` is recommended for proper TLS hostname verification. Installing higher version of service-identity will raise the conflict with ctrader-open-api dependency.

### 3. Create the recorder configuration

```bash
cp config.example.json config.json
chmod 600 config.json
```

Edit `config.json` and replace every placeholder with your own credentials, account logins, and broker-specific symbol names.

You need:

- An Open API application `client_id` and `client_secret`.
- An OAuth access token and refresh token authorized for each configured account. Multiple account can share same access Token and refresh token under one cTrader ID. Just copy paste them into each account. 
- The numeric cTrader `traderLogin` for each account.

Open API application registration and documentation are available at [openapi.ctrader.com](https://openapi.ctrader.com/).

### 4. Start recording

Run from the directory containing the `tick__recorder` package:

```bash
python -m tick__recorder.main record config.json
```

Use `Ctrl+C` to initiate reactor and recorder shutdown. The shutdown path stops session work, drains tracked raw-spot buffers, waits for tracked storage writes, and closes storage.

### 5. Inspect a raw file

```bash
python -m tick__recorder.main inspect \
  ticks/raw/fx-demo/2026-12-04.bin \
  --limit 100
```

`--limit` accepts a positive integer. If omitted, the CLI displays up to 50 records.

## Configuration

Configuration is validated with Pydantic v2 before any session starts. Unknown fields, missing values, invalid timezones, duplicate identities.

### Minimal logical-session example

```json
{ 
  "_comment": "BOTH TELEGRAM FILEDS ARE OPTIONAL",
  "telegram_bot_id": "YOUR_TELEGRAM_BOT_ID",
  "telegram_chat_id": "YOUR_TELEGRAM_CHAT_ID",
  "client_id": "YOUR_OPEN_API_CLIENT_ID",
  "client_secret": "YOUR_OPEN_API_CLIENT_SECRET",
  "data_dir": "ticks",
  "_comment": "STRATEGY_GROUP IS JUST PLACEHOLDER FOR FUTURE TRADING ACTIVITIES, LEAVE ANYTHING FOR RECORDING TICKS",
  "sessions": [
    {
      "key": "fx-live",
      "environment": "live",
      "strategy_group": "fx",
      "accounts": [
        {
          "label": "fx_account_1",
          "login": 1000001,
          "access_token": "ACCESS_TOKEN",
          "refresh_token": "REFRESH_TOKEN",
          "firm_timezone": "Europe/Prague",
          "symbols": ["EURUSD", "GBPUSD"]
        }
      ]
    },
    {
      "key": "metals-demo",
      "environment": "demo",
      "strategy_group": "metals",
      "accounts": [
        {
          "label": "metals_account_1",
          "login": 1000002,
          "access_token": "ACCESS_TOKEN",
          "refresh_token": "REFRESH_TOKEN",
          "firm_timezone": "Europe/Prague",
          "symbols": ["XAUUSD", "XAGUSD"]
        }
      ]
    }
  ]
}
```

Add more account objects to a session for same-group accounts, or add more session objects for independent logical groups. A nine-account FX/metals/indices arrangement can be represented by three sessions with three accounts each.

### Top-level fields

| Field | Type | Required | Default | Description |
|---|---|---:|---|---|
| `client_id` | string | yes | — | cTrader Open API application ID |
| `client_secret` | string | yes | — | cTrader Open API application secret |
| `sessions` | array | yes | — | One or more logical session definitions |
| `data_dir` | string | no | `ticks` | Root directory for recorded data |
| `telegram_bot_token` | string or null | no | `null` | Optional Telegram alert bot token |
| `telegram_chat_id` | string, integer, or null | no | `null` | Optional Telegram alert destination |

### Session fields

| Field | Type | Required | Description |
|---|---|---:|---|
| `key` | string | yes | Globally unique logical session key |
| `environment` | `demo` or `live` | yes | cTrader environment; case is normalized to lowercase |
| `strategy_group` | string | yes | Strategy-factory group used by the trading coordinator |
| `accounts` | array | yes | One or more accounts owned by this session |

### Account fields

| Field | Type | Required | Default | Description |
|---|---|---:|---|---|
| `label` | string | yes | — | Globally unique account label |
| `login` | positive integer | yes | — | Numeric cTrader `traderLogin` |
| `access_token` | string | yes | — | OAuth access token for this account |
| `refresh_token` | string | yes | — | OAuth refresh token for automatic renewal |
| `symbols` | string array | yes | — | One or more broker-specific symbol names |
| `firm_timezone` | IANA timezone | no | `Europe/Prague` | Validated account/firm timezone metadata |

Symbol entries are stripped and deduplicated while preserving their first-seen order. Blank symbols are rejected.

**Raw file rollover is currently UTC-based.** `firm_timezone` does not change the raw file's day boundary. `firm_timezone` is only necessary for calculating the exact drawdown (DD) daily reset timeline. 

### Identity and isolation rules

The loader rejects:

- Duplicate session keys.
- Duplicate account labels anywhere in the file.
- The same `(environment, login)` assigned more than once.
- Empty session account lists.
- Invalid session keys, strategy groups, or account labels.
- A legacy account-level `host` field.
- The legacy top-level `accounts` array.

Session keys, strategy groups, and account labels may contain letters, digits, underscores, and hyphens. Session keys must be path-safe because they become raw-storage directory names.

### Inline documentation fields

Fields beginning with `_` are removed before validation, so JSON documentation fields such as `_comment` are allowed:

```json
{
  "_comment": "This session contains the demo FX accounts.",
  "key": "fx-demo",
  "environment": "demo",
  "strategy_group": "fx",
  "accounts": []
}
```

The example above is illustrative only: `accounts` must not be empty in a real configuration. Underscored fields are not preserved when the configuration is saved.

## Output layout

```text
<data_dir>/
├── raw/
│   ├── fx-live/
│   │   └── 2026-12-04.bin
│   ├── metals-demo/
│   │   └── 2026-12-04.bin
│   └── depth/
│       ├── fx-live/
│       │   └── 2026-12-04.bin
│       └── metals-demo/
│           └── 2026-12-04.bin
├── meta_fx_account_1.jsonl
├── meta_metals_account_1.jsonl
└── critical_events.jsonl
```

Raw directories use the **session key**, not merely `demo` or `live`.

### Raw binary format

Each spot or depth record is stored as:

```text
little-endian int64   recv_ns   Receive time in nanoseconds since Unix epoch
little-endian uint32  length    Payload length in bytes
bytes                 payload   Original protobuf event payload
... repeated
```

The receive timestamp is wall-clock time. Elapsed-time health measurements use the monotonic clock separately.

Raw spot day rollover uses the UTC day containing `recv_ns`, not the file-creation time. Keep the host clock synchronized. You can use chrony for clock synchronization.

## Clock Synchronization

This project requires accurate system time to prevent authentication, TLS, or distributed consensus issues. Ensure `chrony` is installed and running on your Linux host before proceeding.

### 1. Install and Enable Chrony

* **Ubuntu / Debian:**
  ```bash
  sudo apt update && sudo apt install -y chrony
  sudo systemctl enable --now chrony
  ```

* **RHEL / Rocky / AlmaLinux / Fedora:**
  ```bash
  sudo dnf install -y chrony
  sudo systemctl enable --now chronyd
  ```

### 2. Verify Synchronization

Confirm that `chrony` is actively syncing with an upstream NTP source:

```bash
chronyc tracking
timedatectl status
```

Ensure `System clock synchronized: yes` appears in the output. If your system clock has drifted significantly, force an immediate sync:

```bash
sudo chronyc -a makestep
```


### Metadata

`meta_<account_label>.jsonl` contains account and symbol metadata captured during setup. Records include the logical session, environment, generation, account details, and symbol information.

### Routine and critical events

Routine events go to the configured application logger, normally the systemd journal when deployed using the example service below.

Critical events are also appended to `critical_events.jsonl` through tracked worker-thread writes using `flush` and `fsync`. Session-related events carry both `session` and `host` fields, where `host` means the demo/live environment.

## Connection and readiness model

A `HostSession` has its own physical lifecycle:

```text
DISCONNECTED
    -> CONNECTING
    -> TLS_HANDSHAKE
    -> APP_AUTH
    -> ACCOUNT_SETUP
    -> ACTIVE
```

It can also enter `STOPPING`, `STOPPED`, or `FATAL`.

An account separately progresses through:

```text
NOT_READY
    -> DISCOVERING
    -> AUTHORIZING
    -> LOADING_METADATA
    -> SUBSCRIBING
    -> READY
```

Account repair can move an account through `RETRY_WAIT` or `FATAL` without collapsing every other account's state.

`can_trade(account)` requires all of the following:

- The host session is `ACTIVE`.
- There is a current connection generation.
- The session is not stopping.
- The client reports a connection.
- The exact account belongs to that session.
- The account is `READY`.

This permission covers connection/account readiness only. Strategy checks, risk limits, rollover policy, position rules, execution validation, and broker outcomes remain separate concerns.

## Event reference

Frequently emitted events include:

| Event | Meaning |
|---|---|
| `STARTING` | A logical session is starting |
| `TCP_CONNECTED` | A new physical connection and generation were accepted |
| `APP_AUTHORIZED` | Open API application authentication succeeded |
| `ACCOUNT_AUTHORIZED` | Account authentication succeeded |
| `ACCOUNT_RETRY_SCHEDULED` | Account-local setup repair was scheduled |
| `ACCOUNT_FATAL` | One account entered a fatal setup state |
| `ACCOUNT_DISCONNECTED_BY_SERVER` | The server disconnected one account |
| `CLIENT_DISCONNECTED_BY_SERVER` | The server requested client reconnection |
| `DISCONNECTED` | The current physical connection was cleaned up |
| `TOKEN_INVALIDATED` | The server invalidated account tokens |
| `TOKEN_REFRESHED` | OAuth tokens were refreshed and persisted |
| `SERVER_ERROR` | An unsolicited server error was received |
| `HEARTBEAT_START_FAILED` | The heartbeat loop could not start |
| `HEARTBEAT_FAILED` | An active heartbeat failed |
| `DEPTH_SUBSCRIBE_FAILED` | Depth subscription failed for an account |

The current critical-event set is:

```text
SERVER_ERROR
CLIENT_DISCONNECTED_BY_SERVER
ACCOUNT_DISCONNECTED_BY_SERVER
ACCOUNT_FATAL
FATAL
TOKEN_INVALIDATED
TOKEN_REFRESHED
DISCONNECTED
HEARTBEAT_START_FAILED
HEARTBEAT_FAILED
```

Expand critical-event list according to your need.

## Linux deployment

Linux is the validated architecture and test environment. A Linux VPS with reliable time synchronization and sufficient disk capacity is recommended. Resource requirements depend on account count, symbol count, payload rate, storage retention, and parser workload; measure them using your own feed rather than relying on a fixed estimate.

### Example systemd service

Adjust paths, user, and group for your server:

```ini
[Unit]
Description=cTrader Logical-Session Tick Recorder
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=tickrecorder
Group=tickrecorder
WorkingDirectory=/opt/tick-recorder
Environment=PYTHONUNBUFFERED=1
ExecStart=/opt/tick-recorder/.venv/bin/python -m tick__recorder.main record /opt/tick-recorder/config.json
Restart=on-failure
RestartSec=10
TimeoutStopSec=60
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
```

Save it as `/etc/systemd/system/tick-recorder.service`, then install and start it:

```bash
sudo systemctl daemon-reload
sudo systemctl enable tick-recorder.service
sudo systemctl start tick-recorder.service
sudo journalctl -u tick-recorder.service -f
```

The service user needs read/write access to `data_dir` and write access to `config.json` if token refresh persistence is enabled. Protect that configuration file because it contains OAuth secrets.

### Backups

Back up recorded data and configuration securely. Do not place unencrypted configuration backups in public or shared storage.

Example data backup:

```bash
rsync -avz /opt/tick-recorder/ticks/ user@backup-host:/backups/ticks/
```

Configuration backups contain secrets and should be encrypted and access-controlled.

## Testing 

**Current State:** Live and running on VPS.
* **What's New:** Moving beyond the initial v1 happy-path prototype.
* **Next Steps:** Comprehensive testing and edge-case validation are currently underway. Findings and further updates will be posted here soon.


## Troubleshooting

### `duplicate session keys`

Every session `key` must be unique because it identifies connection ownership, trading routes, and raw directories.

### `duplicate account labels`

Account labels are global across the entire file, not merely unique inside one session. They also identify metadata, alerts, and risk ownership.

### `duplicate account assignments (environment, login)`

The same broker account appears more than once. Remove the duplicate assignment rather than running two connections for the same account.

### `ACCOUNT_NOT_ON_TOKEN`

The configured login is not authorized by the supplied access token. Regenerate the token through the cTrader OAuth flow and select that account during consent.

### `ENVIRONMENT_MISMATCH`

The account's actual demo/live type differs from the owning session's `environment`. Move it to the correct session or correct that session's environment. Older error text may still refer to this setting as `host`.

### `NO_CONFIGURED_SYMBOLS`

None of the configured names matched the broker's symbol list for that account. Symbol names are broker-specific; inspect the account metadata and use the exact broker names, including suffixes where required.

### Repeated connection or heartbeat failures

Check, in order:

1. Network and DNS reachability from the Linux host.
2. Open API application credentials.
3. Account tokens and environment.
4. System time synchronization.
5. Whether the market is closed or in a rollover window.
6. cTrader service status and broker-specific restrictions.

A missing response after a network write is not automatically proof that the broker failed to process a request. This distinction becomes especially important for future order execution.

## Security

`config.json` contains application credentials and account OAuth tokens.

- Never commit real credentials to GitHub.
- Keep `config.json` and token backups out of public repositories.
- Use restrictive filesystem permissions such as `chmod 600 config.json`.
- Restrict the Linux service user to only the files and directories it needs.
- Encrypt off-host configuration backups.
- Rotate tokens if they are accidentally logged, committed, or shared.

A minimal `.gitignore` starting point is:

```gitignore
.venv/
__pycache__/
.pytest_cache/
*.py[cod]
config.json
config.json.bak
config.json.tmp
ticks/
```

The included `config.example.json` contains placeholders only and is safe to use as the repository template.

## Current boundaries and known limitations
- **Pre-TCP SDK limitation:** the bundled SDK's `stopService()` behavior does not prove that an in-progress pre-TCP connection attempt was halted. See [the session notes](tick__recorder/docs/session.md).
- **Platform scope:** the architecture and tests are validated on Linux; other operating systems are not currently validated.

## Development documentation

Detailed implementation notes live alongside the package:

- [Logical-session configuration](tick__recorder/docs/config.md)
- [Connection and account lifecycle](tick__recorder/docs/session.md)
- [Protocol and receive path](tick__recorder/docs/protocol.md)
- [Buffered file writer](tick__recorder/docs/buffer_file.md)

Long rationale is kept in these anchored notes rather than in large inline comments. When changing behavior, update the relevant note.

## License

Private. All rights reserved.
