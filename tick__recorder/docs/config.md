# Logical Session Configuration

## [C1]

A session key is the unique logical identity used by `Recorder`, `HostSession`,
`TradingCoordinator`, alerts, events, metadata, and raw storage. The environment
is independently restricted to `demo` or `live` and still selects the cTrader
endpoint and expected account type. The strategy group selects strategy factories;
it does not select a network connection.

Every configured session creates an independently supervised `HostSession`, even
when several sessions share one environment. Accounts are nested under their
owning session and no longer carry a second copy of the environment.

`Recorder.sessions_by_key` and `Recorder.session_groups` are the construction-time
inputs for `TradingCoordinator`. A typical mapping is `fx-demo -> fx`,
`metals-demo -> metals`, and `indices-demo -> indices`.

## [C2]

Session keys and account labels are globally unique. Account labels remain global
because risk ownership, metadata filenames, alerts, and coordinator runtimes use
them. A `(environment, login)` pair may appear only once, preventing two
connections from accidentally recording or trading the same broker account.

Session keys, strategy groups, and account labels accept only letters, digits,
underscores, and hyphens. Besides making configuration mistakes visible, the
restriction makes session keys safe to use as single path components.

The old flat top-level `accounts` array is rejected explicitly. Migration requires
creating a session, moving each account under it, selecting `demo` or `live` as the
session environment, and assigning a strategy group. The old account-level `host`
field is removed rather than copied into the account.

## [C3]

Raw spot files use `data_dir/raw/<session_key>/`; raw depth files use
`data_dir/raw/depth/<session_key>/`. This prevents same-environment sessions from
sharing a buffer or output file. Existing demo/live directories are not migrated,
renamed, or deleted. Binary framing and `BufferedDailyFile` behavior are unchanged.

Token persistence walks the nested session/account structure and copies refreshed
runtime tokens into the matching validated account configuration. `save_config()`
then retains its existing backup, temporary-file, `fsync`, permission, and atomic
replacement behavior. Metadata records both logical session and environment while
retaining the old `host` field for reader compatibility.
