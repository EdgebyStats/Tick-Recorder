# Session Lifecycle Notes

Long-form explanations for `HostSession` and account setup. Inline code uses stable
anchors such as `# [S1] see docs/session.md`; IDs are never renumbered.

## [S1] Offline Gap Vulnerability

`generation` identifies one physical TCP connection and is incremented only when
`on_connected()` accepts a new connection. `active_generation` is cleared during
disconnect cleanup, so no callback can pass validation while the session is offline.
The next physical connection receives a new number.

## [S2] Guard against AlreadyCalledError — Pending Cleanup Snapshot

`list(self.pending)` creates a static snapshot before iteration. An earlier errback
may synchronously complete another request and remove it from `pending`. The
`d.called` check prevents a second completion attempt; clearing the set afterward
releases the remaining references.

## [S3] Separate Host and Account State

`SessionState` describes only the host connection: TCP, TLS, application auth,
initial account setup, active operation, stopping, or fatal termination. Each
`Account` owns an independent `AccountState` covering discovery, authorization,
metadata, subscription, readiness, retry wait, and fatal configuration failure.

`ACTIVE` means the authenticated host connection is operational. Full readiness and
degraded readiness are derived from account states rather than stored as competing
host states. Initial setup and mid-session repair therefore use the same readiness
rule. A failed account cannot trade, while healthy accounts remain eligible.

`on_tls_ready()`, not `on_connected()`, starts `setup_all()`. The former follows TLS
completion; the latter follows TCP `connectionMade()`.

## [S4] Callback Identity and Idempotent Cleanup

Every health probe captures its generation and transport. Request responses also
verify both values after awakening. Delayed account retries are tracked for explicit
cancellation and revalidate their generation before doing work.

A disconnect is actionable only when its generation and transport match the active
connection. Cleanup then clears `active_generation` before completing pending work.
A duplicate callback for that generation, or a delayed callback from an older
connection, becomes a no-op and cannot invalidate a newer connection.

## [S5] Shutdown and Known SDK Limitation

`HostSession.stop()` sets the stopping guard first, cancels application work, and
waits for a connected transport's disconnect notification. If a future SDK returns
its parent stop Deferred, the session also forwards that completion.

The uploaded SDK's `Client.stopService()` calls its parent only when `isConnected`
is true and discards the parent's return value. Consequently, shutdown during a
pre-TCP attempt remains a known SDK-fork limitation: application callbacks are
blocked by the stopping guard, but the archive cannot prove that the in-progress
attempt was halted. Fixing that SDK condition is separate from the lifecycle code.

## [S6] Trading-Layer Contract

`can_trade(account)` is a fail-closed permission for new activity on that account.
It requires an `ACTIVE` host and `AccountState.READY`. It deliberately excludes
rollover windows, strategy checks, risk limits, and existing-position policy.
`readiness_snapshot()` returns copied primitive facts suitable for logging, tests,
and future trading/risk consumers. Connection callbacks never close positions.
