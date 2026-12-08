# RecordingProtocol — Design Notes

Long-form explanations for `RecordingProtocol`. Inline code uses stable anchors
such as `# [P1] see docs/protocol.md`; IDs are never renumbered.

## [P1] POST-TCP / TLS (ClientHello hang) protection

Twisted's endpoint timeout handles a connection attempt that never reaches
`connectionMade()`. After TCP connects, this protocol arms its own ten-second TLS
guard. If the handshake neither completes nor produces a complete frame, the guard
notifies the session and aborts the socket in `finally`, so alert failure cannot
prevent recovery. The protocol has no storage dependency.

The session's separate offline-duration timer is observability only. It alerts when
no TCP connection has appeared within its deadline; it neither measures nor cancels
individual pre-TCP attempts.

## [P2] Per-connection state and receive clocks

The SDK defines send state on `TcpProtocol` itself. This subclass creates the send
queue, send task, and last-send timestamp per protocol instance, preventing demo
and live connections from sharing them.

`last_recv_ns` is wall time and is persisted with raw payloads.
`last_recv_mono_ns` is monotonic time and is used only for elapsed-silence checks.
Subtracting values from these different clocks would not measure duration.

## [P3] `connectionMade` — transport before the SDK callback

The live transport is exposed before `super().connectionMade()` synchronously
triggers the SDK's connected callback. The session therefore associates its new
generation with an existing transport before any TLS-ready event can arrive.

## [P4] `stringReceived` — the critical hot path

Twisted discards this one-way callback's return value. The override records wall
and monotonic receive timestamps, supplies the TLS-ready fallback, and delegates
frame parsing to `TcpProtocol`.

## [P5] TLS-ready notification

`on_connected()` means only that TCP connected. `setup_all()` starts after an
identity-checked TLS-ready notification. `handshakeCompleted()` and the first
complete frame call the same guarded function, so duplicate notification cannot
start duplicate bootstrap work.

## [P6] Identity-bearing disconnect notification

The SDK's disconnected callback carries only `(client, reason)`, which cannot name
the physical connection that disappeared. This protocol captures its generation and
transport before delegating to the SDK, then invokes the session's transport-lost
callback once with that identity. `active_transport` is cleared only if it still
references the lost transport, never if it already points to a replacement.
