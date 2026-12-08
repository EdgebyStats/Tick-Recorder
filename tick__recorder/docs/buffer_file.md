# BufferDailyFile Lifecycle Notes

Long-form explanations decisions in `BufferDailyFile`.
Code references these notes with anchor tags like `# [B1] see docs/buffer_file.md`.
Anchors are stable IDs — never renumber them; just add new ones (B5, B6, ...).

## [B1] Rollover Path — Draining `_pending_batches`
# Why `_pending_batches` is populated:
When a tick arrives across a UTC midnight boundary (`_roll()`),yesterday's active buffer is sealed and pushed onto this FIFO deque so yesterday's and today's bytes never mix in the same file.

# Why we use a `while` loop instead of a single `.popleft()`:
1. Normal 24h live trading: Only 1 item (yesterday's final buffer) will ever be in `_pending_batches`, so this loop runs once.
2. Multi-day fast replay / extreme I/O stall: If historical ticks spanning multiple days are replayed rapidly in a test—or if a disk `fsync()` stalls across multiple day boundaries while
`_flush_in_flight` is True—multiple sealed day buffers can queue up. Draining the entire deque in FIFO order guarantees every day is written to its own `<YYYY-MM-DD>.bin` file with zero data loss or stranded buffers.