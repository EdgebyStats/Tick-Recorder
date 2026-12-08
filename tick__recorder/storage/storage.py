"""Storage — single I/O gateway. No other class touches disk directly."""

from __future__ import annotations

import json
import os
import threading

from twisted.internet import defer, threads

from tick__recorder.storage.buffered_file import BufferedDailyFile
from tick__recorder.storage.constants import RAW_HEADER
from tick__recorder.utility.logger import FlagLogger, get_logger
from tick__recorder.utility.time_utils import utc_now_iso

logger: FlagLogger = get_logger(name="tick.storage")

# ============================================================================
# Critical events — written to critical_events.jsonl + fsynced in worker thread.
# Routine events go strictly to logger.info() (captured by systemd/journalId).
# ==============================================================================
CRITICAL_EVENTS: frozenset[str] = frozenset({
    "SERVER_ERROR",
    "CLIENT_DISCONNECTED_BY_SERVER",
    "ACCOUNT_DISCONNECTED_BY_SERVER",
    "ACCOUNT_FATAL",
    "FATAL",
    "TOKEN_INVALIDATED",
    "TOKEN_REFRESHED",
    "DISCONNECTED",
    "HEARTBEAT_START_FAILED",
    "HEARTBEAT_FAILED",
    # Trading layer (add when built):
    # "ORDER_REJECTED",
    # "POSITION_CLOSED_UNEXPECTEDLY",
    # "DAILY_DD_WARNING", 
})

class SharedStorage:
    """Single I/O gateway. Zero Protobuf spot parsing, Zero CSV formatting."""

    def __init__(
        self,
        data_dir: str,
        drop_page_cache: bool = True
    ):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)

        self.drop_page_cache = drop_page_cache

        self.raw: dict[str, BufferedDailyFile] = {}
        self.depth: dict[str, BufferedDailyFile] = {}
        self.closed = False

        self._meta_lock = threading.Lock()

        self._critical_path = os.path.join(self.data_dir, "critical_events.jsonl")
        self._critical_lock = threading.Lock()
        self._pending_writes: set[defer.Deferred] = set()

        # Capture reactor thread ID for safety assertions.
        self._reactor_thread = threading.get_ident()

    # ---------------- TRACK DEFERRED -----------------------------
    def _track_write(self, d: defer.Deferred) -> defer.Deferred: 
        self._pending_writes.add(d)
        d.addBoth(lambda res: (self._pending_writes.discard(d), res) [1])       # type: ignore[func-returns-value, call-overload]
        return d 

    
    # ------------------------------------------------------------------
    # Thread safety
    # ------------------------------------------------------------------
    def _assert_reactor_thread(self) -> None:
        """Catch bugs where Storage is called from a worker thread."""
        if threading.get_ident() != self._reactor_thread:
            raise RuntimeError(
                f"Storage accessed from non-reactor thread "
                f"(reactor={self._reactor_thread}, caller={threading.get_ident()}). "
                f"Use deferToThread carefully — Storage is not thread-safe."
            )
    # However _assert_reactor_thread is not needed in recorder, but during implementation of other layer, Risk, Execution 
    # Trading. We may call the storage from worker thread (if using the worker thread). So This will prevent the bug immediately
    # on first run. 

    # ------------------------------------------------------------------
    # Raw spot payloads (captured in on_message, zero parsing)
    # ------------------------------------------------------------------
    def raw_spot(self, session_key: str, payload: bytes, ns: int) -> None:
        """Append `(ns, len(payload), payload)` to the logical session's ping-pong buffer."""
        self._assert_reactor_thread()
        if self.closed:
            return
        f = self.raw.get(session_key)
        if f is None:
            f = self.raw[session_key] = BufferedDailyFile(
                folder=os.path.join(self.data_dir, "raw", session_key),
                suffix=".bin",
                binary=True,
                drop_page_cache=self.drop_page_cache,
            )
        f.write_frame(payload, ns, RAW_HEADER)
        #(bytes are bytes -- no timezone semantics)

    def raw_depth(self, session_key: str, payload: bytes, ns: int) -> None: 
        """Append depth payloads - same framing as raw_spot, separate channel."""
        self._assert_reactor_thread() 
        if self.closed:
            return 
        f = self.depth.get(session_key)
        if f is None: 
            f = self.depth[session_key] = BufferedDailyFile(
                folder = os.path.join(self.data_dir, "raw", "depth", session_key), 
                suffix=".bin", binary = True, 
                drop_page_cache= self.drop_page_cache
            )
        f.write_frame(payload, ns, RAW_HEADER)
    # ------------------------------------------------------------------
    # Meta snapshots (one JSON file per (re)connect per account)
    # ------------------------------------------------------------------
    def meta(self, label: str, payload: dict) -> defer.Deferred | None:
        """Persist session metadata (symbol map, ctid, timezone) in a worker thread."""
        self._assert_reactor_thread()
        if self.closed:
            return None
        
        record = {"utc": utc_now_iso(), "account_type": label, **payload}
        row_bytes = (json.dumps(record, default=str) + "\n\n").encode("utf-8")
        meta_path = os.path.join(self.data_dir, f"meta_{label}.jsonl")


        def _write_meta() -> None:
            with self._meta_lock, open(meta_path, "ab") as fh:
                fh.write(row_bytes)
                fh.flush()
                os.fsync(fh.fileno())
        
        d = threads.deferToThread(_write_meta)
        d.addErrback(lambda f: logger.error("meta_write_failed path=%s error=%s", meta_path, f.getErrorMessage()))
        return self._track_write(d)
    
    # ------------------------------------------------------------------
    # Events — routine -> systemd logger; critical -> disk + systemd logger
    # ------------------------------------------------------------------
    def event(self, kind: str, **fields) -> defer.Deferred | None:
        """Log a lifecycle event.

        All events are logged via 'logger.info' (captured by systemd/journalId).
        Open, append, fsync, and close 'critical_evnets.jsonl'. 
        """
        self._assert_reactor_thread()

        kv = " ".join(f"{k}={v}" for k, v in fields.items())
        logger.info("%s %s", kind, kv)

        if not self.closed and kind in CRITICAL_EVENTS:
            rec = {"utc": utc_now_iso(), "event": kind, **fields}
            row_bytes = (json.dumps(rec, default=str) + "\n").encode("utf-8")

            def _write_critical() -> None:
                with self._critical_lock, open(self._critical_path, "ab") as fh: 
                    fh.write(row_bytes)
                    fh.flush() 
                    os.fsync(fh.fileno())
            
            d = threads.deferToThread(_write_critical)
            d.addErrback(
                lambda f: logger.error("critical_event_write_failed kind=%s error=%s", kind, f.getErrorMessage())
            )
            return self._track_write(d)
        
        return None

    # ------------------------------------------------------------------
    # Periodic flush, cache eviction, and Deferred shutdown
    # ------------------------------------------------------------------
    def drain_buffers(self) -> None:
        """Called by Recorder's 1 Hz LoopingCall — swaps ping-pong buffers."""
        self._assert_reactor_thread()
        if self.closed:
            return
        for f in self.raw.values():
            f.schedule_drain()
        
        for f in self.depth.values():
            f.schedule_drain()

    def evict_page_cache(self) -> None:
        """Called by Recorder's 60s LoopingCall — drops clean pages in worker threads."""
        self._assert_reactor_thread()
        if self.closed:
            return
        for f in self.raw.values():
            f.request_cache_eviction()
        
        for f in self.depth.values():
            f.request_cache_eviction()

    def close_s(self) -> defer.Deferred:
        """Drain all ping-pong buffers, fsync, evict cache, and close handles."""
        self._assert_reactor_thread()
        if self.closed:
            return defer.succeed(None)
        self.closed = True

        deferreds: list[defer.Deferred] = [
            f.close_b() for f in list(self.raw.values()) + list(self.depth.values())
        ]

        deferreds.extend(self._pending_writes)

        return defer.DeferredList(deferreds, consumeErrors=False)
    


