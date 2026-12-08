"""BufferedDailyFile -- 5-state ping-pong daily rolling file writer. 

FIVE TRIGGERS
#1 When _active buffer crosses the Buffer limit. 
#2 Previous day self._pending_batches 
#3 1Hz LoopingCall is triggered. 
#4 60 seconds LoopingCall for the Posix Fadvise 
#5 close_s() triggered
"""

from __future__ import annotations

import io
import os
import struct
import sys
from collections import deque
from enum import Enum, auto
from typing import cast

from twisted.internet import defer, reactor, threads

from tick__recorder.storage.constants import BUFFER_MAX_BYTES, RAW_HEADER
from tick__recorder.utility.logger import FlagLogger, get_logger
from tick__recorder.utility.reactor_types import Reactor
from tick__recorder.utility.time_utils import utc_day_window

logger: FlagLogger = get_logger(name="tick.bufferdailyfile")

_HAS_FADVISE = hasattr(os, "posix_fadvise") and hasattr(os, "POSIX_FADV_DONTNEED")

_ZERO_HDR = b"\x00" * RAW_HEADER.size

class FileState(Enum):
    IDLE = auto()              # Resting state: accepting ticks, no worker running
    FLUSHING = auto()          # Active drain: 1 worker running (closing=False); _active absorbs ticks
    CLOSING = auto()           # Shutdown requested mid-flush: waiting for active non-closing worker
    DRAINING_TO_CLOSE = auto() # Final worker dispatched with closing=True; will close FD on completion
    CLOSED = auto()            # Terminal state: FD closed, all future calls are immediate no-ops 


class BufferedDailyFile:
    """Rolls over daily, Twisted Threadpool, backed by a 4-state ping-pong buffer."""

    def __init__(
        self,
        folder: str,
        suffix: str,
        header: str | bytes = b"",
        binary: bool = True,
        drop_page_cache: bool = True,
    ):
        self.folder = folder
        self.suffix = suffix
        self.header = header
        self.binary = binary
        self._drop_page_cache = drop_page_cache

        # Explicit 5-state machine (Reactor Thread)
        self._state: FileState = FileState.IDLE

        # Ping-pong buffers (Reactor Thread / Handoff Token)
        self._active: bytearray = bytearray()
        self._flushing: bytearray = bytearray()
        self._pending_batches: deque[tuple[str, bytes]] = deque() 

        # Day window & control flags (Reactor Thread)
        self._active_day: str | None = None
        self._win_start: int | None = None
        self._win_end: int | None = None
        self._evict_requested: bool = False 
        self._close_deferred: defer.Deferred | None = None 

        # Worker-exclusive state (touched ONLY by the single active worker thread)
        self._worker_fh: io.FileIO | None = None
        self._worker_day: str | None = None

    def _compute_window(self, ns: int) -> tuple[int, int, str]:
        """(start_ns, end_ns, day string) for this timestamp, UTC"""
        return utc_day_window(ns)

    # -----------------------------------------------------------------------------
    # MidNight Rollover (Reactor Thread)
    # -----------------------------------------------------------------------------
    
    def _roll(self, ns: int) -> None: 
        """Recompute the day window and seal any previous's day active buffer."""
        start, end, new_day = self._compute_window(ns)
        self._win_start, self._win_end = start, end

        # Seal previous day's unwritten bytes into FIFO deque so days never mix
        if self._active:
            if self._active_day is None: 
                raise RuntimeError("Active buffer contains data without an active day")
            self._pending_batches.append((self._active_day, bytes(self._active)))
            self._active.clear()
        
        self._active_day = new_day
    
    # -------------------------------------------------------------------------------
    # Hot Path: Tick/Frame ingestion (Reactor Thread)
    # ------------------------------------------------------------------------------
    def write_frame(self, data: bytes, ns: int, header_struct: struct.Struct = RAW_HEADER) -> None:
        """Append raw framed bytes to '_active' (O(1) amortized, zero syscalls)."""
        # Guard: reject new ticks once shutdown has been requested
        if self._state in (FileState.CLOSING, FileState.DRAINING_TO_CLOSE, FileState.CLOSED): 
            return 
        
        if self._win_start is None or not (self._win_start <= ns < self._win_end):      # type: ignore[operator]
            self._roll(ns)

        offset = len(self._active)
        self._active.extend(_ZERO_HDR)
        header_struct.pack_into(self._active, offset, ns, len(data))
        self._active.extend(data)

        # Caller Guard (Policy): Trigger #1 (Buffer Limit) or Trigger #2 (Rollover)
        if self._state is FileState.IDLE and (
            len(self._active) >= BUFFER_MAX_BYTES or bool(self._pending_batches)
        ):
            self.schedule_drain()
    
    # ----------------------------------------------------------------------------
    # Periodic Timers & Shutdown Triggers (Reactor Thread)
    # ----------------------------------------------------------------------------
    def schedule_drain(self) -> None: 
        """Trigger #2 (1Hz LoopingCall) & Caller-triggered drain."""
        if self._state is not FileState.IDLE:
            return 
        self._dispatch_work(next_state=FileState.FLUSHING)
    
    def request_cache_eviction(self) -> None:
        """Trigger #4 (60s LoopingCall): drop clean kernel page cache via posix_fadvise."""
        if self._state in (FileState.DRAINING_TO_CLOSE, FileState.CLOSED):
            return 
        self._evict_requested = True 
        if self._state is FileState.IDLE: 
            self._dispatch_work(next_state=FileState.FLUSHING)

    def close_b(self) -> defer.Deferred:
        """Trigger #5 (Shutdown): transition IDLE/FLUSHGING -> CLOSING -> CLOSED."""
        if self._state is FileState.CLOSED:
            return defer.succeed(None)
        
        if self._close_deferred is None:
            self._close_deferred = defer.Deferred()
        
        if self._state is FileState.IDLE:
            # No worker running: dispatch final drain + close immediately 
            self._dispatch_work(next_state = FileState.DRAINING_TO_CLOSE)
        elif self._state is FileState.FLUSHING:
            # Non-closing worker active: mark CLOSING on _on_worker_done dispatches final close 
            self._state = FileState.CLOSING 
        
        return self._close_deferred
    
    # ----------------------------------------------------------------------------
    # State Transition & Worker Dispatch (Reactor Thread)
    # ----------------------------------------------------------------------------
    def _dispatch_work(self, next_state: FileState) -> None: 
        closing = next_state is FileState.DRAINING_TO_CLOSE
        evict_now = self._evict_requested 
        self._evict_requested = False 

        # Nothing to drain, Nothing to evict and not closing -> remain IDLE
        if not self._pending_batches and not self._active and not evict_now and not closing: 
            self._state = FileState.IDLE
            return 
        
        self._state = next_state  

        # Build chronological handoff List (Copy-as-Freeze prevents hidden aliasing)
        if self._pending_batches: 
            batches: list[tuple[str, bytes]] = list(self._pending_batches)
            self._pending_batches.clear() 

            if self._active and self._active_day is not None: 
                batches.append((self._active_day, bytes(self._active)))
                self._active.clear()

            # Transition state & dispatch batches worker
            d = threads.deferToThread(self._worker_drain_batches, batches, closing, evict_now)
            d.addErrback(self._on_worker_errback)
            d.addBoth(self._on_worker_done)
            return 


        # Fast steady-state Path: zero-allocation ping-pong swap (_active <-> _flushing)
        day = self._active_day 
        swapped = False
        if self._active: 
            self._active, self._flushing = self._flushing, self._active
            swapped = True 


        d = threads.deferToThread(
            self._worker_drain_single,
            day,
            self._flushing if swapped else None, 
            closing, 
            evict_now,
        )
        d.addErrback(self._on_worker_errback)
        d.addBoth(self._on_worker_done, swapped=swapped)
    
    def _on_worker_done(self, _result, swapped: bool = False) -> None: 
        """Reactor callback when worker finishes: resolve next state cleanly."""
        if swapped: 
            self._flushing.clear() 
            if self._flushing.__sizeof__() > 4 * BUFFER_MAX_BYTES:
                self._flushing = bytearray()

        # Case A: Final closing worker (DRAINING_TO_CLOSE) just finished -> FD is guaranteed close
        if self._state is FileState.DRAINING_TO_CLOSE:
            self._state = FileState.CLOSED
            if self._close_deferred is not None and not self._close_deferred.called: 
                self._close_deferred.callback(None)
            return 
            
        # Case B: Shutdown was requested while a non-closing worker was running -> run final close now 
        if self._state is FileState.CLOSING:
            self._dispatch_work(next_state=FileState.DRAINING_TO_CLOSE)
            return 
        
        # Case C: Normal Operation -> chain immediately if more data queued, else rest in IDLE 
        if (
            len(self._active) >= BUFFER_MAX_BYTES
            or self._pending_batches
            or self._evict_requested
        ):
            self._dispatch_work(next_state=FileState.FLUSHING)
        else:
            self._state = FileState.IDLE
        
    
    def _on_worker_errback(self, failure) -> None: 
        """Handle fatal disk I/O errors cleanly on the reactor thread."""
        logger.critical("Fatal_storage_error folder=%s error=%s", self.folder, failure.getErrorMessage())
        core = cast(Reactor, reactor)
        if core.running:
            core.stop()


    # ---------------------------------------------------------------------------------
    # Worker Thread Linear Pipeline (Zero State Branches)
    # ---------------------------------------------------------------------------------
    def _worker_open_day(self, day: str) -> None:
        """Open <folder>/<day><suffix> if not already open for day."""

        if self._worker_fh is not None: 
            if self._worker_day == day: 
                return 
            self._worker_close_fh()

        os.makedirs(self.folder, exist_ok=True)
        path = os.path.join(self.folder, f"{day}{self.suffix}")
        is_new = not os.path.exists(path) or os.path.getsize(path) == 0

        try:
            self._worker_fh = open(path, "ab", buffering=0) #noqa: SIM115
            if is_new and self.header:
                hdr = (
                    self.header.encode("utf-8")
                    if isinstance(self.header, str)
                    else self.header
                )
                self._worker_fh.write(hdr) # No need to memoryview based _worker_write_all()
            self._worker_day = day
        except OSError as e:
            self._worker_fh = None 
            self._worker_day = None 
            raise RuntimeError(f"Fatal disk open error for {path}: {e}") from e
    
    def _worker_close_fh(self) -> None: 
        if self._worker_fh is None:
            return 
        try:
            self._worker_fsync() 
            self._worker_evict_clean_pages()
        finally: 
            self._worker_fh.close() 
            self._worker_fh = None 
            self._worker_day = None 

    def _worker_fsync(self) -> None: 
        if self._worker_fh is None: 
            return 
        os.fsync(self._worker_fh.fileno())
    
    def _worker_write_all(self, buf: bytearray | bytes) -> None: 
        """Write full 'buf' via unbuffered I/O using zero-copy memoryview slicing."""
        if self._worker_fh is None:
            return 

        # memoryview allows slicing without copying underlying bytes 
        view = memoryview(buf)
        total_len = len(view)
        written = 0 

        try:
            while written < total_len:
                n = self._worker_fh.write(view[written:])
                if n is None or n ==0:
                    # Should not happen on a normal blocking disk file,
                    # prevents an infinite loop just in case 
                    raise BlockingIOError("write() returned 0 bytes")
                written += n 
        finally:
            # Alawys release the memoryview
            view.release()
    
    def _worker_evict_clean_pages(self) -> None: 
        """Drop clean kernel page-cache pages from 0..EOF (dirty pages stay safe)."""
        if not self._drop_page_cache or self._worker_fh is None or not _HAS_FADVISE: 
            return 
        
        if sys.platform != "win32":
            try: 
                os.posix_fadvise(self._worker_fh.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            except OSError as e: 
                logger.debug("posix_fadvise failed in %s: %s", self.folder, e)


    def _worker_drain_single(
        self,
        day: str | None,
        buf: bytearray,
        closing: bool, 
        evict_now: bool,
    ) -> None:
        if buf and day is not None: 
            self._worker_open_day(day)
            self._worker_write_all(buf)
            self._worker_fsync()

        if evict_now: 
            self._worker_fsync()
            self._worker_evict_clean_pages()
        
        if closing:
            self._worker_close_fh()

    def _worker_drain_batches(
        self,
        batches: list[tuple[str, bytes]],
        closing: bool, 
        evict_now: bool,
    ) -> None: 
        for day, buf in batches: 
            if not buf:
                continue
            self._worker_open_day(day)
            self._worker_write_all(buf)
            self._worker_fsync()
        
        if evict_now: 
            self._worker_fsync() 
            self._worker_evict_clean_pages() 
        
        if closing: 
            self._worker_close_fh()