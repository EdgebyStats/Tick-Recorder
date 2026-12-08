"""CLI subcommand implementations."""

from __future__ import annotations

from twisted.internet import reactor

from tick__recorder.recorder.inspect import inspect_raw
from tick__recorder.recorder.recorder import Recorder


def _run_record(args) -> int:
    """Subcommand: record."""

    recorder = Recorder(args.config)
    recorder.start()
    reactor.run()   # type: ignore[attr-defined]
    return 0


def _run_inspect(args) -> int:
    """Subcommand: inspect."""
    # --limit 0 means "all"
    limit = None if args.limit == 0 else args.limit
    inspect_raw(args.file, limit)
    return 0