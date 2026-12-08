"""Entry point for the Tick-Recorder CLI. 

Usage 
    python -m tick__recorder.main record config.json
    python -m tick__recorder.main inspect /raw/demo/2026-10-29.bin --limit 100
"""

from __future__ import annotations

import logging
import sys, gc, time 

from threading import get_ident
from twisted.internet import task 

from tick__recorder.cli.commands import _run_inspect, _run_record
from tick__recorder.cli.parser import _build_parser
from tick__recorder.utility.logger import get_logger

logger = get_logger("tick") 

def main(argv: list[str] | None = None) -> int:
    """Entry point. Returns process exit code. """
    parser = _build_parser()
    args = parser.parse_args(argv)

    if hasattr(args, "log_level"):
        logger.setLevel(getattr(logging, args.log_level))

    if args.command == "record":
        return _run_record(args)
    elif args.command == "inspect":
        return _run_inspect(args)
    else:
        # No subcommand -- show help. 
        parser.print_help()
        return 1

if __name__ == "__main__":
    sys.exit(main())