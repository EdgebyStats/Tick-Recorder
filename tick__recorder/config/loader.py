"""Configuration loading + persistence."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from pydantic import ValidationError

from .schema import RecorderConfig


class ConfigError(Exception):
    """Raised when the config file is invalid."""


def load_config(path: str | Path) -> RecorderConfig:
    """Load and validate a recorder configuration file.

    Raises ConfigError on any issue (missing file, invalid JSON, schema violation).
    """
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"config file not found: {path}")

    try:
        return RecorderConfig.model_validate_json(path.read_text(encoding="utf-8"))
    except ValidationError as e:
        messages = []
        for err in e.errors():
            loc = ".".join(str(x) for x in err["loc"] or "<root>")
            messages.append(f"  {loc}: {err['msg']}")
        raise ConfigError(
            f"invalid config in {path}:\n" + "\n".join(messages)
        ) from e


def save_config(path: str | Path, config: RecorderConfig) -> None:
    """Persist updated config back to disk (atomic, with .bak backup).

    Note: _comment fields are NOT preserved — Pydantic
    strips them during loading. If you need to preserve comments, switch to
    TOML or YAML with comment support.
    """
    
    path = Path(path)
    if path.exists():
        shutil.copy2(path, path.with_suffix(path.suffix + ".bak"))

    tmp = path.with_suffix(path.suffix + ".tmp")
    payload = config.model_dump_json(indent=2) + "\n"
    
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
    
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)

    # We need to deferToThread, so it doesnt block the reactor