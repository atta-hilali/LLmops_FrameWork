"""Load demo settings from config.yaml, with DEMO_* environment variable overrides."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_FILE = Path(__file__).resolve().parent / "config.yaml"


def load_settings(path: Path = CONFIG_FILE) -> dict[str, Any]:
    """Return the demo settings: config file values, overridden by DEMO_<KEY> env vars.

    Relative paths (``workdir``, ``contract``) are resolved against the repo root, and each
    override is cast to the type of the value it replaces.
    """
    settings: dict[str, Any] = yaml.safe_load(path.read_text())
    for key, default in settings.items():
        raw = os.environ.get(f"DEMO_{key.upper()}")
        if raw is not None:
            settings[key] = type(default)(raw)
    for key in ("workdir", "contract"):
        p = Path(settings[key])
        settings[key] = p if p.is_absolute() else REPO_ROOT / p
    return settings
