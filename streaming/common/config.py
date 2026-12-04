"""Reads a job's config.yaml and fills in environment variables."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from importlib import resources
from typing import Any

import yaml

_VARIABLE = re.compile(r"\$\{([A-Z][A-Z0-9_]*)(?::-([^}]*))?\}")


def expand(text: str, env: Mapping[str, str]) -> str:
    """Replace ``${NAME}`` and ``${NAME:-default}``. An empty variable uses the default."""

    def replace(match: re.Match[str]) -> str:
        name, default = match.groups()
        value = env.get(name) or default
        if value is None:
            raise KeyError(f"environment variable {name} is not set and has no default")
        return value

    return _VARIABLE.sub(replace, text)


def load_config(package: str, env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Read ``config.yaml`` from a package, for example ``streaming.ss1_ingest``."""
    text = resources.files(package).joinpath("config.yaml").read_text(encoding="utf-8")
    return yaml.safe_load(expand(text, os.environ if env is None else env))
