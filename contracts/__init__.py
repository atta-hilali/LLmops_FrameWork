"""Loads the shared contracts: JSON schemas, taxonomy, topics, features and tables.

The files are read with importlib.resources, so this also works from dist/shield.zip
on the Spark executors, where they are not ordinary files on disk.
"""

from __future__ import annotations

import json
from functools import cache
from importlib import resources
from typing import Any

SCHEMA_VERSION = "1.0"


def _read(*parts: str) -> str:
    return resources.files(__package__).joinpath(*parts).read_text(encoding="utf-8")


@cache
def load_schema(name: str) -> dict[str, Any]:
    """Return a JSON schema by short name, for example ``claim``."""
    return json.loads(_read("schemas", f"{name}.schema.json"))


@cache
def _yaml(name: str) -> dict[str, Any]:
    import yaml

    return yaml.safe_load(_read(name))


def taxonomy() -> dict[str, Any]:
    """Denial categories and the category of each injected error."""
    return _yaml("taxonomy.yaml")


def categories() -> list[str]:
    """The allowed denial categories, in order."""
    return list(taxonomy()["categories"])


def topics() -> dict[str, Any]:
    """Kafka topics, including the dead-letter settings."""
    return _yaml("topics.yaml")


def features() -> dict[str, Any]:
    """The feature contract shared by SS2, SS3 and the risk model."""
    return _yaml("features.yaml")


def tables() -> dict[str, Any]:
    """Delta table definitions, by name such as ``silver.claims``."""
    return _yaml("tables.yaml")["tables"]


@cache
def _validator(name: str) -> Any:
    from jsonschema import Draft202012Validator

    return Draft202012Validator(load_schema(name))


def validation_errors(name: str, message: Any) -> list[str]:
    """Return every reason why ``message`` breaks schema ``name``; empty if valid."""
    validator = _validator(name)
    return [
        f"{'.'.join(str(part) for part in error.absolute_path) or '<root>'}: {error.message}"
        for error in sorted(validator.iter_errors(message), key=lambda e: list(map(str, e.path)))
    ]
