"""Loads the risk models behind the MLflow aliases and follows alias changes.

The aliases are checked at the start of every micro-batch, so a promotion or a
rollback takes effect in the next one, without restarting the query.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

log = logging.getLogger(__name__)

# Tag on a @challenger version: "shadow" (default) or "canary".
STAGE_TAG = "release.stage"

# MLflow gives one of these codes when a model or an alias does not exist.
_NOT_FOUND = frozenset({"RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE"})


@dataclass(frozen=True)
class LoadedModel:
    """A model that is ready to score."""

    name: str
    version: str
    stage: str | None
    score: Callable[..., Any]

    @property
    def label(self) -> str:
        """Return the name saved with each prediction, for example ``shield-risk:7``."""
        return f"{self.name}:{self.version}"


class ModelRegistry:
    """Keeps the @champion and @challenger models up to date."""

    def __init__(self, client: Any, load: Callable[[str, str], Any], model_name: str) -> None:
        self._client = client
        self._load = load
        self._name = model_name
        self._models: dict[str, LoadedModel | None] = {"champion": None, "challenger": None}

    @property
    def champion(self) -> LoadedModel | None:
        """Return the current champion."""
        return self._models["champion"]

    @property
    def challenger(self) -> LoadedModel | None:
        """Return the current challenger, unless it is also the champion."""
        champion, challenger = self._models["champion"], self._models["challenger"]
        if champion and challenger and champion.version == challenger.version:
            return None  # just promoted: there is nothing to compare
        return challenger

    def refresh(self) -> None:
        """Check both aliases and load the models that changed."""
        for alias in self._models:
            self._refresh(alias)

    def _refresh(self, alias: str) -> None:
        current = self._models[alias]
        try:
            found = self._client.get_model_version_by_alias(self._name, alias)
        except Exception as error:
            if getattr(error, "error_code", None) in _NOT_FOUND:
                if current is not None:
                    log.warning("@%s was removed", alias)
                self._models[alias] = None
            else:
                # A registry that is down says nothing about the models.
                log.warning("MLflow is unavailable, keeping @%s: %s", alias, error)
            return

        version = str(found.version)
        stage = None
        if alias == "challenger":
            # Anything unexpected means shadow: it never affects real predictions.
            stage = "canary" if (found.tags or {}).get(STAGE_TAG) == "canary" else "shadow"
        if current is not None and current.version == version:
            self._models[alias] = LoadedModel(self._name, version, stage, current.score)
            return
        try:
            score = self._load(self._name, version)
        except Exception:
            # A champion that cannot load must not stop scoring: keep the one in use.
            # A challenger is optional, so its place stays empty.
            log.exception("could not load @%s version %s", alias, version)
            if alias == "challenger":
                self._models[alias] = None
            return
        self._models[alias] = LoadedModel(self._name, version, stage, score)
        log.info("@%s is now %s:%s (stage: %s)", alias, self._name, version, stage)


def create_registry(spark: Any, model_name: str) -> ModelRegistry:
    """Create the registry used by the job."""
    import mlflow
    from mlflow import MlflowClient

    def load(name: str, version: str) -> Any:
        return mlflow.pyfunc.spark_udf(
            spark, f"models:/{name}/{version}", result_type="double", env_manager="local"
        )

    return ModelRegistry(MlflowClient(), load, model_name)
