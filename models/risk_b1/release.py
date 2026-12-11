"""One retraining run: datasets, training, evaluation, gates and registration.

The candidate becomes @challenger (in shadow) only through ``pipelines.register``,
which runs the gates G1 to G6 again. The first release has no champion to compare
with, so it is promoted at once. Later candidates stay in shadow until someone
promotes them (``python -m pipelines.promote``), after the shadow comparison.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import numpy as np

from contracts import features, taxonomy
from models.risk_b1 import evaluation, model
from models.risk_b1.datasets import make_datasets
from pipelines import promote, register
from streaming.common.config import load_config

log = logging.getLogger(__name__)


@dataclass
class Outcome:
    """What a run did."""

    decision: str  # registered, promoted or refused
    model_version: str
    champion_version: str | None
    dataset_version: str
    details: str

    def as_dict(self) -> dict[str, Any]:
        """Return the outcome as plain values."""
        return dict(self.__dict__)


def settings() -> dict[str, Any]:
    """Read models/risk_b1/config.yaml."""
    return load_config("models.risk_b1")


def llm_versions(url: str, fallback_model: str) -> tuple[str, str]:
    """Return the LLM and prompt versions the service uses."""
    try:
        health = httpx.get(f"{url.rstrip('/')}/health", timeout=10).json()
        return str(health["llm"]), str(health["prompt"])
    except Exception:
        return fallback_model, os.environ.get("PROMPT_VERSION", "v1")


def shared_cost(judge: evaluation.LlmJudge) -> dict[str, Any]:
    """Return the LLM cost of the run. Both models use the same LLM and prompt."""
    answers = [a for a in judge.answers.values() if a.valid]
    latencies = [a.latency_ms for a in answers] or [1.0]
    tokens = [a.tokens for a in answers if a.tokens > 0] or [1.0]
    return {
        "n": max(1, len(answers)),
        "p95_latency_ms": max(float(np.percentile(latencies, 95)), 0.001),
        "tokens_per_claim": float(np.mean(tokens)),
    }


def _write(folder: Path, name: str, content: dict[str, Any]) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8")
    return path


def run(
    reason: str,
    alert_ids: list[str] | None = None,
    requested_at: str = "",
    spark: Any = None,
    client: Any = None,
    publish: register.Publish | None = None,
) -> Outcome:
    """Run one retraining. Returns what happened; a refused candidate is not an error."""
    import mlflow
    from mlflow import MlflowClient

    from streaming.common.spark import build_session

    config = settings()
    name, seed = config["model_name"], int(config["seed"])
    spark = spark or build_session(
        "retrain", {"spark.master": os.environ.get("TRAIN_SPARK_MASTER", "local[2]")}
    )
    client = client or MlflowClient()
    publish = publish or register._kafka_publish

    data = make_datasets(spark, {**config["datasets"], "seed": seed})
    log.info("datasets %s: %d train, %d recent, %d golden", data.version,
             len(data.train), len(data.recent), len(data.golden))  # fmt: skip
    candidate = model.fit(data.train, config["model"], seed)
    version = model.log_model(
        candidate,
        name,
        {
            "reason": reason,
            "alert_ids": ",".join(alert_ids or []),
            "requested_at": requested_at,
            "dataset_version": data.version,
        },
    )
    champion = promote.status(client)["champion"]

    eval_config = config["evaluation"]
    judge = evaluation.LlmJudge(eval_config["llm_url"], float(eval_config["llm_timeout_seconds"]))
    sets = {"golden": (data.golden_version, data.golden), "recent": (data.version, data.recent)}

    def report_for(model_version: str, predict: evaluation.Predict) -> dict[str, Any]:
        return evaluation.evaluate(
            name, model_version, predict, sets, judge, eval_config["injection_cases"],
            float(config["threshold"]), int(eval_config["llm_max_calls"]),
        )  # fmt: skip

    candidate_report = report_for(version, lambda frame: candidate.predict(None, frame))
    champion_report = None
    if champion is not None:
        loaded = mlflow.pyfunc.load_model(f"models:/{name}/{champion}")
        champion_report = report_for(champion, lambda frame: np.asarray(loaded.predict(frame)))
    cost = shared_cost(judge)
    for report in (candidate_report, champion_report):
        if report is not None:
            report["cost"] = cost

    release = config["release"]
    folder = Path(release["reports_dir"]) / f"{name}-{version}"
    candidate_path = _write(folder, "candidate.json", candidate_report)
    if champion_report is not None:
        _write(folder, "champion.json", champion_report)
    llm, prompt = llm_versions(eval_config["llm_url"], release["llm_base"])
    bundle = {
        "schema_version": "1.0",
        "risk_model_name": name,
        "risk_model_version": version,
        "llm_base": llm,
        "llm_adapter_version": release["llm_adapter_version"],
        "prompt_version": prompt,
        "features_version": features()["version"],
        "taxonomy_version": taxonomy()["version"],
        "dataset_version": data.version,
        "code_commit": release["code_commit"],
        "image_tag": release["image_tag"],
        "evaluation_report": str(candidate_path),
    }
    _write(folder, "bundle.json", bundle)
    try:
        client.log_artifacts(client.get_model_version(name, version).run_id, str(folder), "release")
    except Exception:
        log.exception("could not save the release files in MLflow")

    try:
        register.register_challenger(
            client, publish, candidate_report, champion_report, bundle, reason,
            first_release=champion is None,
        )  # fmt: skip
    except (register.GateFailedError, register.InvalidInputError) as error:
        log.warning("candidate %s refused: %s", version, error)
        return Outcome("refused", version, champion, data.version, str(error))
    if champion is None:
        promote.promote(client, publish, version, f"first release: {reason}")
        return Outcome("promoted", version, None, data.version, "first release")
    return Outcome("registered", version, champion, data.version, "challenger in shadow")
