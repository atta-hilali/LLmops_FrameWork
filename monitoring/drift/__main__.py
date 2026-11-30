"""Runs the drift checks once per simulated day (every 2 real minutes by default).

    python -m monitoring.drift           run forever
    python -m monitoring.drift --once    run one check
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import httpx
import pandas as pd
from deltalake import DeltaTable
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

from monitoring.drift import decisions, detectors
from monitoring.drift.decisions import State
from monitoring.drift.detectors import Limits, Measurement
from monitoring.drift.prefect import PrefectClient
from simulators.clock import format_utc
from streaming.common.tables import table_uri

log = logging.getLogger("drift")

ALERTS_TOPIC = "alerts"

# 5 weeks of payer answers: 7 days, and the 4 weeks before them.
_ANSWER_DAYS = 36
# An answer can arrive up to 30 days after its claim was sent.
_LINE_DAYS = _ANSWER_DAYS + 31


class RetrainingClient(Protocol):
    """Anything that can start the retraining."""

    def start_retraining(self, key: str, parameters: dict[str, Any]) -> str:
        """Start the retraining and return the ID of its run."""


@dataclass
class Data:
    """The tables used by the checks."""

    claims: pd.DataFrame
    lines: pd.DataFrame
    predictions: pd.DataFrame
    answered_lines: pd.DataFrame
    labels: pd.DataFrame
    metrics: pd.DataFrame


def storage_options(env: dict[str, str]) -> dict[str, str] | None:
    """Return the MinIO settings, or ``None`` for local files."""
    endpoint = env.get("LAKE_S3_ENDPOINT")
    if not endpoint:
        return None
    return {
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_ACCESS_KEY_ID": env["LAKE_S3_ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": env["LAKE_S3_SECRET_KEY"],
        "AWS_REGION": env.get("LAKE_S3_REGION", "us-east-1"),
        "AWS_ALLOW_HTTP": "true" if endpoint.startswith("http://") else "false",
    }


def read_table(
    name: str,
    columns: list[str],
    options: dict[str, str] | None,
    since: datetime | None = None,
    time_column: str = "event_time",
) -> pd.DataFrame:
    """Read some columns of a Delta table, without Spark."""
    table = DeltaTable(table_uri(name, scheme="s3"), storage_options=options)
    filters = [(time_column, ">=", since)] if since is not None else None
    return table.to_pyarrow_table(
        columns=columns, filters=filters, engine="datafusion"
    ).to_pandas()


def last_complete_day(claims: pd.DataFrame) -> datetime:
    """Return the end of the last complete simulated day.

    The current day is not finished, so its volume and mix are not final.
    """
    return claims["event_time"].max().floor("D").to_pydatetime()


def first_category(issues: Any) -> str | None:
    """Return the category of the first issue, or ``None`` when there is no issue."""
    return issues[0]["category"] if issues is not None and len(issues) else None


def load_data(options: dict[str, str] | None) -> tuple[Data, datetime] | None:
    """Read what the checks need. Return ``None`` while there are no claims."""
    times = read_table("silver.claims", ["event_time"], options)
    if times.empty:
        return None
    window_end = last_complete_day(times)
    week = window_end - timedelta(days=8)

    claims = read_table(
        "silver.claims",
        [
            "event_time",
            "payer_id",
            "provider_id",
            "plan_type",
            "total_charge",
            "line_count",
            "clinical_note",
        ],
        options,
        week,
    )
    claims["note_length"] = claims["clinical_note"].str.len().fillna(0).astype(float)

    lines = read_table(
        "silver.service_lines",
        ["claim_id", "line_id", "event_time", "payer_id", "procedure_code"],
        options,
        window_end - timedelta(days=_LINE_DAYS),
    )
    answers = read_table(
        "silver.responses",
        ["claim_id", "line_id", "event_time", "line_status"],
        options,
        window_end - timedelta(days=_ANSWER_DAYS),
    )
    answered = answers.merge(
        lines[["claim_id", "line_id", "payer_id", "procedure_code"]], on=["claim_id", "line_id"]
    )
    answered["denied"] = (answered["line_status"] == "DENIED").astype(float)

    predictions = read_table(
        "silver.predictions",
        ["event_time", "payer_id", "risk_level", "risk_model_version", "issues"],
        options,
        week,
    )
    predictions["category"] = [first_category(issues) for issues in predictions["issues"]]

    labels = read_table(
        "gold.labeled_predictions", ["payer_id", "outcome", "response_event_time"], options
    )
    metrics = read_table(
        "gold.metrics_windowed",
        [
            "window_start",
            "window_end",
            "payer_id",
            "risk_model_version",
            "labeled_count",
            "recall",
            "precision",
        ],
        options,
    )
    return Data(claims, lines, predictions, answered, labels, metrics), window_end


def count_new_labels(labels: pd.DataFrame, since: datetime | None) -> dict[str, int]:
    """Count each payer's real answers since the last retraining.

    ``no_response`` does not count: there is no answer to learn from.
    """
    real = labels[labels["outcome"].isin(["denied", "paid"])]
    if since is not None:
        real = real[real["response_event_time"] > since]
    return {str(payer): int(n) for payer, n in real["payer_id"].value_counts().items()}


def measure(
    data: Data, window_end: datetime, new_labels: dict[str, int], limits: Limits
) -> list[Measurement]:
    """Run every check."""
    return [
        *detectors.input_drift(data.claims, data.lines, window_end, limits),
        *detectors.provider_volume(data.claims, window_end, limits),
        *detectors.prediction_drift(data.predictions, window_end, limits),
        *detectors.label_drift(data.answered_lines, window_end, limits),
        *detectors.quality_drift(data.metrics, limits),
        decisions.data_volume(new_labels, window_end),
    ]


def start_pending(state: State, client: RetrainingClient | None, now: datetime) -> None:
    """Start the requested retraining. If it fails, it stays pending for the next check."""
    if not state.pending:
        return
    if client is None:
        log.warning("retraining is needed, but PREFECT_API_URL is not set")
        return
    try:
        run_id = client.start_retraining(
            decisions.retraining_key(state.pending),
            {"reason": "drift", "alert_ids": state.pending, "requested_at": format_utc(now)},
        )
    except (httpx.HTTPError, KeyError, ValueError) as error:
        log.warning("could not start the retraining: %s", error)
        return
    log.info("retraining started: run %s, alerts %s", run_id, state.pending)
    state.pending = []
    state.last_retraining = now


def run_check(
    data: Data,
    window_end: datetime,
    state: State,
    publish: Callable[[list[dict[str, Any]]], None],
    client: RetrainingClient | None,
    limits: Limits | None = None,
) -> list[Measurement]:
    """Measure, send the new alerts and start the retraining if it is needed."""
    new_labels = count_new_labels(data.labels, state.last_retraining)
    measurements = measure(data, window_end, new_labels, limits or Limits())
    alerts = decisions.new_alerts(measurements, new_labels, state, window_end)
    publish(alerts)
    decisions.remember(state, alerts)  # only after Kafka confirmed them
    start_pending(state, client, window_end)
    return measurements


def push_metrics(measurements: list[Measurement], gateway: str) -> None:
    """Send the measurements to Prometheus. A failure never stops the checks."""
    registry = CollectorRegistry()
    labels = ["alert_type", "payer_id", "feature"]
    gauges = {
        "value": Gauge("shield_drift_value", "Measured value", labels, registry=registry),
        "change": Gauge("shield_drift_change", "Size of the change", labels, registry=registry),
        "threshold": Gauge("shield_drift_threshold", "Alert limit", labels, registry=registry),
        "exceeded": Gauge("shield_drift_exceeded", "1 during an alert", labels, registry=registry),
    }
    for measurement in measurements:
        key = (measurement.alert_type, measurement.payer_id, measurement.feature)
        for name, gauge in gauges.items():
            gauge.labels(*key).set(float(getattr(measurement, name)))
    try:
        push_to_gateway(gateway, job="drift", registry=registry, timeout=5)
    except OSError as error:
        log.warning("could not send the metrics: %s", error)


def kafka_publisher(bootstrap_servers: str) -> Callable[[list[dict[str, Any]]], None]:
    """Return a function that sends alerts and waits until Kafka confirms them."""
    from simulators.claim_generator.producer import ClaimProducer, encode

    def publish(alerts: list[dict[str, Any]]) -> None:
        if alerts:
            producer = ClaimProducer(bootstrap_servers, ALERTS_TOPIC)
            for alert in alerts:
                producer.send(alert["alert_type"], encode(alert))
            producer.close()
        for alert in alerts:
            log.info("alert: %s", json.dumps(alert))

    return publish


def main() -> None:
    """Run the monitor."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Drift monitor")
    parser.add_argument("--once", action="store_true", help="run one check, then stop")
    once = parser.parse_args().once

    env = dict(os.environ)
    state_path = Path(env.get("DRIFT_STATE_FILE", "data/drift/state.json"))
    interval = float(env.get("SIM_SECONDS_PER_DAY", "120"))
    publish = kafka_publisher(env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"))
    prefect_url = env.get("PREFECT_API_URL")
    client = PrefectClient(prefect_url) if prefect_url else None

    while True:
        started = time.monotonic()
        try:
            loaded = load_data(storage_options(env))
            if loaded is None:
                log.info("there are no claims yet")
            else:
                data, window_end = loaded
                state = State.load(state_path)
                measurements = run_check(data, window_end, state, publish, client)
                state.save(state_path)
                if env.get("PUSHGATEWAY_URL"):
                    push_metrics(measurements, env["PUSHGATEWAY_URL"])
                exceeded = sum(measurement.exceeded for measurement in measurements)
                log.info(
                    "checked the day ending %s: %d measurements, %d above their limit",
                    format_utc(window_end),
                    len(measurements),
                    exceeded,
                )
        except Exception:
            if once:
                raise
            # A short storage or Kafka problem must not stop the monitoring.
            log.exception("the check failed and will run again")
        if once:
            return
        time.sleep(max(1.0, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
