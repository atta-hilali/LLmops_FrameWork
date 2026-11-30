"""Reports what is in the Delta tables and the Kafka topics, as JSON.

It runs in the app image, with the account of the streaming jobs. scripts/e2e.py
compares the report with what was sent.
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter
from typing import Any

import numpy as np
import pandas as pd
from confluent_kafka import Consumer, TopicPartition

from contracts import tables, topics, validation_errors
from monitoring.drift.__main__ import read_table, storage_options

TABLES = (
    "bronze.claims_raw",
    "silver.claims",
    "silver.service_lines",
    "silver.predictions",
    "silver.predictions_shadow",
    "silver.feedback",
    "gold.labeled_predictions",
)
MAX_SHOWN = 5

Message = tuple[str | None, str, int]


def read_topic(topic: str) -> list[Message]:
    """Read every message that is in a topic now, as (key, value, time in ms)."""
    consumer = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "group.id": "stack-report",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
        ends, assignment = {}, []
        for number in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, number), timeout=30)
            if high > low:
                ends[number] = high
                assignment.append(TopicPartition(topic, number, low))
        messages = []
        if assignment:
            consumer.assign(assignment)
        while ends:
            message = consumer.poll(30)
            if message is None:
                raise RuntimeError(f"{topic}: messages are missing from partitions {list(ends)}")
            if message.error():
                raise RuntimeError(str(message.error()))
            key = message.key()
            value = message.value() or b""
            text = value.decode("utf-8", "replace")
            messages.append((key.decode() if key else None, text, message.timestamp()[1]))
            number = message.partition()
            if number in ends and message.offset() + 1 >= ends[number]:
                del ends[number]
        return messages
    finally:
        consumer.close()


def table_counts(options: dict[str, str] | None) -> dict[str, dict[str, int]]:
    """Count the rows and the different keys of each table."""
    result = {}
    for name in TABLES:
        key = tables()[name]["key"]
        frame = read_table(name, key, options)
        result[name] = {"rows": len(frame), "keys": len(frame.drop_duplicates())}
    return result


def response_times(claims: list[Message], predictions: list[Message]) -> dict[str, Any]:
    """Measure the seconds from a claim to its prediction, both in Kafka, for each run.

    This is the whole time seen by a user: waiting for SS1 and SS3, the model, the
    LLM and the Delta writes. A message that was sent again does not count.
    """
    sent: dict[str, int] = {}
    for key, _, time in claims:
        if key is not None:
            sent[key] = min(time, sent.get(key, time))
    received: dict[str, tuple[int, bool]] = {}
    for key, value, time in predictions:
        if key is not None and (key not in received or time < received[key][0]):
            used_llm = json.loads(value)["latency_ms"].get("llm") is not None
            received[key] = (time, used_llm)

    seconds: dict[tuple[str, str], list[float]] = {}
    for key, (time, used_llm) in received.items():
        if key in sent:
            group = (key.split("-")[1], "with_llm" if used_llm else "without_llm")
            seconds.setdefault(group, []).append((time - sent[key]) / 1000)
    result: dict[str, Any] = {}
    for (run, group), values in seconds.items():
        p50, p95 = np.percentile(values, [50, 95])
        result.setdefault(run, {})[group] = {
            "claims": len(values),
            "p50": round(float(p50), 1),
            "p95": round(float(p95), 1),
        }
    return result


def stage_times(options: dict[str, str] | None, received: list[Message]) -> dict[str, Any]:
    """Split the response time into stages, and show the median of each, in seconds.

    wait_for_ss1: from Kafka to the start of the SS1 batch
    ss1_and_wait_for_ss3: from there until SS3 saves the prediction. It includes the
        SS1 batch, the wait for SS3, the model and the LLM.
    publish: from there until the prediction is in Kafka
    """
    claims = read_table("silver.claims", ["claim_id", "kafka_timestamp", "ingest_time"], options)
    scored = read_table("silver.predictions", ["claim_id", "scored_at"], options)
    first: dict[str, int] = {}
    for key, _, time in received:
        if key is not None:
            first[key] = min(time, first.get(key, time))
    frame = claims.merge(scored, on="claim_id")
    frame["published"] = pd.to_datetime(frame["claim_id"].map(first), unit="ms", utc=True)
    stages = {
        "wait_for_ss1": frame["ingest_time"] - frame["kafka_timestamp"],
        "ss1_and_wait_for_ss3": frame["scored_at"] - frame["ingest_time"],
        "publish": frame["published"] - frame["scored_at"],
    }
    seconds = pd.DataFrame({name: value.dt.total_seconds() for name, value in stages.items()})
    medians = seconds.groupby(frame["claim_id"].str.split("-").str[1]).median().round(1)
    return medians.to_dict("index")


def check_predictions(predictions: pd.DataFrame, received: list[Message]) -> dict[str, Any]:
    """Check each Kafka prediction against the contract and its saved row."""
    saved = {row["prediction_id"]: row for row in predictions.to_dict("records")}
    messages = [json.loads(value) for _, value, _ in received]
    invalid, different = [], []
    for message in messages:
        problems = validation_errors("prediction", message)
        if problems:
            invalid.append({"prediction_id": message.get("prediction_id"), "problems": problems})
        row = saved.get(message["prediction_id"])
        if row is None:
            different.append(f"{message['prediction_id']}: not in Delta")
            continue
        versions = message["versions"]
        same = (
            message["risk_score"] == row["risk_score"]
            and message["abstained"] == row["abstained"]
            and message["explained_by"] == row["explained_by"]
            and versions["risk_model"] == row["risk_model_version"]
            and versions.get("llm") == row["llm_version"]
            and [issue["reason"] for issue in message["issues"]]
            == [issue["reason"] for issue in row["issues"]]
        )
        if not same:
            different.append(f"{message['prediction_id']}: different from Delta")
    return {
        "messages": len(messages),
        "different_ids": len({message["prediction_id"] for message in messages}),
        "invalid": invalid[:MAX_SHOWN],
        "invalid_count": len(invalid),
        "different_from_delta": different[:MAX_SHOWN],
        "different_from_delta_count": len(different),
    }


def check_dead_letters(topic: str) -> dict[str, Any]:
    """Count the different dead letters, their reasons and the ones that are invalid."""
    found = read_topic(topic + topics()["dead_letter"]["suffix"])
    letters = [json.loads(value) for _, value, _ in found]
    positions = {
        (x["source_topic"], x["source_partition"], x["source_offset"]): x for x in letters
    }
    return {
        "messages": len(letters),
        "different": len(positions),
        "reasons": dict(Counter(r for x in positions.values() for r in x["reasons"])),
        "invalid_count": sum(bool(validation_errors("dlq", x)) for x in letters),
    }


def by_run(predictions: pd.DataFrame, shadow: pd.DataFrame) -> dict[str, Any]:
    """Summarize the predictions of each generator run (``C-<run>-<number>``)."""
    result = {}
    for run, rows in predictions.groupby(predictions["claim_id"].str.split("-").str[1]):
        in_run = shadow[shadow["claim_id"].str.startswith(f"C-{run}-")]
        result[str(run)] = {
            "predictions": len(rows),
            "served_by": rows["served_by"].value_counts().to_dict(),
            "risk_models": rows["risk_model_version"].value_counts().to_dict(),
            "explained_by": rows["explained_by"].value_counts().to_dict(),
            "abstain_reasons": rows["abstain_reason"].value_counts().to_dict(),
            "llm_versions": rows["llm_version"].value_counts().to_dict(),
            "prompts": rows["prompt_version"].value_counts().to_dict(),
            "risky_without_llm_call": int(
                ((rows["risk_score"] >= 0.5) & rows["abstain_reason"].isna()
                 & (rows["explained_by"] == "none")).sum()
            ),
            "safe_with_llm_call": int(
                ((rows["risk_score"] < 0.5) & rows["llm_latency_ms"].notna()).sum()
            ),
            "shadow_rows": len(in_run),
            "shadow_challengers": in_run["challenger_version"].value_counts().to_dict(),
        }  # fmt: skip
    return result


def progress(options: dict[str, str] | None) -> dict[str, int]:
    """Return what happens after the claims and the predictions are in Delta.

    SS1 saves the lines after the claims, and the dead letters after the bronze
    rows. SS3 publishes the predictions after it saves them.
    """
    claims = read_table("silver.claims", ["line_count"], options)
    return {
        "expected_lines": int(claims["line_count"].sum()),
        "published_claims": len({key for key, _, _ in read_topic("predictions")}),
        "dead_letters": check_dead_letters("claims.submitted")["different"],
    }


def main() -> None:
    """Print the report.

    ``--counts`` only counts rows, which is faster. ``--progress`` also shows what
    comes after the claims and the predictions are saved.
    """
    options = storage_options(dict(os.environ))
    report: dict[str, Any] = {"tables": table_counts(options)}
    if "--counts" not in sys.argv:
        report["progress"] = progress(options)
    if "--counts" not in sys.argv and "--progress" not in sys.argv:
        predictions = read_table(
            "silver.predictions",
            [
                "prediction_id",
                "claim_id",
                "risk_score",
                "abstained",
                "abstain_reason",
                "explained_by",
                "served_by",
                "risk_model_version",
                "llm_version",
                "prompt_version",
                "llm_latency_ms",
                "issues",
            ],
            options,
        )
        predictions = predictions.astype(object).where(predictions.notna(), None)
        shadow = read_table(
            "silver.predictions_shadow", ["claim_id", "challenger_version"], options
        )
        labels = read_table(
            "gold.labeled_predictions", ["prediction_id", "feedback_decision"], options
        )
        claims, received = read_topic("claims.submitted"), read_topic("predictions")
        report |= {
            "kafka_predictions": check_predictions(predictions, received),
            "claims_submitted_messages": len(claims),
            "response_times": response_times(claims, received),
            "stage_times": stage_times(options, received),
            "dead_letters": {
                topic: check_dead_letters(topic) for topic in topics()["dead_letter"]["sources"]
            },
            "runs": by_run(predictions, shadow),
            "decisions": dict(
                zip(labels["prediction_id"], labels["feedback_decision"], strict=True)
            ),
        }
    print("REPORT " + json.dumps(report))


if __name__ == "__main__":
    main()
