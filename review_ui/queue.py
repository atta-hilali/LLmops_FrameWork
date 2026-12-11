"""What the review screen and the simulated reviewer share: the queue and the message.

The queue is every prediction with ``risk_level = high`` or ``abstained = true`` that
has no decision yet. It is read from the lake (silver.predictions and the feedback
columns of gold.labeled_predictions), never from the truth bucket.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import UTC, datetime
from typing import Any

import pandas as pd

from contracts import validation_errors
from streaming.common.tables import table_uri

TOPIC = "review.feedback"
# A fixed namespace: the same click always gives the same feedback_id.
NAMESPACE = uuid.UUID("5b0f6c1e-6a4e-4f0b-9a55-6f2d1c3e8b71")


def storage_options(env: dict[str, str] | None = None) -> dict[str, str] | None:
    """Return the MinIO settings of the lake, or ``None`` for local files."""
    env = dict(os.environ) if env is None else env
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


def read_table(name: str, columns: list[str]) -> pd.DataFrame:
    """Read some columns of a lake table, without Spark."""
    from deltalake import DeltaTable

    table = DeltaTable(table_uri(name, scheme="s3"), storage_options=storage_options())
    return table.to_pandas(columns=columns)


def pending(predictions: pd.DataFrame, labeled: pd.DataFrame, limit: int) -> pd.DataFrame:
    """Return the predictions to review, newest first."""
    to_review = predictions[(predictions["risk_level"] == "high") | predictions["abstained"]]
    to_review = to_review.drop_duplicates("prediction_id", keep="last")
    reviewed = set(labeled.loc[labeled["feedback_id"].notna(), "prediction_id"])
    to_review = to_review[~to_review["prediction_id"].isin(reviewed)]
    return to_review.sort_values(["event_time", "prediction_id"], ascending=False).head(limit)


def load_queue(limit: int = 50) -> pd.DataFrame:
    """Read the queue from the lake."""
    predictions = read_table(
        "silver.predictions",
        ["prediction_id", "claim_id", "event_time", "payer_id", "risk_score", "risk_level",
         "issues", "abstained", "abstain_reason", "risk_model_version"],
    )  # fmt: skip
    labeled = read_table("gold.labeled_predictions", ["prediction_id", "feedback_id"])
    return pending(predictions, labeled, limit)


def feedback_message(
    prediction_id: str,
    claim_id: str,
    reviewer_id: str,
    decision: str,
    event_time: datetime,
    category: str | None = None,
    reason: str | None = None,
    comment: str | None = None,
) -> dict[str, Any]:
    """Build a review.feedback message that follows the contract.

    The same click gives the same feedback_id, so a double click makes one record
    (SS5 keeps the first). A different decision gets a new ID, and its later
    event_time makes it the one SS5 keeps.
    """
    key = "|".join(str(part) for part in (prediction_id, reviewer_id, decision, category, reason))
    message = {
        "schema_version": "1.0",
        "feedback_id": str(uuid.uuid5(NAMESPACE, key)),
        "prediction_id": prediction_id,
        "claim_id": claim_id,
        "event_time": event_time.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "reviewer_id": reviewer_id,
        "decision": decision,
        "corrected_category": category,
        "corrected_reason": reason,
        "comment": comment,
    }
    problems = validation_errors("feedback", message)
    if problems:
        raise ValueError("; ".join(problems))
    return message


def send(messages: list[dict[str, Any]]) -> None:
    """Send messages to review.feedback, with claim_id as the key."""
    from simulators.claim_generator.producer import ClaimProducer

    producer = ClaimProducer(os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"), TOPIC)
    for message in messages:
        producer.send(message["claim_id"], json.dumps(message).encode())
    producer.close()
    if producer.errors:
        raise RuntimeError(f"Kafka did not confirm: {producer.errors[:3]}")


def sim_now() -> datetime:
    """Return the simulated time of the shared clock, or the real time without it."""
    path = os.environ.get("SIM_CLOCK_FILE", "/data/sim/clock.json")
    if os.path.exists(path):
        from simulators.clock import SimClock

        seconds = float(os.environ.get("SIM_SECONDS_PER_DAY", "120"))
        return SimClock.shared(path, seconds_per_day=seconds).now()
    return datetime.now(UTC)
