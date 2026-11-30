"""Calculates the health of a streaming query from Spark's progress reports.

There is no Spark code here, so it is easy to test. listener.py sends the result
to the Prometheus Pushgateway after every micro-batch.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime
from typing import Any

PREFIX = "shield_stream_"

METRICS = {
    "input_rows_per_second": "Rows arriving per second",
    "processed_rows_per_second": "Rows processed per second",
    "batch_duration_seconds": "Duration of the last micro-batch",
    "trigger_interval_seconds": "Planned time between micro-batches",
    "batch_id": "Number of the last micro-batch",
    "kafka_lag": "Messages in Kafka that are not processed yet",
    "batches_behind": "Micro-batches in a row in which the query fell behind",
    "state_rows": "Rows kept in the state store",
    "state_memory_bytes": "Memory used by the state store",
    "watermark_timestamp_seconds": "Event-time watermark, as a Unix time",
    "late_rows": "Late rows dropped since the job started",
    "input_rows": "Rows read since the job started",
}


def _number(value: Any) -> float:
    """Return a finite number. Spark reports NaN or nothing when there is no rate yet."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    return number if math.isfinite(number) else 0.0


def _offsets(value: Any) -> dict[tuple[str, str], int]:
    """Read Kafka offsets, which Spark gives as JSON text or as an object."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return {}
    if not isinstance(value, dict):
        return {}
    return {
        (topic, partition): int(offset)
        for topic, partitions in value.items()
        if isinstance(partitions, dict)
        for partition, offset in partitions.items()
        if isinstance(offset, int)
    }


def kafka_lag(progress: dict[str, Any]) -> int:
    """Return how many messages are waiting in Kafka after this micro-batch."""
    lag = 0
    for source in progress.get("sources", []):
        end = _offsets(source.get("endOffset"))
        for key, latest in _offsets(source.get("latestOffset")).items():
            if key in end:
                lag += max(0, latest - end[key])
    return lag


def watermark_seconds(progress: dict[str, Any]) -> float:
    """Return the watermark as a Unix time, or 0 when there is none."""
    text = (progress.get("eventTime") or {}).get("watermark")
    return datetime.fromisoformat(text).timestamp() if text else 0.0


@dataclass
class QueryHealth:
    """Follows one query from batch to batch."""

    trigger_interval_seconds: float
    late_rows: float = 0.0
    input_rows: float = 0.0
    batches_behind: int = 0
    previous_lag: int = 0

    def update(self, progress: dict[str, Any]) -> dict[str, float]:
        """Add a progress report and return the value of every metric."""
        rows = _number(progress.get("numInputRows"))
        arriving = _number(progress.get("inputRowsPerSecond"))
        processed = _number(progress.get("processedRowsPerSecond"))
        state = progress.get("stateOperators") or []
        lag = kafka_lag(progress)

        self.input_rows += rows
        self.late_rows += sum(_number(op.get("numRowsDroppedByWatermark")) for op in state)

        # Spark's input rate never exceeds maxOffsetsPerTrigger. During a burst it
        # looks fine while Kafka fills up, so a growing lag also counts as behind.
        slower_than_input = rows > 0 and processed < arriving
        lag_is_growing = lag > self.previous_lag and lag > rows
        self.batches_behind = self.batches_behind + 1 if slower_than_input or lag_is_growing else 0
        self.previous_lag = lag

        return {
            "input_rows_per_second": arriving,
            "processed_rows_per_second": processed,
            "batch_duration_seconds": _number(progress.get("batchDuration")) / 1000,
            "trigger_interval_seconds": self.trigger_interval_seconds,
            "batch_id": _number(progress.get("batchId")),
            "kafka_lag": float(lag),
            "batches_behind": float(self.batches_behind),
            "state_rows": sum(_number(op.get("numRowsTotal")) for op in state),
            "state_memory_bytes": sum(_number(op.get("memoryUsedBytes")) for op in state),
            "watermark_timestamp_seconds": watermark_seconds(progress),
            "late_rows": self.late_rows,
            "input_rows": self.input_rows,
        }
