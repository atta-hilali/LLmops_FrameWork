"""Starts streaming queries in the same way for every job."""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery


def replay_mode() -> bool:
    """Return True when the job must process what exists and then stop (cahier 5.5)."""
    return os.environ.get("STREAM_TRIGGER", "").lower() == "availablenow"


def start_query(
    df: DataFrame,
    job: str,
    name: str,
    write: Callable[[DataFrame, int], None],
    config: dict[str, Any],
    trigger_seconds: float | None = None,
) -> StreamingQuery:
    """Start a query with its own checkpoint: <checkpoint_root>/<job>/<query>.

    ``trigger_seconds`` replaces the interval of the job for this query. The
    alerts still use the interval of the job.
    """
    seconds = config["trigger_seconds"] if trigger_seconds is None else trigger_seconds
    writer = (
        df.writeStream.queryName(f"{job}_{name}")
        .option("checkpointLocation", f"{config['checkpoint_root']}/{job}/{name}")
        .foreachBatch(write)
    )
    if replay_mode():
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=f"{seconds} seconds").start()
