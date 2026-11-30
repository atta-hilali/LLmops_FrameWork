"""SS1 reading and writing. The logic is in transforms.py.

There are two queries for each topic. They read Kafka separately, so a problem
in one does not stop the other:
- bronze: keeps every message as it arrived, and sends bad ones to <topic>.dlq
- silver: keeps good messages without duplicates
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from contracts import topics
from streaming.common.kafka import read_topic, write_topic
from streaming.common.parsing import dead_letters, deduplicate, raw_messages
from streaming.common.runtime import start_query
from streaming.common.tables import append_once, current_query_id
from streaming.ss1_ingest import transforms

TABLES = [
    "bronze.claims_raw",
    "bronze.responses_raw",
    "silver.claims",
    "silver.service_lines",
    "silver.responses",
]


def write_bronze(
    table: str,
    topic: str,
    check: Callable[[DataFrame], DataFrame],
    config: dict[str, Any],
) -> Callable[[DataFrame, int], None]:
    """Return the function that writes one bronze micro-batch."""
    dead_letter_topic = topic + topics()["dead_letter"]["suffix"]

    def write(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        try:
            append_once(batch, table, current_query_id(batch), batch_id)
            write_topic(dead_letters(check(batch)), dead_letter_topic, config)
        finally:
            batch.unpersist()

    return write


def write_claims(batch: DataFrame, batch_id: int) -> None:
    """Write one micro-batch of claims and their lines.

    ``persist`` is required: without it, each write would run the deduplication
    again. Claims are written first, so SS3 can start sooner: it uses the lines
    inside the claim. After a crash between the two writes, the retry adds the
    missing lines.
    """
    batch = batch.coalesce(1).persist()
    try:
        query_id = current_query_id(batch)
        append_once(batch, "silver.claims", query_id, batch_id)
        append_once(
            transforms.silver_service_lines(batch), "silver.service_lines", query_id, batch_id
        )
    finally:
        batch.unpersist()


def write_responses(batch: DataFrame, batch_id: int) -> None:
    """Write one micro-batch of response lines."""
    append_once(
        transforms.silver_responses(batch).coalesce(1),
        "silver.responses",
        current_query_id(batch),
        batch_id,
    )


def start(spark: SparkSession, config: dict[str, Any]) -> list[StreamingQuery]:
    """Start the four queries."""
    claims, responses = config["claims"], config["responses"]
    sources = [
        (
            "claims",
            claims,
            transforms.check_claims,
            transforms.silver_claims,
            "claim_id",
            write_claims,
        ),
        (
            "responses",
            responses,
            transforms.check_responses,
            transforms.response_messages,
            "response_id",
            write_responses,
        ),
    ]
    queries = []
    for name, source, check, to_silver, key, write_silver in sources:
        bronze = raw_messages(read_topic(spark, source["topic"], config))
        queries.append(
            start_query(
                bronze,
                "ss1",
                f"{name}_bronze",
                write_bronze(source["bronze"], source["topic"], check, config),
                config,
            )
        )
        silver = to_silver(check(raw_messages(read_topic(spark, source["topic"], config))))
        queries.append(
            start_query(
                deduplicate(silver, key, config["watermark"]),
                "ss1",
                f"{name}_silver",
                write_silver,
                config,
                config.get(f"{name}_silver_trigger_seconds"),
            )
        )
    return queries
