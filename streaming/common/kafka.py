"""Reads from and writes to Kafka."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession


def read_topic(spark: SparkSession, topic: str, config: dict[str, Any]) -> DataFrame:
    """Read a topic from the start, with a limit on the size of each micro-batch.

    The query stops if Kafka deleted messages it had not read yet, because
    silently skipping them would hide lost data.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config["kafka_bootstrap_servers"])
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", config["max_offsets_per_trigger"])
        .option("failOnDataLoss", "true")
        .load()
    )


def write_topic(messages: DataFrame, topic: str, config: dict[str, Any]) -> None:
    """Send ``key`` and ``value`` to a topic. A retried batch can send them again."""
    (
        messages.write.format("kafka")
        .option("kafka.bootstrap.servers", config["kafka_bootstrap_servers"])
        .option("kafka.acks", "all")
        .option("topic", topic)
        .save()
    )
