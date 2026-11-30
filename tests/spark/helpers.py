"""Builds Kafka-like rows and runs real streaming queries on them."""

import json
import uuid
from datetime import UTC, datetime

KAFKA_SCHEMA = (
    "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"
)
ARRIVED = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)


def kafka_rows(messages, topic="topic", first_offset=0):
    """Turn messages (objects, text, bytes or None) into Kafka rows."""
    rows = []
    for offset, message in enumerate(messages, start=first_offset):
        if isinstance(message, dict | list):
            message = json.dumps(message)
        value = message.encode() if isinstance(message, str) else message
        rows.append((f"key-{offset}".encode(), value, topic, 0, offset, ARRIVED))
    return rows


def kafka_frame(spark, messages, **options):
    """Return messages as a batch DataFrame with the same columns as Kafka."""
    return spark.createDataFrame(kafka_rows(messages, **options), KAFKA_SCHEMA)


class FileStream:
    """A replayable streaming source: each call to ``add`` becomes one micro-batch.

    Like Kafka, it can be read again after a restart, so it can test recovery.
    """

    def __init__(self, spark, folder, schema):
        # The folder starts empty. An empty file would add an empty micro-batch.
        folder.mkdir()
        self._spark, self._folder, self._schema = spark, str(folder), schema

    def add(self, rows):
        frame = self._spark.createDataFrame(rows, self._schema).coalesce(1)
        frame.write.mode("append").parquet(self._folder)

    def read(self):
        return (
            self._spark.readStream.schema(self._schema)
            .option("maxFilesPerTrigger", 1)
            .parquet(self._folder)
        )


def run_stream(df, checkpoint, write):
    """Process everything available, then stop. Return the progress reports."""
    query = (
        df.writeStream.queryName(f"test_{uuid.uuid4().hex}")
        .option("checkpointLocation", str(checkpoint))
        .foreachBatch(write)
        .trigger(availableNow=True)
        .start()
    )
    try:
        query.awaitTermination()
    finally:
        query.stop()
    return query.recentProgress
