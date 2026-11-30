"""Parses Kafka messages safely and sends the bad ones to a dead-letter topic.

Spark 4 uses ANSI mode: an ordinary cast of a bad value stops the whole query.
Everything here uses ``try_cast`` instead, so a bad message only gets a reason.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from contracts import SCHEMA_VERSION

CORRUPT = "_corrupt_record"
_TIMESTAMP = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$"
_DATE = r"^\d{4}-\d{2}-\d{2}$"

# One wrong date, such as year 9999, would move the watermark forward and make
# Spark drop every later message. Dates outside this range are refused.
_FIRST_TIME = "2000-01-01T00:00:00Z"
_LAST_TIME = "2100-01-01T00:00:00Z"


def raw_messages(kafka: DataFrame) -> DataFrame:
    """Name the Kafka columns like the bronze tables. ``value`` keeps the exact bytes."""
    return kafka.select(
        F.col("key").cast("string").alias("kafka_key"),
        "value",
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingest_time"),
    )


def with_message(raw: DataFrame, schema: StructType) -> DataFrame:
    """Add ``text`` (null if it is not valid UTF-8) and ``msg`` (the parsed JSON)."""
    with_corrupt = StructType([*schema.fields, StructField(CORRUPT, StringType())])
    options = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT}
    return raw.withColumn("text", F.try_validate_utf8(F.col("value").cast("string"))).withColumn(
        "msg", F.from_json("text", with_corrupt, options)
    )


def with_reasons(messages: DataFrame, checks: dict[str, Column]) -> DataFrame:
    """Add ``reasons``: why each message is refused. It is empty for a good message.

    Each check is true when there is a problem. A check that gives null also
    counts as a problem, so that nothing unclear gets through.
    """
    version = F.col("msg.schema_version")
    readable = F.col("msg").isNotNull() & F.col(f"msg.{CORRUPT}").isNull()
    all_checks = {
        "unsupported_schema_version": version.isNull() | (version != SCHEMA_VERSION),
        **checks,
    }
    found = F.array_compact(
        F.array(
            *[
                F.when(F.coalesce(problem, F.lit(True)), F.lit(reason))
                for reason, problem in all_checks.items()
            ]
        )
    )
    return messages.withColumn(
        "reasons",
        F.when(F.col("value").isNull(), F.array(F.lit("empty_message")))
        .when(F.col("text").isNull(), F.array(F.lit("invalid_utf8")))
        .when(~F.coalesce(readable, F.lit(False)), F.array(F.lit("invalid_json")))
        .otherwise(found),
    )


def is_blank(column: Column) -> Column:
    """Return true for a null or empty text."""
    return column.isNull() | (F.trim(column) == "")


def to_timestamp(column: Column) -> Column:
    """Convert a contract timestamp, or return null if it is invalid."""
    return F.when(column.rlike(_TIMESTAMP), column.try_cast("timestamp"))


def to_date(column: Column) -> Column:
    """Convert a contract date, or return null if it is invalid."""
    return F.when(column.rlike(_DATE), column.try_cast("date"))


def is_bad_time(column: Column) -> Column:
    """Return true for a missing, invalid or unrealistic time."""
    time = to_timestamp(column)
    return (
        time.isNull()
        | (time < F.lit(_FIRST_TIME).cast("timestamp"))
        | (time >= F.lit(_LAST_TIME).cast("timestamp"))
    )


def is_bad_amount(column: Column) -> Column:
    """Return true for a missing, negative, NaN or infinite amount."""
    return column.isNull() | F.isnan(column) | (column < 0) | (column == float("inf"))


def has_blank_item(column: Column) -> Column:
    """Return true when a list contains a null or empty text. A null list has none."""
    return F.coalesce(F.exists(column, is_blank), F.lit(False))


def has_repeated_item(column: Column) -> Column:
    """Return true when a list contains the same value twice."""
    return F.size(F.array_distinct(column)) < F.size(column)


def good_messages(checked: DataFrame) -> DataFrame:
    """Keep the messages without a problem."""
    return checked.where(F.size("reasons") == 0)


def dead_letters(checked: DataFrame) -> DataFrame:
    """Build the dead-letter messages: Kafka ``key`` and ``value``."""
    body = F.struct(
        F.lit(SCHEMA_VERSION).alias("schema_version"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.make_valid_utf8("kafka_key").alias("source_key"),
        F.col("reasons"),
        F.make_valid_utf8(F.col("value").cast("string")).alias("raw_value"),
        F.date_format("ingest_time", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("failed_at"),
    )
    return checked.where(F.size("reasons") > 0).select(
        F.col("kafka_key").alias("key"), F.to_json(body).alias("value")
    )


def deduplicate(messages: DataFrame, key: str, watermark: str) -> DataFrame:
    """Keep the first message for each key during the watermark."""
    return messages.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark([key])
