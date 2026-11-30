"""Where the Delta tables are, how they are created and how they are written.

Locations have no Spark dependency, so the drift monitor can use them too.

Delta cannot protect an S3 table from two Spark applications writing at the same
time: a commit could be lost. Therefore:
- one setup step creates every table (streaming/create_tables.py);
- each table has one writing application. SS4 and SS5 both write
  gold.labeled_predictions, so they must run in the same one (streaming/run.py).
"""

from __future__ import annotations

import os
import random
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from contracts import tables

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_QUERY_ID_PROPERTY = "sql.streaming.queryId"
_CONFLICT_ATTEMPTS = 6


def table_uri(name: str, scheme: str = "s3a", root: str | None = None) -> str:
    """Return where a table is stored, for example ``s3a://silver/claims``.

    With LAKE_ROOT (or ``root``), tables are stored in that folder instead.
    """
    if name not in tables():
        raise KeyError(f"unknown table: {name}")
    layer, table = name.split(".")
    root = os.environ.get("LAKE_ROOT", "") if root is None else root
    return f"{root.rstrip('/')}/{layer}/{table}" if root else f"{scheme}://{layer}/{table}"


def create_table_sql(name: str, location: str) -> str:
    """Return the statement that creates a table from its contract."""
    table = tables()[name]
    columns = ", ".join(f"`{column}` {kind}" for column, kind in table["columns"].items())
    properties = {
        # The drift monitor reads tables without Spark and needs this simpler format.
        "delta.enableDeletionVectors": "false",
        "delta.enableChangeDataFeed": str(table.get("change_data_feed", False)).lower(),
    }
    options = ", ".join(f"'{key}' = '{value}'" for key, value in properties.items())
    return (
        f"CREATE TABLE IF NOT EXISTS delta.`{location}` ({columns}) "
        f"USING DELTA TBLPROPERTIES ({options})"
    )


def require_tables(spark: SparkSession, names: list[str]) -> None:
    """Stop with a clear message if the setup step has not created the tables."""
    for name in names:
        location = table_uri(name)
        try:
            spark.read.format("delta").load(location).schema  # noqa: B018 (checks the table)
        except Exception as error:
            raise RuntimeError(
                f"cannot read {name} at {location}: run streaming/create_tables.py first"
            ) from error


def retry_on_conflict(
    write: Callable[[], None], sleep: Callable[[float], None] = time.sleep
) -> None:
    """Run a MERGE again if another query in this application changed the table first.

    Delta detects the conflict and saves nothing, so trying again is safe. The
    caller must use this only for writes that can run twice, such as a MERGE.
    """
    for attempt in range(1, _CONFLICT_ATTEMPTS + 1):
        try:
            return write()
        except Exception as error:
            if "DELTA_CONCURRENT" not in str(error) or attempt == _CONFLICT_ATTEMPTS:
                raise
            # A random wait stops two queries from colliding again and again.
            sleep(random.uniform(0.1, 0.5) * attempt)


def current_query_id(df: DataFrame) -> str:
    """Return the ID of the running query. Only works inside ``foreachBatch``.

    The ID is saved in the checkpoint. A new checkpoint therefore gets a new ID,
    which :func:`append_once` relies on.
    """
    query_id = df.sparkSession.sparkContext.getLocalProperty(_QUERY_ID_PROPERTY)
    if not query_id:
        raise RuntimeError("there is no query ID: this is not running inside foreachBatch")
    return query_id


def append_once(df: DataFrame, table: str, query_id: str, batch_id: int) -> None:
    """Append a micro-batch. If Spark runs the batch again, Delta ignores the copy.

    Batch numbers restart at 0 with a new checkpoint. Without the query ID in
    ``txnAppId``, Delta would take that new data for old batches and skip it.
    """
    columns = list(tables()[table]["columns"])
    (
        df.select(*columns)
        .write.format("delta")
        .mode("append")
        .option("txnAppId", f"{table}:{query_id}")
        .option("txnVersion", str(batch_id))
        .save(table_uri(table))
    )
