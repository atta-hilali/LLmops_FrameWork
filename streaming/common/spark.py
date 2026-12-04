"""Creates the Spark session with the settings every job needs."""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

SESSION_CONFIG = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.session.timeZone": "UTC",
    # Delta uses 50 tasks to read a table's log by default. The tables here are
    # small, and every micro-batch reads several of them.
    "spark.databricks.delta.snapshotPartitions": "4",
    # Keep large state out of the Java memory (cahier 5.5).
    "spark.sql.streaming.stateStore.providerClass": (
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
    ),
    "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",
    # Spark's own metrics, at http://<driver>:4040/metrics/prometheus.
    "spark.ui.prometheus.enabled": "true",
    "spark.sql.streaming.metricsEnabled": "true",
    "spark.metrics.conf.*.sink.prometheusServlet.class": (
        "org.apache.spark.metrics.sink.PrometheusServlet"
    ),
    "spark.metrics.conf.*.sink.prometheusServlet.path": "/metrics/prometheus",
}


def s3_config(env: Mapping[str, str]) -> dict[str, str]:
    """Return the MinIO settings, or nothing when LAKE_S3_ENDPOINT is not set."""
    endpoint = env.get("LAKE_S3_ENDPOINT")
    if not endpoint:
        return {}
    return {
        "spark.hadoop.fs.s3a.endpoint": endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": env.get("LAKE_S3_REGION", "us-east-1"),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(
            endpoint.startswith("https://")
        ).lower(),
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.hadoop.fs.s3a.access.key": env["LAKE_S3_ACCESS_KEY"],
        "spark.hadoop.fs.s3a.secret.key": env["LAKE_S3_SECRET_KEY"],
    }


def build_session(app_name: str, extra: Mapping[str, str] | None = None) -> SparkSession:
    """Create the session. spark-submit chooses the master and the memory.

    The number of shuffle partitions is stored in each checkpoint. Changing it
    later has no effect on queries that already have one.
    """
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    settings = {
        **SESSION_CONFIG,
        # Batches are small. Each partition adds a task and a state store to save.
        "spark.sql.shuffle.partitions": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "2"),
        **s3_config(os.environ),
        **(extra or {}),
    }
    for key, value in settings.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
