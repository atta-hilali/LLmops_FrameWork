"""Builds the training, recent and golden sets from the lake, with Spark.

Each example is one answered claim. Its inputs are built like SS3 builds them:
the claim columns with SS3's own function, and the SS2 features as they were when
the claim was scored (the window that ended at the claim's grid point). The label
is the payer's answer: 1 when a line was denied, 0 when none was.

The golden set is frozen the first time and never changes, so every model is
compared on the same claims. Its claims are never used for training.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from contracts import features
from streaming.common.config import load_config
from streaming.common.tables import table_uri
from streaming.ss2_features import transforms as ss2
from streaming.ss3_scoring.transforms import add_claim_inputs, model_inputs
from streaming.ss4_outcome_join import transforms as ss4

KEEP = ["claim_id", "event_time", "payer_id", "provider_id", "claim_json"]


@dataclass(frozen=True)
class Datasets:
    """The sets of one training run, as pandas tables."""

    version: str
    golden_version: str
    train: Any
    recent: Any
    golden: Any


def read(spark: SparkSession, name: str) -> DataFrame:
    """Read a Delta table as a batch."""
    return spark.read.format("delta").load(table_uri(name))


def dataset_uri(root: str, version: str, split: str) -> str:
    """Return where a set is saved."""
    root = root.rstrip("/")
    return (
        f"{root}/gold/datasets/{version}/{split}"
        if root
        else (f"s3a://gold/datasets/{version}/{split}")
    )


def add_features_at_points(claims: DataFrame, points: DataFrame) -> DataFrame:
    """Add the SS2 features each claim had when it was scored, or their default."""
    windows = ss2.windows()
    result = claims
    for name, feature in features()["streaming_features"].items():
        if not feature.get("used_by_scoring", True):
            continue
        values = points.where(F.col("feature_name") == name).select(
            F.col("entity_key").alias("feature_key"),
            F.col("window_end").alias("as_of"),
            F.col("value").alias(name),
        )
        as_of = F.date_trunc(windows[name].unit, "event_time")
        if "per_line" in feature:
            others = [part for part in feature["entity_key"] if part != "procedure_code"]
            keys = claims.select(
                "claim_id",
                as_of.alias("as_of"),
                *others,
                F.explode(F.array_distinct(F.col("service_lines")["procedure_code"])).alias(
                    "procedure_code"
                ),
            ).withColumn("feature_key", F.concat_ws("|", *feature["entity_key"]))
            found = (
                keys.join(values, ["feature_key", "as_of"])
                .groupBy("claim_id")
                .agg(F.max(name).alias(name))
            )
            result = result.join(found, "claim_id", "left")
        else:
            keyed = result.withColumn(
                "feature_key", F.concat_ws("|", *feature["entity_key"])
            ).withColumn("as_of", as_of)
            result = keyed.join(values, ["feature_key", "as_of"], "left").drop(
                "feature_key", "as_of"
            )
        result = result.withColumn(
            name, F.coalesce(F.col(name).cast("double"), F.lit(float(feature["default"])))
        )
    return result


def build_examples(spark: SparkSession) -> DataFrame:
    """Return every answered claim with its model inputs and its label."""
    claims = read(spark, "silver.claims").dropDuplicates(["claim_id"])
    lines = read(spark, "silver.service_lines")
    responses = read(spark, "silver.responses")
    categories = load_config("streaming.ss4_outcome_join")["carc_categories"]

    outcomes = ss4.claim_outcomes(responses, categories).select(
        "claim_id", (F.col("outcome") == "denied").cast("int").alias("label")
    )
    points = ss2.values_at_points(ss2.feature_events(claims, lines, responses))
    inputs = add_features_at_points(add_claim_inputs(claims), points)
    return inputs.join(outcomes, "claim_id").select(*KEEP, *model_inputs(), "label")


def _version(*frames: Any) -> str:
    """Return a version that changes when any claim of the sets changes."""
    ids = [f"{n}:{claim}" for n, frame in enumerate(frames) for claim in frame["claim_id"]]
    digest = hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest()
    return f"ds-{digest[:12]}"


def _pandas(frame: DataFrame) -> Any:
    """Return a pandas table. Times become Unix seconds, which convert without surprises."""
    return frame.withColumn("event_time", F.col("event_time").cast("long")).toPandas()


def _saved(spark: SparkSession, uri: str) -> DataFrame | None:
    try:
        return spark.read.parquet(uri)
    except Exception:
        return None


def make_datasets(spark: SparkSession, settings: dict[str, Any]) -> Datasets:
    """Build and save the sets. The golden set is created only once."""
    root, seed = settings["root"], int(settings.get("seed", 42))
    examples = build_examples(spark).persist()
    try:
        last = examples.agg(F.max("event_time").cast("long")).first()[0]
        if last is None:
            raise ValueError("no answered claim yet: let the payer simulator answer first")
        cutoff = F.timestamp_seconds(F.lit(int(last) - int(settings["recent_days"]) * 86400))
        recent = examples.where(F.col("event_time") >= cutoff)
        older = examples.where(F.col("event_time") < cutoff)

        golden_uri = dataset_uri(root, settings["golden_version"], "golden")
        golden = _saved(spark, golden_uri)
        if golden is None:
            sample = older.sample(fraction=float(settings["golden_share"]), seed=seed)
            sample.orderBy("claim_id").limit(int(settings["golden_max"])).write.mode(
                "errorifexists"
            ).parquet(golden_uri)
            golden = spark.read.parquet(golden_uri)

        train = older.join(golden.select("claim_id"), "claim_id", "left_anti")
        train_pd, recent_pd = _pandas(train), _pandas(recent)
        if len(train_pd) < int(settings["min_train"]):
            raise ValueError(f"only {len(train_pd)} training examples: wait for more answers")
        if not len(recent_pd):
            raise ValueError("no recent example: wait for more answers")
        version = _version(train_pd, recent_pd)
        train.write.mode("overwrite").parquet(dataset_uri(root, version, "train"))
        recent.write.mode("overwrite").parquet(dataset_uri(root, version, "recent"))
        return Datasets(version, settings["golden_version"], train_pd, recent_pd, _pandas(golden))
    finally:
        examples.unpersist()


def default_root() -> str:
    """Return LAKE_ROOT, or an empty text for MinIO."""
    return os.environ.get("LAKE_ROOT", "")
