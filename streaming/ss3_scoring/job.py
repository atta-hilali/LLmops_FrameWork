"""SS3 reading and writing. The logic is in transforms.py, llm_client.py and registry.py.

LLM answers can change between two attempts, and so can the model aliases. Each
batch is therefore scored once and saved in Delta, and Kafka gets what was saved.
If Spark runs a batch again after a crash, it only publishes the saved rows, so
Delta and Kafka always agree. Kafka may then contain the same prediction twice:
consumers must deduplicate on prediction_id.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from streaming.common.kafka import write_topic
from streaming.common.runtime import start_query
from streaming.common.tables import append_once, current_query_id, table_uri
from streaming.ss3_scoring import transforms
from streaming.ss3_scoring.llm_client import LlmSettings, RiskyClaim, explain_all
from streaming.ss3_scoring.registry import LoadedModel, ModelRegistry, create_registry

TABLES = [
    "silver.claims",
    "silver.predictions",
    "silver.predictions_shadow",
    "gold.features_current",
]

Publish = Callable[[DataFrame], None]


def _model_score(model: LoadedModel | None) -> Column:
    if model is None:
        return F.lit(None).cast("double")
    inputs = F.struct(*[F.col(name) for name in transforms.model_inputs()])
    return model.score(inputs).cast("double")


def _explain(scored: DataFrame, config: dict[str, Any]) -> list[dict[str, Any]]:
    """Ask the LLM about the risky claims."""
    inputs = transforms.model_inputs()
    rows = (
        scored.where(F.col("risk_score") >= config["cascade_threshold"])
        .select("claim_id", "claim_json", "risk_score", *inputs)
        .collect()
    )
    claims = [
        RiskyClaim(
            row["claim_id"],
            row["claim_json"],
            row["risk_score"],
            {name: row[name] for name in inputs},
        )
        for row in rows
    ]
    return asyncio.run(explain_all(claims, LlmSettings(**config["llm"]))) if claims else []


def score_batch(
    batch: DataFrame,
    batch_id: int,
    registry: ModelRegistry,
    config: dict[str, Any],
    publish: Publish,
    may_be_saved: bool = True,
) -> None:
    """Score one micro-batch, save it, then publish the saved rows.

    Set ``may_be_saved`` to false only when this cannot be a retry. This saves
    reading the predictions table before scoring.
    """
    spark = batch.sparkSession
    query_id = current_query_id(batch)
    predictions_uri = table_uri("silver.predictions")

    def saved() -> DataFrame:
        return (
            spark.read.format("delta")
            .load(predictions_uri)
            .where((F.col("query_id") == query_id) & (F.col("batch_id") == batch_id))
        )

    if may_be_saved and not saved().isEmpty():
        publish(transforms.kafka_messages(saved()))
        return

    registry.refresh()
    champion, challenger = registry.champion, registry.challenger
    plan = transforms.ServingPlan(
        champion=champion.label if champion else None,
        challenger=challenger.label if challenger else None,
        challenger_stage=challenger.stage if challenger else None,
        canary_percent=config["canary_percent"],
    )

    # Read again for every batch, so the newest features are used. The batch uses
    # them several times, so they are kept in memory until it ends.
    features = spark.read.format("delta").load(table_uri("gold.features_current")).persist()
    try:
        has_claims = _score_and_save(
            batch, features, champion, challenger, plan, config, query_id, batch_id
        )
    finally:
        features.unpersist()
    if has_claims:
        publish(transforms.kafka_messages(saved()))


def _score_and_save(
    batch: DataFrame,
    features: DataFrame,
    champion: LoadedModel | None,
    challenger: LoadedModel | None,
    plan: transforms.ServingPlan,
    config: dict[str, Any],
    query_id: str,
    batch_id: int,
) -> bool:
    """Score the claims and save the predictions, which are always saved last.

    Return False when the batch has no claims.
    """
    spark = batch.sparkSession
    version = transforms.features_version(features)
    started = time.monotonic()
    claims = transforms.add_streaming_features(transforms.add_claim_inputs(batch), features)
    with_scores = (
        transforms.add_rules(claims)
        .withColumn("champion_raw", _model_score(champion))
        .withColumn("challenger_raw", _model_score(challenger))
    )
    scored = transforms.choose_scores(with_scores, plan).persist()
    try:
        if scored.count() == 0:  # this also runs the models, so the time below is real
            return False
        risk_latency_ms = int((time.monotonic() - started) * 1000)
        results = spark.createDataFrame(_explain(scored, config), transforms.LLM_RESULT_SCHEMA)

        # Predictions are saved last: once they exist, the batch is never scored again.
        if challenger is not None:
            shadow = transforms.build_shadow(scored, plan, version, query_id, batch_id)
            append_once(shadow, "silver.predictions_shadow", query_id, batch_id)
        predictions = transforms.build_predictions(
            scored,
            results,
            config["cascade_threshold"],
            version,
            risk_latency_ms,
            query_id,
            batch_id,
        )
        append_once(predictions.coalesce(1), "silver.predictions", query_id, batch_id)
        return True
    finally:
        scored.unpersist()


def read_claims(spark: SparkSession, config: dict[str, Any]) -> DataFrame:
    """Read new claims, with a limit on the size of a batch."""
    return (
        spark.readStream.format("delta")
        .option("maxBytesPerTrigger", config["max_bytes_per_trigger"])
        .load(table_uri("silver.claims"))
    )


def batch_writer(
    registry: ModelRegistry, config: dict[str, Any], publish: Publish
) -> Callable[[DataFrame, int], None]:
    """Return the function that handles the batches of one run of the query.

    Only the first batch after a start can be a retry. If any later batch fails,
    the query stops, and that batch is the first one after the restart.
    """
    first = True

    def write(batch: DataFrame, batch_id: int) -> None:
        nonlocal first
        score_batch(batch, batch_id, registry, config, publish, may_be_saved=first)
        first = False

    return write


def start(spark: SparkSession, config: dict[str, Any]) -> list[StreamingQuery]:
    """Start the query."""
    registry = create_registry(spark, config["model_name"])

    def publish(messages: DataFrame) -> None:
        write_topic(messages, config["predictions_topic"], config)

    return [
        start_query(
            read_claims(spark, config),
            "ss3",
            "scoring",
            batch_writer(registry, config, publish),
            config,
            config["scoring_trigger_seconds"],
        )
    ]
