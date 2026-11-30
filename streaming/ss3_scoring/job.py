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
) -> None:
    """Score one micro-batch, save it, then publish it."""
    spark = batch.sparkSession
    query_id = current_query_id(batch)
    predictions_uri = table_uri("silver.predictions")

    def saved() -> DataFrame:
        return (
            spark.read.format("delta")
            .load(predictions_uri)
            .where((F.col("query_id") == query_id) & (F.col("batch_id") == batch_id))
        )

    if not saved().isEmpty():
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

    # Read again for every batch, so the newest features are used.
    features = spark.read.format("delta").load(table_uri("gold.features_current"))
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
            return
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
    finally:
        scored.unpersist()
    publish(transforms.kafka_messages(saved()))


def start(spark: SparkSession, config: dict[str, Any]) -> list[StreamingQuery]:
    """Start the query."""
    registry = create_registry(spark, config["model_name"])
    claims = (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", config["max_files_per_trigger"])
        .load(table_uri("silver.claims"))
    )

    def publish(messages: DataFrame) -> None:
        write_topic(messages, config["predictions_topic"], config)

    def write(batch: DataFrame, batch_id: int) -> None:
        score_batch(batch, batch_id, registry, config, publish)

    return [start_query(claims, "ss3", "scoring", write, config)]
