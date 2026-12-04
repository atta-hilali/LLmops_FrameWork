"""SS3 logic: build the model inputs, choose the model and build the prediction rows."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from contracts import SCHEMA_VERSION, features, tables, taxonomy

BOOTSTRAP_VERSION = "bootstrap-0"

# Saved as features_version when SS2 has not written any feature yet, so that
# default values are never mistaken for real ones.
NO_FEATURES = "none"

ISSUES_TYPE = tables()["silver.predictions"]["columns"]["issues"]
LLM_RESULT_SCHEMA = (
    f"claim_id STRING, issues {ISSUES_TYPE}, evidence_status STRING, abstained BOOLEAN, "
    "abstain_reason STRING, explained_by STRING, llm_version STRING, prompt_version STRING, "
    "llm_latency_ms INT, llm_tokens INT"
)

_FILING_LIMIT_DAYS = 90
_EXPENSIVE_LINE = 800.0


def model_inputs() -> list[str]:
    """Return the columns given to the risk model, in the order of the contract."""
    return list(features()["model_inputs"])


def _scoring_features() -> dict[str, dict[str, Any]]:
    return {
        name: feature
        for name, feature in features()["streaming_features"].items()
        if feature.get("used_by_scoring", True)
    }


def add_claim_inputs(claims: DataFrame) -> DataFrame:
    """Add the model inputs that come from the claim itself."""
    lines = F.col("service_lines")
    has_auth = F.col("prior_auth_ref").isNotNull()
    valid_auth = F.col("date_of_service").between(
        F.col("prior_auth_valid_from"), F.col("prior_auth_valid_until")
    )
    inputs = {
        "total_units": F.aggregate(
            lines, F.lit(0.0), lambda total, line: total + line["units"].cast("double")
        ),
        "max_line_charge": F.array_max(lines["charge"]),
        "diagnosis_count": F.size("diagnosis_codes"),
        "attachment_count": F.size("attachments"),
        "note_length": F.length("clinical_note"),
        "days_to_submit": F.datediff(F.to_date("event_time"), F.col("date_of_service")),
        "has_prior_auth": has_auth,
        "auth_valid_on_service_date": has_auth & valid_auth,
    }
    result = claims
    for name, value in inputs.items():
        result = result.withColumn(name, F.coalesce(value.cast("double"), F.lit(0.0)))
    for name in ("patient_age", "line_count", "total_charge"):
        result = result.withColumn(name, F.coalesce(F.col(name).cast("double"), F.lit(0.0)))
    return result


def latest_features(table: DataFrame) -> DataFrame:
    """Keep one value for each feature and entity.

    The table should already have one row for each. If it ever had two, the
    joins below would score the same claim twice.
    """
    return table.groupBy("feature_name", "entity_key").agg(
        F.max_by("value", F.struct("window_end", "updated_at")).alias("value")
    )


def features_version(table: DataFrame) -> str:
    """Return the newest feature version in the table, or ``none`` if it is empty."""
    newest = table.agg(
        F.max_by("features_version", F.struct("updated_at", "features_version"))
    ).first()
    return newest[0] if newest and newest[0] else NO_FEATURES


def add_streaming_features(claims: DataFrame, table: DataFrame) -> DataFrame:
    """Add the features calculated by SS2, with the default value when there is none."""
    latest = latest_features(table)
    result = claims
    for name, feature in _scoring_features().items():
        values = latest.where(F.col("feature_name") == name).select(
            F.col("entity_key").alias("feature_key"), F.col("value").alias(name)
        )
        if "per_line" in feature:
            # One claim has several lines, so keep the highest value (see features.yaml).
            others = [part for part in feature["entity_key"] if part != "procedure_code"]
            keys = claims.select(
                "claim_id",
                *others,
                F.explode(F.array_distinct(F.col("service_lines")["procedure_code"])).alias(
                    "procedure_code"
                ),
            )
            found = (
                keys.withColumn("feature_key", F.concat_ws("|", *feature["entity_key"]))
                .join(values, "feature_key")
                .groupBy("claim_id")
                .agg(F.max(name).alias(name))
            )
            result = result.join(found, "claim_id", "left")
        else:
            result = (
                result.withColumn("feature_key", F.concat_ws("|", *feature["entity_key"]))
                .join(values, "feature_key", "left")
                .drop("feature_key")
            )
        default = F.lit(float(feature["default"]))
        result = result.withColumn(name, F.coalesce(F.nanvl(name, default), default))
    return result


def add_rules(claims: DataFrame) -> DataFrame:
    """Add the B0 rules: the baseline, and the score used until a model is released.

    They only use common billing knowledge and what the claim says. They must
    never use the generator's code list or the payer simulator's hidden rules.
    """
    has_auth = F.col("has_prior_auth") == 1
    rules: dict[str, tuple[Column, float]] = {
        "authorization_not_valid": (
            has_auth & (F.col("auth_valid_on_service_date") == 0),
            0.90,
        ),
        "filed_late": (F.col("days_to_submit") > _FILING_LIMIT_DAYS, 0.85),
        "service_after_claim": (F.col("days_to_submit") < 0, 0.70),
        "expensive_without_authorization": (
            ~has_auth & (F.col("max_line_charge") >= _EXPENSIVE_LINE),
            0.60,
        ),
        "payer_often_denies": (F.col("payer_proc_denial_rate_7d") >= 0.5, 0.55),
    }
    flags = F.array_compact(
        F.array(*[F.when(condition, F.lit(name)) for name, (condition, _) in rules.items()])
    )
    score = F.greatest(
        F.lit(0.05),
        F.lit(0.0),
        *[F.when(condition, F.lit(risk)) for condition, risk in rules.values()],
    )
    return claims.withColumn("rules_flags", flags).withColumn("rules_score", score)


def is_canary(claim_id: Column, percent: int) -> Column:
    """Return true for a fixed share of claims. The same claim always gets the same answer."""
    return F.pmod(F.xxhash64(claim_id), F.lit(100)) < percent


def _usable_score(score: Column) -> Column:
    """Limit a model score to 0-1, or return null when it is missing or not a number.

    The null check is needed: for a null score, ``isnan`` is false and ``least``
    returns 1. Without it, a missing model would give every claim the highest risk.
    """
    usable = score.isNotNull() & ~F.isnan(score)
    return F.when(usable, F.greatest(F.lit(0.0), F.least(F.lit(1.0), score)))


@dataclass(frozen=True)
class ServingPlan:
    """Which models score this micro-batch. A missing model has version ``None``."""

    champion: str | None = None
    challenger: str | None = None
    challenger_stage: str | None = None
    canary_percent: int = 20


def choose_scores(claims: DataFrame, plan: ServingPlan) -> DataFrame:
    """Choose the score used for each claim, and record which model gave it.

    Needs ``champion_raw`` and ``challenger_raw``, which are null when there is no
    such model. If a model gives no usable score, the next choice is used:
    challenger (canary claims only), then champion, then the B0 rules.
    """
    scored = claims.withColumn("champion_score", _usable_score(F.col("champion_raw"))).withColumn(
        "challenger_score", _usable_score(F.col("challenger_raw"))
    )
    in_canary = F.lit(plan.challenger is not None and plan.challenger_stage == "canary")
    use_challenger = (
        in_canary
        & is_canary(F.col("claim_id"), plan.canary_percent)
        & F.col("challenger_score").isNotNull()
    )
    return (
        scored.withColumn(
            "served_by",
            F.when(use_challenger, F.lit("challenger"))
            .when(F.col("champion_score").isNotNull(), F.lit("champion"))
            .otherwise(F.lit("bootstrap")),
        )
        .withColumn(
            "risk_score",
            F.when(F.col("served_by") == "challenger", F.col("challenger_score"))
            .when(F.col("served_by") == "champion", F.col("champion_score"))
            .otherwise(F.col("rules_score")),
        )
        .withColumn(
            "risk_model_version",
            F.when(F.col("served_by") == "challenger", F.lit(plan.challenger))
            .when(F.col("served_by") == "champion", F.lit(plan.champion))
            .otherwise(F.lit(BOOTSTRAP_VERSION)),
        )
    )


def risk_level(score: Column, threshold: float) -> Column:
    """Return the risk level. Every claim sent to the LLM is ``high``.

    The review screen shows high-risk claims, so a reviewer sees them all.
    """
    return (
        F.when(score >= threshold, F.lit("high"))
        .when(score >= threshold * 0.6, F.lit("medium"))
        .otherwise(F.lit("low"))
    )


def prediction_id(claim_id: Column) -> Column:
    """Return the same ID every time for the same claim, so retries are easy to spot."""
    return F.concat(F.lit("P-"), F.substring(F.sha2(claim_id, 256), 1, 20))


def build_predictions(
    scored: DataFrame,
    llm_results: DataFrame,
    threshold: float,
    features_version_used: str,
    risk_latency_ms: int,
    query_id: str,
    batch_id: int,
) -> DataFrame:
    """Join the scores and the LLM results into silver.predictions rows."""
    no_issues = F.array().cast(ISSUES_TYPE)
    return (
        scored.join(llm_results, "claim_id", "left")
        .withColumn("prediction_id", prediction_id(F.col("claim_id")))
        .withColumn("risk_level", risk_level(F.col("risk_score"), threshold))
        .withColumn("issues", F.coalesce("issues", no_issues))
        .withColumn("evidence_status", F.coalesce("evidence_status", F.lit("incomplete")))
        .withColumn("abstained", F.coalesce("abstained", F.lit(False)))
        .withColumn("explained_by", F.coalesce("explained_by", F.lit("none")))
        .withColumn("features_version", F.lit(features_version_used))
        .withColumn("taxonomy_version", F.lit(taxonomy()["version"]))
        .withColumn("risk_latency_ms", F.lit(risk_latency_ms))
        .withColumn("scored_at", F.current_timestamp())
        .withColumn("query_id", F.lit(query_id))
        .withColumn("batch_id", F.lit(batch_id).cast("bigint"))
        .select(*tables()["silver.predictions"]["columns"])
    )


def build_shadow(
    scored: DataFrame,
    plan: ServingPlan,
    features_version_used: str,
    query_id: str,
    batch_id: int,
) -> DataFrame:
    """Build the silver.predictions_shadow rows.

    Both scores are saved for every claim, so both models are later compared on
    exactly the same claims, even during the canary stage.
    """
    return (
        scored.where(F.col("challenger_score").isNotNull())
        .withColumn("prediction_id", prediction_id(F.col("claim_id")))
        .withColumn("champion_version", F.lit(plan.champion).cast("string"))
        .withColumn("challenger_version", F.lit(plan.challenger).cast("string"))
        .withColumn("challenger_stage", F.lit(plan.challenger_stage).cast("string"))
        .withColumn("features_version", F.lit(features_version_used))
        .withColumn("scored_at", F.current_timestamp())
        .withColumn("query_id", F.lit(query_id))
        .withColumn("batch_id", F.lit(batch_id).cast("bigint"))
        .select(*tables()["silver.predictions_shadow"]["columns"])
    )


def kafka_messages(predictions: DataFrame) -> DataFrame:
    """Convert saved predictions to Kafka messages that follow the contract."""
    body = F.struct(
        F.lit(SCHEMA_VERSION).alias("schema_version"),
        "prediction_id",
        "claim_id",
        F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_time"),
        "risk_score",
        "risk_level",
        "issues",
        "evidence_status",
        "abstained",
        "abstain_reason",
        "explained_by",
        F.struct(
            F.col("risk_model_version").alias("risk_model"),
            F.col("llm_version").alias("llm"),
            F.col("prompt_version").alias("prompt"),
            F.col("features_version").alias("features"),
            F.col("taxonomy_version").alias("taxonomy"),
        ).alias("versions"),
        F.struct(
            F.col("risk_latency_ms").alias("risk"),
            F.col("llm_latency_ms").alias("llm"),
        ).alias("latency_ms"),
    )
    return predictions.select(F.col("claim_id").alias("key"), F.to_json(body).alias("value"))
