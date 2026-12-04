"""SS3 scores every claim once, chooses the right model, and Delta and Kafka agree."""

import json
from datetime import UTC, datetime

import cahier_examples as examples
import pytest
from helpers import kafka_frame, run_stream
from pyspark.sql import functions as F

import contracts
from streaming.common.parsing import raw_messages
from streaming.common.tables import table_uri
from streaming.ss1_ingest import transforms as ss1
from streaming.ss3_scoring import job, transforms
from streaming.ss3_scoring.llm_client import abstention
from streaming.ss3_scoring.registry import LoadedModel
from streaming.ss3_scoring.transforms import ServingPlan

CONFIG = {
    "cascade_threshold": 0.5,
    "canary_percent": 20,
    "max_bytes_per_trigger": "512k",
    "llm": {
        "url": "http://unused",
        "max_parallel": 8,
        "timeout_seconds": 20,
        "batch_budget_seconds": 60,
    },
}


def silver(spark, *claims):
    return ss1.silver_claims(ss1.check_claims(raw_messages(kafka_frame(spark, list(claims)))))


def safe_claim(claim_id):
    """A claim that no rule flags."""
    return {
        **examples.CLAIM,
        "claim_id": claim_id,
        "service_lines": examples.CLAIM["service_lines"][:1],
        "prior_auth": None,
    }


def feature_rows(spark, *rows):
    """Build gold.features_current rows from (feature, key, value, hour)."""
    schema = ", ".join(
        f"{name} {kind}"
        for name, kind in contracts.tables()["gold.features_current"]["columns"].items()
    )
    return spark.createDataFrame(
        [
            (name, key, value, when, when, "f-1.0", when)
            for name, key, value, hour in rows
            for when in [datetime(2026, 3, 2, hour, tzinfo=UTC)]
        ],
        schema,
    )


def with_inputs(spark, claims, *features):
    table = feature_rows(spark, *features)
    return transforms.add_streaming_features(transforms.add_claim_inputs(claims), table)


# --- Model inputs ---


def test_claim_inputs_have_the_right_values(spark):
    row = transforms.add_claim_inputs(silver(spark, examples.CLAIM)).first()
    expected = {
        "patient_age": 54.0,
        "line_count": 2.0,
        "total_units": 2.0,
        "total_charge": 1020.0,
        "max_line_charge": 900.0,
        "diagnosis_count": 1.0,
        "attachment_count": 1.0,
        "note_length": float(len(examples.CLAIM["clinical_note"])),
        "days_to_submit": 3.0,
        "has_prior_auth": 1.0,
        "auth_valid_on_service_date": 0.0,  # it ended two days before the visit
    }
    assert {name: row[name] for name in expected} == expected


def test_model_inputs_are_doubles_and_never_null(spark):
    minimal = {
        key: value
        for key, value in safe_claim("C-1").items()
        if key not in ("prior_auth", "attachments", "clinical_note")
    }
    frame = with_inputs(spark, silver(spark, minimal)).select(*transforms.model_inputs())
    assert {kind for _, kind in frame.dtypes} == {"double"}
    assert None not in frame.first()


def test_streaming_features_use_the_right_keys_and_keep_one_row(spark):
    frame = with_inputs(
        spark,
        silver(spark, examples.CLAIM),
        ("payer_proc_denial_rate_7d", "PAYER-B|99213", 0.1, 1),
        ("payer_proc_denial_rate_7d", "PAYER-B|72148", 0.7, 1),
        ("payer_proc_denial_rate_7d", "PAYER-A|72148", 0.9, 1),  # another payer
        ("provider_error_rate_30d", "PRV-07", 0.2, 1),
        ("provider_error_rate_30d", "PRV-07", 0.3, 2),  # newer, so this one is used
        ("patient_claims_30d", "PT-5521", float("nan"), 1),
    )
    row = frame.first()
    assert frame.count() == 1
    assert row["payer_proc_denial_rate_7d"] == 0.7  # the highest of the two lines
    assert row["provider_error_rate_30d"] == 0.3
    assert row["patient_claims_30d"] == 0.0  # NaN becomes the default
    assert row["payer_claim_volume_1h"] == 0.0  # missing becomes the default


def test_features_version_is_none_until_features_exist(spark):
    assert transforms.features_version(feature_rows(spark)) == "none"
    assert transforms.features_version(feature_rows(spark, ("f", "k", 1.0, 1))) == "f-1.0"


# --- Rules and model choice ---


@pytest.mark.parametrize(
    ("changes", "flag", "score"),
    [
        ({}, "authorization_not_valid", 0.90),
        ({"date_of_service": "2025-11-01", "prior_auth": None}, "filed_late", 0.85),
        ({"date_of_service": "2026-03-20", "prior_auth": None}, "service_after_claim", 0.70),
        ({"prior_auth": None}, "expensive_without_authorization", 0.60),
    ],
)
def test_rules_flag_known_problems(spark, changes, flag, score):
    claims = silver(spark, {**examples.CLAIM, **changes})
    row = transforms.add_rules(with_inputs(spark, claims)).first()
    assert flag in row["rules_flags"]
    assert row["rules_score"] == score


def test_rules_give_a_safe_claim_a_low_score(spark):
    row = transforms.add_rules(with_inputs(spark, silver(spark, safe_claim("C-1")))).first()
    assert (row["rules_flags"], row["rules_score"]) == ([], 0.05)


def score_choice(spark, champion, challenger, plan, count=1):
    frame = (
        spark.range(count)
        .select(F.concat(F.lit("C-"), F.col("id").cast("string")).alias("claim_id"))
        .withColumn("rules_score", F.lit(0.05))
        .withColumn("champion_raw", F.lit(champion).cast("double"))
        .withColumn("challenger_raw", F.lit(challenger).cast("double"))
    )
    return transforms.choose_scores(frame, plan)


@pytest.mark.parametrize(
    ("champion", "expected"),
    [
        (0.7, ("champion", 0.7, "shield-risk:1")),
        (1.7, ("champion", 1.0, "shield-risk:1")),
        (-0.2, ("champion", 0.0, "shield-risk:1")),
        (None, ("bootstrap", 0.05, "bootstrap-0")),
        (float("nan"), ("bootstrap", 0.05, "bootstrap-0")),
    ],
)
def test_champion_is_used_unless_its_score_is_unusable(spark, champion, expected):
    row = score_choice(spark, champion, None, ServingPlan(champion="shield-risk:1")).first()
    assert (row["served_by"], row["risk_score"], row["risk_model_version"]) == expected


def test_a_shadow_challenger_never_serves(spark):
    plan = ServingPlan("shield-risk:1", "shield-risk:2", "shadow")
    frame = score_choice(spark, 0.1, 0.9, plan, 500)
    assert frame.where("served_by <> 'champion'").count() == 0


def test_canary_gives_20_percent_of_claims_to_the_challenger(spark):
    plan = ServingPlan("shield-risk:1", "shield-risk:2", "canary", 20)
    first = score_choice(spark, 0.1, 0.9, plan, 5000).where("served_by = 'challenger'")
    again = score_choice(spark, 0.1, 0.9, plan, 5000).where("served_by = 'challenger'")
    assert 0.18 < first.count() / 5000 < 0.22
    assert first.select("claim_id").exceptAll(again.select("claim_id")).isEmpty()
    assert {tuple(r) for r in first.select("risk_score", "risk_model_version").collect()} == {
        (0.9, "shield-risk:2")
    }


def test_risk_level_is_high_for_every_claim_sent_to_the_llm(spark):
    frame = spark.createDataFrame([(0.1,), (0.3,), (0.49,), (0.5,), (0.9,)], "score DOUBLE")
    levels = frame.select(transforms.risk_level(F.col("score"), 0.5)).collect()
    assert [row[0] for row in levels] == ["low", "medium", "medium", "high", "high"]


# --- Whole batches ---


class Registry:
    """Stands in for MLflow. Each model gives a fixed score."""

    def __init__(self, champion=None, challenger=None, stage="shadow"):
        self.refreshes = 0
        self.champion = self._model("1", champion, None)
        self.challenger = self._model("2", challenger, stage)

    @staticmethod
    def _model(version, score, stage):
        if score is None:
            return None
        return LoadedModel("shield-risk", version, stage, lambda inputs: F.lit(score))

    def refresh(self):
        self.refreshes += 1


@pytest.fixture
def pipeline(spark, lake, tmp_path, monkeypatch):
    """Run SS3 on silver.claims, and record the LLM calls and the Kafka messages."""

    class Pipeline:
        llm_calls = []
        published = []
        fail_publish = False

        def add(self, *claims):
            silver(spark, *claims).coalesce(1).write.format("delta").mode("append").save(
                table_uri("silver.claims")
            )

        def publish(self, messages):
            if self.fail_publish:
                raise RuntimeError("Kafka is down")
            self.published.append([json.loads(row["value"]) for row in messages.collect()])

        def run(self, registry, one_file_per_batch=True):
            """Run the job's own batch function, as after a (re)start."""
            if one_file_per_batch:
                source = (
                    spark.readStream.format("delta")
                    .option("maxFilesPerTrigger", 1)
                    .load(table_uri("silver.claims"))
                )
            else:
                source = job.read_claims(spark, CONFIG)
            write = job.batch_writer(registry, CONFIG, self.publish)
            run_stream(source, tmp_path / "checkpoint", write)

    result = Pipeline()
    result.llm_calls, result.published = [], []

    async def explain_all(claims, settings):
        # A different answer each time, like a real LLM.
        result.llm_calls.append([claim.claim_id for claim in claims])
        answer = {
            "issues": examples.PREDICTION["issues"],
            "evidence_status": "sufficient",
            "abstained": False,
            "explained_by": "llm",
            "llm_version": f"llm-answer-{len(result.llm_calls)}",
            "prompt_version": "explain-v1",
            "llm_latency_ms": 100,
            "llm_tokens": 50,
        }
        return [
            {**abstention(c.claim_id, "timeout"), **answer, "abstain_reason": None}
            if c.claim_id != "C-ABSTAIN"
            else abstention(c.claim_id, "timeout", 20_000)
            for c in claims
        ]

    monkeypatch.setattr(job, "explain_all", explain_all)
    return result


def test_batch_without_a_model_uses_the_bootstrap_scorer(pipeline, lake):
    abstain = {**examples.CLAIM, "claim_id": "C-ABSTAIN"}
    pipeline.add(examples.CLAIM, safe_claim("C-SAFE"), abstain)
    pipeline.run(Registry())

    assert sorted(pipeline.llm_calls[0]) == ["C-000123", "C-ABSTAIN"]  # only the risky ones
    rows = {row["claim_id"]: row for row in lake("silver.predictions").collect()}
    assert len(rows) == 3
    assert {row["risk_model_version"] for row in rows.values()} == {"bootstrap-0"}
    assert {row["features_version"] for row in rows.values()} == {"none"}
    assert rows["C-000123"]["explained_by"] == "llm"
    assert rows["C-SAFE"]["explained_by"] == "none"
    assert (rows["C-SAFE"]["abstained"], rows["C-SAFE"]["llm_latency_ms"]) == (False, None)
    assert (rows["C-ABSTAIN"]["abstained"], rows["C-ABSTAIN"]["issues"]) == (True, [])
    assert lake("silver.predictions_shadow").count() == 0

    messages = pipeline.published[0]
    assert len(messages) == 3
    for message in messages:
        assert contracts.validation_errors("prediction", message) == []
        assert message["event_time"] == examples.CLAIM["event_time"]
        assert message["versions"]["taxonomy"] == "1.0"


def test_retry_after_a_kafka_failure_publishes_the_saved_answer(pipeline, lake):
    pipeline.add(examples.CLAIM)
    pipeline.fail_publish = True
    with pytest.raises(Exception, match="Kafka is down"):
        pipeline.run(Registry())
    pipeline.fail_publish = False
    retried = Registry(champion=0.99)  # the alias changed in the meantime
    pipeline.run(retried)

    assert len(pipeline.llm_calls) == 1  # the LLM was not asked again
    assert retried.refreshes == 0  # and neither was the model
    row = lake("silver.predictions").collect()
    message = pipeline.published[0]
    assert len(row) == len(message) == 1
    assert message[0]["versions"]["llm"] == row[0]["llm_version"] == "llm-answer-1"
    assert message[0]["versions"]["risk_model"] == "bootstrap-0"


def test_retry_after_a_crash_in_a_later_batch_is_found_too(pipeline, lake):
    """The table is only checked in the first batch after a start."""
    pipeline.add(examples.CLAIM)
    pipeline.add({**examples.CLAIM, "claim_id": "C-2"})
    real_publish = pipeline.publish
    calls = []

    def fail_second(messages):
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("Kafka is down")
        real_publish(messages)

    pipeline.publish = fail_second
    with pytest.raises(Exception, match="Kafka is down"):
        pipeline.run(Registry())
    pipeline.publish = real_publish
    pipeline.run(Registry(champion=0.99))

    assert len(pipeline.llm_calls) == 2  # the second batch was not scored again
    assert lake("silver.predictions").count() == 2
    published = [message for batch in pipeline.published for message in batch]
    assert sorted(message["claim_id"] for message in published) == ["C-000123", "C-2"]
    assert {message["versions"]["risk_model"] for message in published} == {"bootstrap-0"}


def test_crash_before_the_save_scores_the_batch_again(pipeline, lake, monkeypatch):
    pipeline.add(examples.CLAIM)

    def crash(df, table, query_id, batch_id):
        raise RuntimeError("simulated crash")

    with monkeypatch.context() as patch:
        patch.setattr(job, "append_once", crash)
        with pytest.raises(Exception, match="simulated crash"):
            pipeline.run(Registry())
    assert lake("silver.predictions").count() == 0
    assert pipeline.published == []
    pipeline.run(Registry())
    assert lake("silver.predictions").count() == 1
    assert len(pipeline.published) == 1


def test_scoring_catches_up_with_many_small_files(pipeline, lake):
    """With one file per batch, SS3 could never catch up with SS1."""
    for number in range(8):
        pipeline.add(safe_claim(f"C-{number}"))
    pipeline.run(Registry(), one_file_per_batch=False)
    rows = lake("silver.predictions").select("claim_id", "batch_id").collect()
    assert sorted(row["claim_id"] for row in rows) == [f"C-{n}" for n in range(8)]
    assert len({row["batch_id"] for row in rows}) == 1


def test_shadow_rows_have_both_scores_and_a_reload_needs_no_restart(pipeline, lake):
    registry = Registry(champion=0.2)
    reload = registry.refresh

    def refresh():
        reload()
        if registry.refreshes == 2:  # the alias changes between the two batches
            new = Registry(champion=0.3, challenger=0.8)
            registry.champion, registry.challenger = new.champion, new.challenger

    registry.refresh = refresh
    pipeline.add(safe_claim("C-1"))
    pipeline.add(safe_claim("C-2"))
    pipeline.run(registry)

    scores = {r["claim_id"]: r["risk_score"] for r in lake("silver.predictions").collect()}
    assert scores == {"C-1": 0.2, "C-2": 0.3}
    shadow = lake("silver.predictions_shadow").collect()
    assert [(r["claim_id"], r["champion_score"], r["challenger_score"]) for r in shadow] == [
        ("C-2", 0.3, 0.8)
    ]
    assert (shadow[0]["challenger_version"], shadow[0]["challenger_stage"]) == (
        "shield-risk:2",
        "shadow",
    )
    published = [message["risk_score"] for batch in pipeline.published for message in batch]
    assert 0.8 not in published  # a shadow score never leaves the shadow table
