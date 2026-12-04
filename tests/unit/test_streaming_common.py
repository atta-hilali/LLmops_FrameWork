"""Parts of the streaming jobs that do not need Spark."""

import asyncio
import json
from types import SimpleNamespace

import cahier_examples as examples
import httpx
import pytest

import contracts
from streaming.common.config import expand, load_config
from streaming.common.health import METRICS, QueryHealth, kafka_lag
from streaming.common.spark import s3_config
from streaming.common.tables import create_table_sql, table_uri
from streaming.run import JOBS
from streaming.ss3_scoring.llm_client import LlmSettings, RiskyClaim, explain_all
from streaming.ss3_scoring.registry import STAGE_TAG, ModelRegistry

# --- Settings and tables ---


def test_variables_are_replaced():
    assert expand("a: ${NAME:-x}", {}) == "a: x"
    assert expand("a: ${NAME:-x}", {"NAME": "y"}) == "a: y"
    assert expand("a: ${NAME:-x}", {"NAME": ""}) == "a: x"
    with pytest.raises(KeyError, match="NAME"):
        expand("a: ${NAME}", {})


def test_job_settings_match_the_cahier():
    for job in ("ss1", "ss3", "ss5"):
        config = load_config(JOBS[job], env={})
        assert config["trigger_seconds"] == 5
    ss1, ss3 = load_config(JOBS["ss1"], env={}), load_config(JOBS["ss3"], env={})
    assert (ss1["watermark"], ss1["max_offsets_per_trigger"]) == ("1 day", 2000)
    # The two queries that every claim waits for run more often.
    assert ss1["claims_silver_trigger_seconds"] == ss3["scoring_trigger_seconds"] == 1
    assert ss3["max_bytes_per_trigger"] == "512k"
    assert (ss3["cascade_threshold"], ss3["canary_percent"]) == (0.5, 20)
    assert (ss3["llm"]["max_parallel"], ss3["llm"]["timeout_seconds"]) == (8, 20)
    LlmSettings(**ss3["llm"])


def test_table_locations(monkeypatch):
    monkeypatch.delenv("LAKE_ROOT", raising=False)
    assert table_uri("silver.claims") == "s3a://silver/claims"
    assert table_uri("silver.claims", scheme="s3") == "s3://silver/claims"
    monkeypatch.setenv("LAKE_ROOT", "/data/lake/")
    assert table_uri("gold.features_current") == "/data/lake/gold/features_current"
    with pytest.raises(KeyError, match="unknown table"):
        table_uri("silver.unknown")


def test_only_the_updated_table_has_a_change_feed():
    for name in contracts.tables():
        expected = str(name == "gold.labeled_predictions").lower()
        assert f"'delta.enableChangeDataFeed' = '{expected}'" in create_table_sql(name, "/t")


def test_s3_settings():
    assert s3_config({}) == {}
    env = {
        "LAKE_S3_ENDPOINT": "http://minio:9000",
        "LAKE_S3_ACCESS_KEY": "user",
        "LAKE_S3_SECRET_KEY": "password",
    }
    settings = s3_config(env)
    assert settings["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert settings["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"


# --- Health ---


def report(rows=100, arriving=20.0, processed=50.0, end=100, latest=100, **extra):
    return {
        "batchId": 3,
        "batchDuration": 2500,
        "numInputRows": rows,
        "inputRowsPerSecond": arriving,
        "processedRowsPerSecond": processed,
        "eventTime": {"watermark": "1970-01-02T00:00:00.000Z"},
        "stateOperators": [
            {"numRowsTotal": 10, "memoryUsedBytes": 1000, "numRowsDroppedByWatermark": 2},
            {"numRowsTotal": 5, "memoryUsedBytes": 500, "numRowsDroppedByWatermark": 1},
        ],
        "sources": [
            {"endOffset": {"t": {"0": end}}, "latestOffset": {"t": {"0": latest}}}
        ],
        **extra,
    }


def test_health_values():
    health = QueryHealth(5.0)
    health.update(report())
    values = health.update(report(end=90))
    assert set(values) == set(METRICS)
    assert values["batch_duration_seconds"] == 2.5
    assert values["watermark_timestamp_seconds"] == 86400
    assert (values["state_rows"], values["state_memory_bytes"]) == (15, 1500)
    assert (values["late_rows"], values["input_rows"]) == (6, 200)  # totals of two batches
    assert values["kafka_lag"] == 10


def test_kafka_lag_reads_text_or_objects_and_every_partition():
    source = {
        "endOffset": json.dumps({"t": {"0": 5, "1": 7}}),
        "latestOffset": json.dumps({"t": {"0": 10, "1": 7}}),
    }
    assert kafka_lag({"sources": [source]}) == 5
    delta = {"endOffset": {"reservoirVersion": 4, "index": -1}, "latestOffset": None}
    assert kafka_lag({"sources": [delta, {"endOffset": "not json"}, {}]}) == 0


def test_falling_behind_is_counted_until_the_query_catches_up():
    health = QueryHealth(5.0)
    slow = report(arriving=100.0, processed=50.0)
    assert [health.update(slow)["batches_behind"] for _ in range(3)] == [1, 2, 3]
    assert health.update(report())["batches_behind"] == 0


def test_growing_kafka_lag_counts_even_when_the_rates_look_fine():
    health = QueryHealth(5.0)
    lags = [5000, 9000, 13000, 4000]
    behind = [
        health.update(report(rows=2000, arriving=400.0, processed=400.0, end=0, latest=lag))[
            "batches_behind"
        ]
        for lag in lags
    ]
    assert behind == [1, 2, 3, 0]


def test_a_small_change_in_lag_is_not_falling_behind():
    health = QueryHealth(5.0)
    for lag in (3, 5, 8, 12):
        assert health.update(report(end=0, latest=lag))["batches_behind"] == 0


def test_missing_and_nan_values_become_zero():
    values = QueryHealth(5.0).update({"inputRowsPerSecond": "NaN", "stateOperators": None})
    assert values["input_rows_per_second"] == 0.0
    assert values["watermark_timestamp_seconds"] == 0.0


# --- LLM client ---


def risky(number, score=0.9, claim_json=None):
    claim = {**examples.CLAIM, "claim_id": f"C-{number}"}
    return RiskyClaim(f"C-{number}", claim_json or json.dumps(claim), score, {"line_count": 2.0})


def answer(claim_id, **changes):
    return {
        "claim_id": claim_id,
        "issues": examples.PREDICTION["issues"],
        "evidence_status": "sufficient",
        "abstained": False,
        "abstain_reason": None,
        "explained_by": "llm",
        "versions": {"llm": "m", "prompt": "explain-v1", "taxonomy": "1.0"},
        "tokens": {"prompt": 10, "completion": 5},
        **changes,
    }


def call(claims, handler, **changes):
    values = {
        "url": "http://llm",
        "max_parallel": 8,
        "timeout_seconds": 5.0,
        "batch_budget_seconds": 5.0,
        **changes,
    }
    transport = httpx.MockTransport(handler)
    return asyncio.run(explain_all(claims, LlmSettings(**values), transport))


def claim_id_of(request):
    return json.loads(request.content)["claim"]["claim_id"]


def test_every_claim_gets_its_own_answer():
    results = call(
        [risky(i) for i in range(30)],
        lambda request: httpx.Response(200, json=answer(claim_id_of(request))),
    )
    assert sorted(r["claim_id"] for r in results) == sorted(f"C-{i}" for i in range(30))
    assert all(r["explained_by"] == "llm" and r["llm_tokens"] == 15 for r in results)


@pytest.mark.parametrize(
    ("response", "reason"),
    [
        (httpx.Response(500), "llm_unavailable"),
        (httpx.Response(422), "claim_refused"),
        (httpx.Response(200, text="not json"), "invalid_answer"),
        (httpx.Response(200, json={}), "invalid_answer"),
        (httpx.Response(200, json=answer("C-OTHER")), "invalid_answer"),
        (httpx.Response(200, json=answer("C-1", abstained=True)), "invalid_answer"),
        (httpx.Response(200, json=answer("C-1", issues=[])), "invalid_answer"),
    ],
)
def test_every_failure_is_an_abstention(response, reason):
    result = call([risky(1)], lambda request: response)[0]
    assert (result["abstained"], result["issues"]) == (True, [])
    assert (result["abstain_reason"], result["explained_by"]) == (reason, "none")


def test_connection_errors_and_unreadable_claims_are_abstentions():
    def refuse(request):
        raise httpx.ConnectError("refused")

    assert call([risky(1)], refuse)[0]["abstain_reason"] == "llm_unavailable"
    broken = risky(1, claim_json="{} extra text")
    assert call([broken], refuse)[0]["abstain_reason"] == "invalid_answer"


class SlowService:
    def __init__(self, seconds):
        self.seconds = seconds
        self.order = []
        self.running = self.most_running = 0

    async def __call__(self, request):
        self.order.append(claim_id_of(request))
        self.running += 1
        self.most_running = max(self.most_running, self.running)
        try:
            await asyncio.sleep(self.seconds)
        finally:
            self.running -= 1
        return httpx.Response(200, json=answer(claim_id_of(request)))


def test_slow_call_is_an_abstention():
    result = call([risky(1)], SlowService(2.0), timeout_seconds=0.05)[0]
    assert result["abstain_reason"] == "timeout"


def test_at_most_eight_calls_run_together():
    service = SlowService(0.02)
    call([risky(i) for i in range(40)], service)
    assert service.most_running == 8


def test_the_riskiest_claims_go_first_and_the_batch_time_is_limited():
    service = SlowService(0.2)
    claims = [risky(i, score=0.5 + i / 100) for i in range(10)]
    results = call(claims, service, max_parallel=1, batch_budget_seconds=0.5)
    assert service.order[:2] == ["C-9", "C-8"]
    reasons = {r["claim_id"]: r["abstain_reason"] for r in results}
    assert reasons["C-9"] is None
    assert reasons["C-0"] == "llm_budget_exhausted"
    assert len(results) == 10


# --- Model registry ---


class NotFoundError(Exception):
    error_code = "RESOURCE_DOES_NOT_EXIST"


class AliasNotFoundError(Exception):
    error_code = "INVALID_PARAMETER_VALUE"


class FakeMlflow:
    def __init__(self, **aliases):
        self.aliases = aliases
        self.error = None
        self.loaded = []
        self.broken = set()

    def get_model_version_by_alias(self, name, alias):
        if self.error:
            raise self.error
        if alias not in self.aliases:
            raise AliasNotFoundError
        version, tags = self.aliases[alias]
        return SimpleNamespace(version=version, tags=tags)

    def load(self, name, version):
        self.loaded.append(version)
        if version in self.broken:
            raise RuntimeError("missing file")
        return lambda inputs: version


def registry(mlflow):
    return ModelRegistry(mlflow, mlflow.load, "shield-risk")


def test_there_is_no_model_until_one_is_registered():
    for error in (NotFoundError(), AliasNotFoundError()):
        mlflow = FakeMlflow()
        mlflow.error = error
        models = registry(mlflow)
        models.refresh()
        assert models.champion is None
        assert models.challenger is None


def test_changed_alias_is_loaded_once():
    mlflow = FakeMlflow(champion=("1", {}))
    models = registry(mlflow)
    models.refresh()
    models.refresh()
    assert models.champion.label == "shield-risk:1"
    mlflow.aliases["champion"] = ("2", {})
    models.refresh()
    assert models.champion.label == "shield-risk:2"
    mlflow.aliases["champion"] = ("1", {})  # rollback
    models.refresh()
    assert models.champion.label == "shield-risk:1"
    assert mlflow.loaded == ["1", "2", "1"]


def test_models_stay_in_use_while_mlflow_is_down():
    mlflow = FakeMlflow(champion=("1", {}), challenger=("2", {}))
    models = registry(mlflow)
    models.refresh()
    mlflow.error = ConnectionError("down")
    models.refresh()
    assert (models.champion.version, models.challenger.version) == ("1", "2")


def test_broken_champion_keeps_the_current_one_and_broken_challenger_is_ignored():
    mlflow = FakeMlflow(champion=("1", {}), challenger=("2", {}))
    models = registry(mlflow)
    models.refresh()
    mlflow.broken = {"3", "4"}
    mlflow.aliases = {"champion": ("3", {}), "challenger": ("4", {})}
    models.refresh()
    assert models.champion.version == "1"
    assert models.challenger is None


@pytest.mark.parametrize(
    ("tags", "stage"),
    [
        ({}, "shadow"),
        (None, "shadow"),
        ({STAGE_TAG: "canary"}, "canary"),
        ({STAGE_TAG: "CANARY!"}, "shadow"),
    ],
)
def test_challenger_stays_in_shadow_unless_the_tag_says_canary(tags, stage):
    models = registry(FakeMlflow(challenger=("2", tags)))
    models.refresh()
    assert models.challenger.stage == stage


def test_stage_change_does_not_load_the_model_again():
    mlflow = FakeMlflow(challenger=("2", {}))
    models = registry(mlflow)
    models.refresh()
    mlflow.aliases["challenger"] = ("2", {STAGE_TAG: "canary"})
    models.refresh()
    assert models.challenger.stage == "canary"
    assert mlflow.loaded == ["2"]


def test_champion_is_not_compared_with_itself_after_a_promotion():
    models = registry(FakeMlflow(champion=("2", {}), challenger=("2", {})))
    models.refresh()
    assert models.challenger is None
