"""SS6 computes the quality of each simulated day again when one of its labels changes."""

from datetime import datetime

from lake_data import prediction, save_predictions, table_rows

from streaming.common.config import load_config
from streaming.common.tables import table_uri
from streaming.ss6_metrics import job, transforms

CONFIG = {**load_config("streaming.ss6_metrics"), "postgres": {"host": ""}}


def labeled(claim_id, day, score, outcome, payer="PAYER-B"):
    level = "high" if score >= 0.5 else "low"
    return {
        "prediction_id": f"P-{claim_id}", "claim_id": claim_id, "payer_id": payer,
        "prediction_event_time": datetime(2026, 3, day, 10), "risk_score": score,
        "risk_level": level, "abstained": False, "risk_model_version": "shield-risk:1",
        "outcome": outcome,
    }  # fmt: skip


def test_metrics_of_a_window_per_payer_and_for_all(spark, lake):
    rows = [
        labeled("C-1", 1, 0.9, "denied"),  # true positive
        labeled("C-2", 1, 0.8, "paid"),  # false alarm
        labeled("C-3", 1, 0.1, "denied"),  # missed
        labeled("C-4", 1, 0.2, "paid", payer="PAYER-A"),  # true negative
        labeled("C-5", 1, 0.9, None),  # no answer yet: not counted for quality
    ]
    table_rows(spark, "gold.labeled_predictions", rows).write.format("delta").mode("append").save(
        table_uri("gold.labeled_predictions")
    )
    save_predictions(spark, *[prediction(r["claim_id"], r["prediction_event_time"]) for r in rows])
    windows = transforms.changed_windows(
        lake("gold.labeled_predictions").selectExpr(
            "prediction_event_time", "'insert' AS _change_type"
        )
    )
    job.update_windows(spark, windows, CONFIG)
    job.update_windows(spark, windows, CONFIG)  # a retry changes nothing

    found = {r["payer_id"]: r for r in lake("gold.metrics_windowed").collect()}
    assert set(found) == {"ALL", "PAYER-A", "PAYER-B"}
    total = found["ALL"]
    assert total["labeled_count"] == 4
    assert (total["precision"], total["recall"]) == (0.5, 0.5)
    assert total["false_alarm_rate"] == 0.5
    assert total["llm_share"] == 0.6
    assert total["p95_latency_ms"] == 100.0
    assert found["PAYER-B"]["labeled_count"] == 3


def test_changed_windows_come_from_the_change_feed(spark):
    changes = spark.createDataFrame(
        [
            (datetime(2026, 3, 1, 10), "insert"),
            (datetime(2026, 3, 1, 23), "update_postimage"),
            (datetime(2026, 3, 2, 1), "update_preimage"),
            (None, "insert"),
        ],
        "prediction_event_time timestamp, _change_type string",
    )
    assert transforms.changed_windows(changes).count() == 1


def test_the_postgres_statement_updates_every_column_but_the_key():
    sql = transforms.postgres_upsert_sql()
    assert "ON CONFLICT (window_start, payer_id, risk_model_version)" in sql
    assert "recall = EXCLUDED.recall" in sql and "payer_id = EXCLUDED" not in sql
