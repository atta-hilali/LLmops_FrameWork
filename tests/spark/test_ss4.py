"""SS4 joins each prediction with the payer's answer, in any order, without touching feedback."""

from datetime import datetime

import pytest
from lake_data import (
    claim,
    prediction,
    response,
    save_claims,
    save_predictions,
    save_responses,
    table_rows,
)

from streaming.common.config import load_config
from streaming.common.tables import table_uri
from streaming.ss4_outcome_join import job

CONFIG = load_config("streaming.ss4_outcome_join")


def label(lake, claim_id="C-1"):
    rows = lake("gold.labeled_predictions").where(f"claim_id = '{claim_id}'").collect()
    assert len(rows) == 1
    return rows[0]


def run(spark, *claim_ids):
    job.label_claims(spark, spark.createDataFrame([(c,) for c in claim_ids], "claim_id string"),
                     CONFIG)  # fmt: skip


@pytest.fixture
def scored(spark, lake):
    save_claims(spark, claim("C-1", "2026-03-01T10:00:00Z", procedures=("99213", "72148")))
    save_predictions(spark, prediction("C-1", datetime(2026, 3, 1, 10)))


def test_a_denied_line_gives_a_denied_outcome_with_its_category(spark, scored, lake):
    save_responses(spark, response("C-1", "2026-03-06T00:00:00Z", {"L1": "PAID", "L2": "DENIED"}))
    run(spark, "C-1")
    row = label(lake)
    assert (row["outcome"], row["outcome_category"], row["outcome_carc"]) == (
        "denied", "prior_authorization", "197"
    )  # fmt: skip
    assert row["risk_score"] == 0.8 and row["prediction_event_time"] is not None
    assert row["response_event_time"] is not None and row["labeled_at"] is not None


def test_a_reduced_line_is_paid(spark, scored, lake):
    save_responses(spark, response("C-1", "2026-03-06T00:00:00Z", {"L1": "PAID", "L2": "REDUCED"}))
    run(spark, "C-1")
    assert (label(lake)["outcome"], label(lake)["outcome_category"]) == ("paid", None)


def test_the_prediction_waits_for_its_answer_and_a_second_run_changes_nothing(
    spark, scored, lake
):
    run(spark, "C-1")
    assert label(lake)["outcome"] is None
    save_responses(spark, response("C-1", "2026-03-06T00:00:00Z", {"L1": "DENIED", "L2": "PAID"}))
    run(spark, "C-1")
    run(spark, "C-1")
    assert label(lake)["outcome"] == "denied"


def test_feedback_saved_first_is_kept(spark, scored, lake):
    feedback = table_rows(spark, "gold.labeled_predictions", [{
        "prediction_id": "P-C-1", "claim_id": "C-1", "feedback_id": "F-1",
        "feedback_decision": "rejected", "feedback_reviewer_id": "SIM",
    }])  # fmt: skip
    feedback.write.format("delta").mode("append").save(table_uri("gold.labeled_predictions"))
    save_responses(spark, response("C-1", "2026-03-06T00:00:00Z", {"L1": "PAID", "L2": "PAID"}))
    run(spark, "C-1")
    row = label(lake)
    assert (row["outcome"], row["feedback_id"], row["feedback_decision"]) == (
        "paid", "F-1", "rejected"
    )  # fmt: skip
    assert row["risk_level"] == "high"


def test_no_answer_after_30_days_gives_no_response_and_a_late_answer_replaces_it(
    spark, scored, lake
):
    run(spark, "C-1")
    save_claims(spark, claim("C-2", "2026-04-05T10:00:00Z"))  # 35 simulated days later
    job.mark_no_response(spark, CONFIG)
    assert label(lake)["outcome"] == "no_response"
    save_responses(spark, response("C-1", "2026-04-06T00:00:00Z", {"L1": "DENIED", "L2": "PAID"}))
    run(spark, "C-1")
    assert label(lake)["outcome"] == "denied"
