"""SS5 keeps the latest decision, whatever order the messages arrive in."""

import itertools

import cahier_examples as examples
import pytest
from helpers import kafka_frame
from pyspark.sql import Row

import contracts
from streaming.common.parsing import raw_messages
from streaming.common.tables import retry_on_conflict, table_uri
from streaming.ss5_feedback import job, transforms


def feedback(feedback_id, minute, decision="accepted", prediction_id="P-1", **changes):
    return {
        **examples.FEEDBACK,
        "feedback_id": feedback_id,
        "prediction_id": prediction_id,
        "event_time": f"2026-03-02T10:{minute:02d}:00Z",
        "decision": decision,
        **changes,
    }


def save(spark, *messages, first_offset=0):
    raw = raw_messages(kafka_frame(spark, list(messages), first_offset=first_offset))
    job.save_feedback(transforms.check_feedback(raw))


def label(lake, prediction_id="P-1"):
    rows = lake("gold.labeled_predictions").where(f"prediction_id = '{prediction_id}'").collect()
    assert len(rows) == 1
    return rows[0]


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"decision": "maybe"}, "invalid_decision"),
        ({"decision": None}, "invalid_decision"),
        ({"corrected_category": "fraud"}, "invalid_corrected_category"),
        ({"prediction_id": ""}, "missing_prediction_id"),
        ({"event_time": "2026-02-30T10:00:00Z"}, "invalid_event_time"),
        ({"schema_version": "2.0"}, "unsupported_schema_version"),
    ],
)
def test_bad_feedback_gets_a_reason(spark, changes, reason):
    raw = raw_messages(kafka_frame(spark, [{**examples.FEEDBACK, **changes}]))
    assert reason in transforms.check_feedback(raw).first()["reasons"]


def test_feedback_without_a_correction_is_accepted(spark):
    message = {**examples.FEEDBACK, "corrected_category": None, "comment": None}
    raw = raw_messages(kafka_frame(spark, [message]))
    assert transforms.check_feedback(raw).first()["reasons"] == []


def test_silver_columns_match_the_contract(spark):
    raw = raw_messages(kafka_frame(spark, [examples.FEEDBACK]))
    silver = transforms.silver_feedback(transforms.check_feedback(raw))
    assert silver.columns == list(contracts.tables()["silver.feedback"]["columns"])


def test_feedback_arriving_before_the_payer_answer_creates_the_row(spark, lake):
    save(spark, examples.FEEDBACK)
    row = label(lake, examples.FEEDBACK["prediction_id"])
    assert row["claim_id"] == examples.FEEDBACK["claim_id"]
    assert row["feedback_decision"] == "edited"
    assert row["feedback_category"] == "prior_authorization"
    assert row["outcome"] is None


@pytest.mark.parametrize("order", list(itertools.permutations([1, 2, 3])))
def test_latest_decision_wins_in_any_arrival_order(spark, lake, order):
    decisions = {1: "accepted", 2: "edited", 3: "rejected"}
    for offset, minute in enumerate(order):
        message = feedback(f"F-{minute}", minute, decisions[minute])
        save(spark, message, first_offset=offset)
    assert label(lake)["feedback_decision"] == "rejected"
    assert lake("silver.feedback").count() == 3


def test_latest_decision_wins_inside_one_batch(spark, lake):
    save(spark, feedback("F-2", 9, "rejected"), feedback("F-1", 3, "accepted"))
    assert label(lake)["feedback_decision"] == "rejected"


def test_same_time_is_decided_by_the_feedback_id(spark, lake):
    save(spark, feedback("F-2", 5, "rejected"))
    save(spark, feedback("F-1", 5, "accepted"), first_offset=1)
    assert label(lake)["feedback_id"] == "F-2"


def test_clicking_twice_creates_one_record(spark, lake):
    message = feedback("F-1", 5)
    save(spark, message, message)
    save(spark, message, first_offset=2)
    assert lake("silver.feedback").count() == 1
    # A changed copy with the same ID must not change gold either.
    save(spark, feedback("F-1", 30, "rejected"), first_offset=3)
    assert label(lake)["feedback_decision"] == "accepted"


def test_columns_owned_by_ss4_are_not_changed(spark, lake):
    columns = contracts.tables()["gold.labeled_predictions"]["columns"]
    schema = ", ".join(f"{name} {kind}" for name, kind in columns.items())
    values = dict.fromkeys(columns)
    values |= {"prediction_id": "P-1", "claim_id": "C-9", "outcome": "denied", "risk_score": 0.9}
    spark.createDataFrame([Row(**values)], schema).write.format("delta").mode("append").save(
        table_uri("gold.labeled_predictions")
    )
    save(spark, feedback("F-1", 5, "edited"))
    row = label(lake)
    assert (row["outcome"], row["risk_score"], row["claim_id"]) == ("denied", 0.9, "C-9")
    assert row["feedback_decision"] == "edited"


def test_crash_between_silver_and_gold_is_repaired_by_the_retry(spark, lake, monkeypatch):
    message = feedback("F-1", 5, "rejected")

    def crash(write):
        raise RuntimeError("simulated crash")

    with monkeypatch.context() as patch:
        patch.setattr(job, "retry_on_conflict", crash)
        with pytest.raises(RuntimeError, match="simulated crash"):
            save(spark, message)
    assert lake("silver.feedback").count() == 1
    assert lake("gold.labeled_predictions").count() == 0

    save(spark, message)
    assert lake("silver.feedback").count() == 1
    assert label(lake)["feedback_decision"] == "rejected"


def test_only_delta_conflicts_are_retried():
    calls = []

    def write(error, failures):
        def attempt():
            calls.append(1)
            if len(calls) <= failures:
                raise RuntimeError(error)

        return attempt

    retry_on_conflict(write("[DELTA_CONCURRENT_APPEND] conflict", 2), sleep=lambda _: None)
    assert len(calls) == 3
    calls.clear()
    with pytest.raises(RuntimeError, match="disk"):
        retry_on_conflict(write("disk is full", 1), sleep=lambda _: None)
    assert len(calls) == 1
    calls.clear()
    with pytest.raises(RuntimeError, match="DELTA_CONCURRENT"):
        retry_on_conflict(write("DELTA_CONCURRENT_APPEND", 99), sleep=lambda _: None)
    assert len(calls) == 6
