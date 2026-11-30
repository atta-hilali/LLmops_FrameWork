"""SS1 refuses bad messages with a reason, and never loses or doubles a good one."""

import copy
import json

import cahier_examples as examples
import pytest
from helpers import KAFKA_SCHEMA, FileStream, kafka_frame, kafka_rows, run_stream
from pyspark.sql import functions as F

import contracts
from streaming.common.parsing import dead_letters, deduplicate, raw_messages
from streaming.common.tables import append_once, current_query_id
from streaming.ss1_ingest import job, transforms


def change(message, path, value):
    """Return a copy with one field changed, or removed when the value is ``...``."""
    result = copy.deepcopy(message)
    target = result
    for step in path[:-1]:
        target = target[step]
    if value is ...:
        del target[path[-1]]
    else:
        target[path[-1]] = value
    return result


def claim(claim_id="C-1", event_time="2026-03-02T10:15:00Z"):
    return {**examples.CLAIM, "claim_id": claim_id, "event_time": event_time}


BAD_CLAIMS = [
    (None, "empty_message"),
    (b"\xff\xfe{}", "invalid_utf8"),
    ("not json", "invalid_json"),
    ('{"claim_id": "C-1", "pay', "invalid_json"),
    (change(examples.CLAIM, ["service_lines"], "none"), "invalid_json"),
    (change(examples.CLAIM, ["patient", "age"], "old"), "invalid_json"),
    (change(examples.CLAIM, ["schema_version"], "99.0"), "unsupported_schema_version"),
    (change(examples.CLAIM, ["schema_version"], ...), "unsupported_schema_version"),
    (change(examples.CLAIM, ["claim_id"], ...), "missing_claim_id"),
    (change(examples.CLAIM, ["payer_id"], "  "), "missing_payer_id"),
    (change(examples.CLAIM, ["patient"], ...), "missing_patient_id"),
    (change(examples.CLAIM, ["event_time"], "yesterday"), "invalid_event_time"),
    (change(examples.CLAIM, ["event_time"], "2026-02-30T10:00:00Z"), "invalid_event_time"),
    (change(examples.CLAIM, ["event_time"], "9999-01-01T00:00:00Z"), "invalid_event_time"),
    (change(examples.CLAIM, ["date_of_service"], "2026-02-30"), "invalid_date_of_service"),
    (change(examples.CLAIM, ["date_of_service"], "27/02/2026"), "invalid_date_of_service"),
    (change(examples.CLAIM, ["patient", "age"], 130), "invalid_patient_age"),
    (change(examples.CLAIM, ["diagnosis_codes"], []), "invalid_diagnosis_codes"),
    (change(examples.CLAIM, ["diagnosis_codes"], [""]), "invalid_diagnosis_codes"),
    (change(examples.CLAIM, ["service_lines"], []), "invalid_service_lines"),
    (change(examples.CLAIM, ["service_lines", 0, "charge"], -1.0), "invalid_service_lines"),
    (change(examples.CLAIM, ["service_lines", 0, "charge"], "NaN"), "invalid_service_lines"),
    (change(examples.CLAIM, ["service_lines", 0, "charge"], ...), "invalid_service_lines"),
    (change(examples.CLAIM, ["service_lines", 0, "units"], 0), "invalid_service_lines"),
    (change(examples.CLAIM, ["service_lines", 1, "line_id"], "L1"), "repeated_line_id"),
    (change(examples.CLAIM, ["prior_auth", "valid_until"], "soon"), "invalid_prior_auth"),
    (change(examples.CLAIM, ["attachments"], [""]), "invalid_attachments"),
]

BAD_RESPONSES = [
    (change(examples.RESPONSE, ["response_id"], ...), "missing_response_id"),
    (change(examples.RESPONSE, ["event_time"], "2026-13-01T00:00:00Z"), "invalid_event_time"),
    (change(examples.RESPONSE, ["claim_status"], "MAYBE"), "invalid_claim_status"),
    (change(examples.RESPONSE, ["lines"], []), "invalid_lines"),
    (change(examples.RESPONSE, ["lines", 1, "carc"], ...), "invalid_lines"),
    (change(examples.RESPONSE, ["lines", 0, "status"], "LOST"), "invalid_lines"),
    (change(examples.RESPONSE, ["lines", 1, "line_id"], "L1"), "repeated_line_id"),
]


@pytest.mark.parametrize(
    ("check", "bad"),
    [(transforms.check_claims, BAD_CLAIMS), (transforms.check_responses, BAD_RESPONSES)],
    ids=["claims", "responses"],
)
def test_bad_messages_get_a_reason_and_never_stop_the_query(spark, check, bad):
    checked = check(raw_messages(kafka_frame(spark, [message for message, _ in bad])))
    rows = checked.select("offset", "reasons").orderBy("offset").collect()
    for row, (message, reason) in zip(rows, bad, strict=True):
        assert reason in row["reasons"], (message, row["reasons"])


def test_dead_letters_follow_the_contract_and_keep_the_message(spark):
    messages = [message for message, _ in BAD_CLAIMS]
    raw = raw_messages(kafka_frame(spark, [*messages, claim()], topic="claims.submitted"))
    rows = dead_letters(transforms.check_claims(raw)).collect()
    assert len(rows) == len(messages)  # the good claim is not one of them
    bodies = [json.loads(row["value"]) for row in rows]
    for body in bodies:
        assert contracts.validation_errors("dlq", body) == []
    by_offset = {body["source_offset"]: body for body in bodies}
    assert by_offset[2]["raw_value"] == "not json"


def test_cahier_claim_becomes_the_right_silver_rows(spark):
    checked = transforms.check_claims(raw_messages(kafka_frame(spark, [examples.CLAIM])))
    claims = transforms.silver_claims(checked)
    row = claims.first()
    assert (row["claim_id"], row["line_count"], row["total_charge"]) == ("C-000123", 2, 1020.0)
    assert str(row["event_time"]) == "2026-03-02 10:15:00"
    assert str(row["prior_auth_valid_until"]) == "2026-02-25"
    assert json.loads(row["claim_json"]) == examples.CLAIM
    lines = transforms.silver_service_lines(claims).orderBy("line_id").collect()
    assert [(x["line_id"], x["procedure_code"], x["charge"]) for x in lines] == [
        ("L1", "99213", 120.0),
        ("L2", "72148", 900.0),
    ]


def test_optional_fields_may_be_missing_or_null(spark):
    optional = ("prior_auth", "attachments", "clinical_note")
    missing = {key: value for key, value in examples.CLAIM.items() if key not in optional}
    messages = [missing, {**missing, **dict.fromkeys(optional)}, {**missing, "new_field": 1}]
    checked = transforms.check_claims(raw_messages(kafka_frame(spark, messages)))
    rows = transforms.silver_claims(checked).collect()
    assert len(rows) == 3
    assert all(row["attachments"] == [] and row["prior_auth_ref"] is None for row in rows)


def test_cahier_response_becomes_one_row_for_each_line(spark):
    checked = transforms.check_responses(raw_messages(kafka_frame(spark, [examples.RESPONSE])))
    rows = (
        transforms.silver_responses(transforms.response_messages(checked))
        .orderBy("line_id")
        .collect()
    )
    assert [(r["line_id"], r["line_status"], r["carc"]) for r in rows] == [
        ("L1", "PAID", None),
        ("L2", "DENIED", "197"),
    ]


def test_silver_columns_match_the_contract(spark):
    claims = transforms.silver_claims(
        transforms.check_claims(raw_messages(kafka_frame(spark, [examples.CLAIM])))
    )
    responses = transforms.silver_responses(
        transforms.response_messages(
            transforms.check_responses(raw_messages(kafka_frame(spark, [examples.RESPONSE])))
        )
    )
    for name, frame in {
        "silver.claims": claims,
        "silver.service_lines": transforms.silver_service_lines(claims),
        "silver.responses": responses,
    }.items():
        assert frame.columns == list(contracts.tables()[name]["columns"]), name


def claims_query(source):
    checked = transforms.check_claims(raw_messages(source.read()))
    return deduplicate(transforms.silver_claims(checked), "claim_id", "1 day")


def test_duplicates_are_removed_and_late_claims_are_counted(spark, lake, tmp_path):
    source = FileStream(spark, tmp_path / "kafka", KAFKA_SCHEMA)
    source.add(kafka_rows([claim("C-1"), claim("C-1"), claim("C-2")]))
    source.add(kafka_rows([claim("C-1"), claim("C-3", "2026-03-06T00:00:00Z")], first_offset=3))
    # C-3 moves the watermark to 2026-03-05. Spark drops late rows using the
    # watermark of the previous batch, so one more batch must come first.
    source.add(kafka_rows([claim("C-4", "2026-03-06T01:00:00Z")], first_offset=5))
    source.add(kafka_rows([claim("C-LATE", "2026-03-03T00:00:00Z")], first_offset=6))
    progress = run_stream(claims_query(source), tmp_path / "checkpoint", job.write_claims)

    found = sorted(row["claim_id"] for row in lake("silver.claims").collect())
    assert found == ["C-1", "C-2", "C-3", "C-4"]
    assert lake("silver.service_lines").count() == 8
    dropped = sum(
        operator["numRowsDroppedByWatermark"]
        for report in progress
        for operator in json.loads(report.json if hasattr(report, "json") else json.dumps(report))[
            "stateOperators"
        ]
    )
    assert dropped == 1


def test_duplicate_is_still_found_after_a_restart(spark, lake, tmp_path):
    source = FileStream(spark, tmp_path / "kafka", KAFKA_SCHEMA)
    source.add(kafka_rows([claim("C-1")]))
    run_stream(claims_query(source), tmp_path / "checkpoint", job.write_claims)
    source.add(kafka_rows([claim("C-1"), claim("C-2")], first_offset=1))
    run_stream(claims_query(source), tmp_path / "checkpoint", job.write_claims)
    assert sorted(r["claim_id"] for r in lake("silver.claims").collect()) == ["C-1", "C-2"]


def test_crash_between_two_tables_loses_and_doubles_nothing(spark, lake, tmp_path, monkeypatch):
    source = FileStream(spark, tmp_path / "kafka", KAFKA_SCHEMA)
    source.add(kafka_rows([claim("C-1"), claim("C-2")]))
    real_append = job.append_once

    def crash_on_lines(df, table, query_id, batch_id):
        if table == "silver.service_lines":
            raise RuntimeError("simulated crash")
        real_append(df, table, query_id, batch_id)

    with monkeypatch.context() as patch:
        patch.setattr(job, "append_once", crash_on_lines)
        with pytest.raises(Exception, match="simulated crash"):
            run_stream(claims_query(source), tmp_path / "checkpoint", job.write_claims)
    assert lake("silver.claims").count() == 2  # saved before the crash
    assert lake("silver.service_lines").count() == 0

    run_stream(claims_query(source), tmp_path / "checkpoint", job.write_claims)
    assert lake("silver.service_lines").count() == 4
    assert lake("silver.claims").count() == 2


def test_new_checkpoint_does_not_make_delta_skip_new_data(spark, lake, tmp_path):
    """Batch numbers restart at 0, which must not look like an old batch."""

    def write(batch, batch_id):
        append_once(batch, "silver.claims", current_query_id(batch), batch_id)

    for number in (1, 2):
        source = FileStream(spark, tmp_path / f"kafka{number}", KAFKA_SCHEMA)
        source.add(kafka_rows([claim(f"C-{number}")]))
        run_stream(claims_query(source), tmp_path / f"checkpoint{number}", write)
    assert sorted(r["claim_id"] for r in lake("silver.claims").collect()) == ["C-1", "C-2"]


def test_bronze_keeps_every_message_exactly_as_it_arrived(spark, lake, tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(
        job, "write_topic", lambda df, topic, config: sent.append((topic, df.count()))
    )
    messages = [claim(), "not json", b"\xff\xfe", None]
    source = FileStream(spark, tmp_path / "kafka", KAFKA_SCHEMA)
    source.add(kafka_rows(messages, topic="claims.submitted"))
    write = job.write_bronze("bronze.claims_raw", "claims.submitted", transforms.check_claims, {})
    run_stream(raw_messages(source.read()), tmp_path / "checkpoint", write)

    rows = lake("bronze.claims_raw").orderBy(F.col("offset")).collect()
    assert [row["value"] and bytes(row["value"]) for row in rows] == [
        json.dumps(claim()).encode(),
        b"not json",
        b"\xff\xfe",
        None,
    ]
    assert ("claims.submitted.dlq", 3) in sent
