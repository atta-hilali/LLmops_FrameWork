"""Fills the silver tables of a test lake, the way SS1 and SS3 would."""

import copy
from datetime import datetime

import cahier_examples as examples
from helpers import kafka_frame

import contracts
from streaming.common.parsing import raw_messages
from streaming.common.tables import table_uri
from streaming.ss1_ingest import transforms as ss1


def append(df, table):
    df.coalesce(1).write.format("delta").mode("append").save(table_uri(table))


def claim(claim_id, when, payer="PAYER-B", provider="PRV-07", patient="PT-5521",
          procedures=("72148",)):  # fmt: skip
    """A claim message sent at ``when`` (ISO text), with one line per procedure."""
    message = copy.deepcopy(examples.CLAIM)
    message.update(claim_id=claim_id, event_time=when, payer_id=payer, provider_id=provider)
    message["patient"]["patient_id"] = patient
    message["service_lines"] = [
        {"line_id": f"L{n}", "procedure_code": code, "units": 1, "charge": 100.0}
        for n, code in enumerate(procedures, start=1)
    ]
    return message


def response(claim_id, when, statuses):
    """An answer released at ``when``: statuses maps line_id to PAID, DENIED or REDUCED."""
    lines = []
    for line_id, status in statuses.items():
        line = {"line_id": line_id, "status": status, "paid": 0.0 if status == "DENIED" else 50.0}
        if status != "PAID":
            line.update(group_code="CO", carc="197" if status == "DENIED" else "45")
        lines.append(line)
    return {**examples.RESPONSE, "response_id": f"R-{claim_id}", "claim_id": claim_id,
            "event_time": when, "claim_status": "DENIED", "lines": lines}  # fmt: skip


def save_claims(spark, *claims):
    rows = ss1.silver_claims(ss1.check_claims(raw_messages(kafka_frame(spark, list(claims)))))
    append(rows, "silver.claims")
    append(ss1.silver_service_lines(rows), "silver.service_lines")


def save_responses(spark, *responses):
    checked = ss1.check_responses(raw_messages(kafka_frame(spark, list(responses))))
    append(ss1.silver_responses(ss1.response_messages(checked)), "silver.responses")


def table_rows(spark, table, rows):
    """Build rows of a contract table from dictionaries; missing columns are null."""
    columns = contracts.tables()[table]["columns"]
    schema = ", ".join(f"`{name}` {kind}" for name, kind in columns.items())
    return spark.createDataFrame([tuple(row.get(c) for c in columns) for row in rows], schema)


def prediction(claim_id, when, score=0.8, payer="PAYER-B", version="shield-risk:1"):
    """A silver.predictions row for a claim scored at ``when`` (datetime)."""
    level = "high" if score >= 0.5 else "low"
    return {
        "prediction_id": f"P-{claim_id}", "claim_id": claim_id, "event_time": when,
        "payer_id": payer, "provider_id": "PRV-07", "risk_score": score, "risk_level": level,
        "issues": [], "evidence_status": "incomplete", "abstained": False,
        "explained_by": "none", "served_by": "champion", "risk_model_version": version,
        "features_version": "f-1.0", "taxonomy_version": "1.0", "risk_latency_ms": 10,
        "llm_latency_ms": 90, "scored_at": datetime(2026, 12, 1), "query_id": "q", "batch_id": 0,
    }  # fmt: skip


def save_predictions(spark, *rows):
    append(table_rows(spark, "silver.predictions", rows), "silver.predictions")
