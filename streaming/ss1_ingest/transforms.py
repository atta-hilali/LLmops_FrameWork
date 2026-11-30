"""SS1 logic: parse and check claims and payer responses, then build the silver rows."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from streaming.common.parsing import (
    good_messages,
    has_blank_item,
    has_repeated_item,
    is_bad_amount,
    is_bad_time,
    is_blank,
    to_date,
    to_timestamp,
    with_message,
    with_reasons,
)


def _struct(**fields) -> StructType:
    return StructType([StructField(name, kind) for name, kind in fields.items()])


_TEXT = StringType()

# Dates are read as text and converted later, so a bad date gets its own reason.
CLAIM_SCHEMA = _struct(
    schema_version=_TEXT,
    claim_id=_TEXT,
    event_time=_TEXT,
    provider_id=_TEXT,
    payer_id=_TEXT,
    patient=_struct(patient_id=_TEXT, age=IntegerType(), plan_type=_TEXT),
    date_of_service=_TEXT,
    diagnosis_codes=ArrayType(_TEXT),
    service_lines=ArrayType(
        _struct(line_id=_TEXT, procedure_code=_TEXT, units=IntegerType(), charge=DoubleType())
    ),
    prior_auth=_struct(ref=_TEXT, valid_from=_TEXT, valid_until=_TEXT),
    attachments=ArrayType(_TEXT),
    clinical_note=_TEXT,
)

RESPONSE_SCHEMA = _struct(
    schema_version=_TEXT,
    response_id=_TEXT,
    claim_id=_TEXT,
    event_time=_TEXT,
    claim_status=_TEXT,
    lines=ArrayType(
        _struct(
            line_id=_TEXT,
            status=_TEXT,
            paid=DoubleType(),
            group_code=_TEXT,
            carc=_TEXT,
            rarc=_TEXT,
            message=_TEXT,
        )
    ),
)


def _is_empty(column: Column) -> Column:
    return column.isNull() | (F.size(column) == 0)


def _bad_claim_line(line: Column) -> Column:
    return F.coalesce(
        is_blank(line["line_id"])
        | is_blank(line["procedure_code"])
        | line["units"].isNull()
        | (line["units"] < 1)
        | is_bad_amount(line["charge"]),
        F.lit(True),
    )


def _bad_response_line(line: Column) -> Column:
    denied_without_code = (line["status"] == "DENIED") & (
        is_blank(line["group_code"]) | is_blank(line["carc"])
    )
    return F.coalesce(
        is_blank(line["line_id"])
        | ~line["status"].isin("PAID", "DENIED", "REDUCED")
        | is_bad_amount(line["paid"])
        | denied_without_code,
        F.lit(True),
    )


def check_claims(raw: DataFrame) -> DataFrame:
    """Parse claims and add the reasons to refuse them."""
    msg = F.col("msg")
    age, lines, auth = msg["patient"]["age"], msg["service_lines"], msg["prior_auth"]
    texts = {
        "claim_id": msg["claim_id"],
        "provider_id": msg["provider_id"],
        "payer_id": msg["payer_id"],
        "patient_id": msg["patient"]["patient_id"],
        "plan_type": msg["patient"]["plan_type"],
    }
    checks = {f"missing_{name}": is_blank(column) for name, column in texts.items()}
    checks |= {
        "invalid_event_time": is_bad_time(msg["event_time"]),
        "invalid_date_of_service": to_date(msg["date_of_service"]).isNull(),
        "invalid_patient_age": age.isNull() | (age < 0) | (age > 120),
        "invalid_diagnosis_codes": _is_empty(msg["diagnosis_codes"])
        | has_blank_item(msg["diagnosis_codes"]),
        "invalid_service_lines": _is_empty(lines) | F.exists(lines, _bad_claim_line),
        "repeated_line_id": F.coalesce(has_repeated_item(lines["line_id"]), F.lit(False)),
        "invalid_prior_auth": auth.isNotNull()
        & (
            is_blank(auth["ref"])
            | to_date(auth["valid_from"]).isNull()
            | to_date(auth["valid_until"]).isNull()
        ),
        "invalid_attachments": has_blank_item(msg["attachments"]),
    }
    return with_reasons(with_message(raw, CLAIM_SCHEMA), checks)


def check_responses(raw: DataFrame) -> DataFrame:
    """Parse payer responses and add the reasons to refuse them."""
    msg = F.col("msg")
    lines = msg["lines"]
    checks = {
        "missing_response_id": is_blank(msg["response_id"]),
        "missing_claim_id": is_blank(msg["claim_id"]),
        "invalid_event_time": is_bad_time(msg["event_time"]),
        "invalid_claim_status": ~msg["claim_status"].isin("PAID", "DENIED", "PARTIAL"),
        "invalid_lines": _is_empty(lines) | F.exists(lines, _bad_response_line),
        "repeated_line_id": F.coalesce(has_repeated_item(lines["line_id"]), F.lit(False)),
    }
    return with_reasons(with_message(raw, RESPONSE_SCHEMA), checks)


def silver_claims(checked: DataFrame) -> DataFrame:
    """Build one silver.claims row for each good claim."""
    msg = F.col("msg")
    total = F.aggregate(
        msg["service_lines"], F.lit(0.0), lambda total, line: total + line["charge"]
    )
    return good_messages(checked).select(
        msg["claim_id"].alias("claim_id"),
        msg["schema_version"].alias("schema_version"),
        to_timestamp(msg["event_time"]).alias("event_time"),
        msg["provider_id"].alias("provider_id"),
        msg["payer_id"].alias("payer_id"),
        msg["patient"]["patient_id"].alias("patient_id"),
        msg["patient"]["age"].alias("patient_age"),
        msg["patient"]["plan_type"].alias("plan_type"),
        to_date(msg["date_of_service"]).alias("date_of_service"),
        msg["diagnosis_codes"].alias("diagnosis_codes"),
        msg["service_lines"].alias("service_lines"),
        F.size(msg["service_lines"]).alias("line_count"),
        F.round(total, 2).alias("total_charge"),
        msg["prior_auth"]["ref"].alias("prior_auth_ref"),
        to_date(msg["prior_auth"]["valid_from"]).alias("prior_auth_valid_from"),
        to_date(msg["prior_auth"]["valid_until"]).alias("prior_auth_valid_until"),
        F.coalesce(msg["attachments"], F.array().cast("array<string>")).alias("attachments"),
        msg["clinical_note"].alias("clinical_note"),
        F.col("text").alias("claim_json"),
        "kafka_timestamp",
        "ingest_time",
    )


def silver_service_lines(claims: DataFrame) -> DataFrame:
    """Build one silver.service_lines row for each line of a claim."""
    return claims.withColumn("line", F.explode("service_lines")).select(
        "claim_id",
        F.col("line.line_id").alias("line_id"),
        "event_time",
        "provider_id",
        "payer_id",
        "date_of_service",
        F.col("line.procedure_code").alias("procedure_code"),
        F.col("line.units").alias("units"),
        F.col("line.charge").alias("charge"),
        "ingest_time",
    )


def response_messages(checked: DataFrame) -> DataFrame:
    """Keep one row for each good response, so it can be deduplicated."""
    msg = F.col("msg")
    return good_messages(checked).select(
        msg["response_id"].alias("response_id"),
        msg["claim_id"].alias("claim_id"),
        to_timestamp(msg["event_time"]).alias("event_time"),
        msg["claim_status"].alias("claim_status"),
        msg["lines"].alias("lines"),
        "kafka_timestamp",
        "ingest_time",
    )


def silver_responses(responses: DataFrame) -> DataFrame:
    """Build one silver.responses row for each line of a response."""
    return responses.withColumn("line", F.explode("lines")).select(
        "response_id",
        "claim_id",
        "event_time",
        "claim_status",
        F.col("line.line_id").alias("line_id"),
        F.col("line.status").alias("line_status"),
        F.col("line.paid").alias("paid"),
        F.col("line.group_code").alias("group_code"),
        F.col("line.carc").alias("carc"),
        F.col("line.rarc").alias("rarc"),
        F.col("line.message").alias("message"),
        "kafka_timestamp",
        "ingest_time",
    )
