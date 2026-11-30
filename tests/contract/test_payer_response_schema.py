"""Contract tests for contracts/payer_response.schema.json (spec 3.4).

One valid example (the spec example, verbatim) and three invalid ones.
"""

import copy
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker

pytestmark = pytest.mark.contract

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = json.loads((ROOT / "contracts/payer_response.schema.json").read_text())
VALIDATOR = Draft202012Validator(SCHEMA, format_checker=FormatChecker())

VALID = {
    "schema_version": "1.0",
    "response_id": "R-000981",
    "claim_id": "C-000123",
    "event_time": "2026-03-09T08:00:00Z",
    "claim_status": "PARTIAL",
    "lines": [
        {"line_id": "L1", "status": "PAID", "paid": 120.0},
        {
            "line_id": "L2",
            "status": "DENIED",
            "paid": 0.0,
            "group_code": "CO",
            "carc": "197",
            "rarc": "N54",
            "message": "Precertification/authorization absent.",
        },
    ],
}


def _mutate(fn):
    msg = copy.deepcopy(VALID)
    fn(msg)
    return msg


def test_schema_is_valid_draft_2020_12():
    Draft202012Validator.check_schema(SCHEMA)


def test_spec_example_is_valid():
    VALIDATOR.validate(VALID)


@pytest.mark.parametrize(
    "case, message",
    [
        ("missing claim_id", _mutate(lambda m: m.pop("claim_id"))),
        ("unknown line status", _mutate(lambda m: m["lines"][0].update(status="APPROVED"))),
        ("denied line without CARC", _mutate(lambda m: m["lines"][1].pop("carc"))),
    ],
)
def test_invalid_examples_are_rejected(case, message):
    assert list(VALIDATOR.iter_errors(message)), f"expected rejection: {case}"
