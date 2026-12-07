"""The 8 agreed payer.responses cases, checked against the shared contract.

The shared contract is ``contracts/schemas/response.schema.json`` (from atta). Each case
says whether that schema accepts or refuses the message, so both branches behave the same.
"""

import copy

import cahier_examples as examples
import pytest

import contracts

pytestmark = pytest.mark.contract


def _response(**changes):
    message = copy.deepcopy(examples.RESPONSE)
    message.update(changes)
    return message


def _with_line(line):
    message = copy.deepcopy(examples.RESPONSE)
    message["lines"] = [line]
    return message


DENIED_LINE = {"line_id": "L1", "status": "DENIED", "paid": 0.0, "group_code": "CO", "carc": "197"}

CASES = [
    # (case id, message, accepted?)
    ("cahier_example", examples.RESPONSE, True),
    ("claim_status_maybe", _response(claim_status="MAYBE"), False),
    ("event_time_not_utc", _response(event_time="2026-03-09T10:00:00+02:00"), False),
    ("unknown_optional_field", _response(payer_batch="B-7"), True),
    (
        "paid_line_carc_null",
        _with_line({"line_id": "L1", "status": "PAID", "paid": 120.0, "carc": None}),
        True,
    ),
    ("denied_line_paid_zero", _with_line(DENIED_LINE), True),
    ("response_id_short", _response(response_id="R-12"), True),
    # The shared contract has no group_code list (decision 1 = atta's schema), so any
    # non-empty code passes. If a list is added there, this case must become False.
    ("group_code_not_in_list", _with_line({**DENIED_LINE, "group_code": "XX"}), True),
]


@pytest.mark.parametrize(("case", "message", "accepted"), CASES, ids=[c[0] for c in CASES])
def test_response_contract_case(case, message, accepted):
    errors = contracts.validation_errors("response", message)
    if accepted:
        assert errors == [], f"{case} should be accepted: {errors}"
    else:
        assert errors, f"{case} should be refused"
