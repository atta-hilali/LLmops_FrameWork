"""Injects known errors into clean claims (cahier 4.2).

Each injector changes the claim in place and returns an :class:`InjectedError`,
or returns ``None`` and leaves the claim untouched when the error is impossible
(for example, no line needs an authorization). ``duplicate`` is not here: it
needs an earlier claim, so the generator creates it.

Injectors run in the order of :data:`INJECTORS`. ``late_filing`` comes first
because it moves the dates that the authorization injectors depend on. Two
errors never touch the same line, so every error in the truth stays visible.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

from contracts import taxonomy
from simulators.claim_generator.codes import PROCEDURES, is_compatible
from simulators.claim_generator.visits import MAX_LINES, is_valid_patient_id

Claim = dict[str, Any]

FILING_DEADLINE_DAYS = 90
ERROR_TYPES = (
    "missing_auth",
    "expired_auth",
    "code_mismatch",
    "missing_attachment",
    "late_filing",
    "overcharge",
    "wrong_patient_id",
    "duplicate",
)


@dataclass(frozen=True)
class InjectedError:
    """One error that was put in a claim on purpose."""

    error_type: str
    line_ids: tuple[str, ...]
    detail: dict[str, Any]

    @property
    def category(self) -> str:
        """The denial category this error should lead to."""
        return taxonomy()["injected_errors"][self.error_type]

    def as_dict(self) -> dict[str, Any]:
        """Return the form stored in the truth record."""
        return {
            "error_type": self.error_type,
            "category": self.category,
            "line_ids": list(self.line_ids),
            "detail": self.detail,
        }


@dataclass
class Context:
    """What the injectors need to know besides the claim itself."""

    rng: random.Random
    filing_date: date
    auth_exempt: frozenset[str] = frozenset()  # procedures this payer accepts without one
    used_lines: set[str] = field(default_factory=set)

    def needs_auth(self, line: Claim) -> bool:
        """Return True when this payer wants an authorization for the line."""
        code = line["procedure_code"]
        return PROCEDURES[code].requires_auth and code not in self.auth_exempt


def _free_auth_lines(claim: Claim, context: Context) -> list[str]:
    """Lines needing an authorization; empty if another error already uses one."""
    ids = [line["line_id"] for line in claim["service_lines"] if context.needs_auth(line)]
    return [] if context.used_lines.intersection(ids) else ids


def late_filing(claim: Claim, context: Context) -> InjectedError | None:
    """Move the visit back so that the claim is sent after the 90-day deadline."""
    days_late = context.rng.randint(1, 60)
    old_date = date.fromisoformat(claim["date_of_service"])
    new_date = context.filing_date - timedelta(days=FILING_DEADLINE_DAYS + days_late)
    shift = new_date - old_date
    claim["date_of_service"] = new_date.isoformat()
    # Move the authorization too. Otherwise it would also become invalid, which
    # would be a second error missing from the truth.
    if claim.get("prior_auth"):
        for key in ("valid_from", "valid_until"):
            moved = date.fromisoformat(claim["prior_auth"][key]) + shift
            claim["prior_auth"][key] = moved.isoformat()
    return InjectedError(
        "late_filing",
        tuple(line["line_id"] for line in claim["service_lines"]),
        {"days_after_service": (context.filing_date - new_date).days},
    )


def missing_auth(claim: Claim, context: Context) -> InjectedError | None:
    """Remove the authorization."""
    ids = _free_auth_lines(claim, context)
    if not ids or not claim.get("prior_auth"):
        return None
    removed = claim["prior_auth"]["ref"]
    claim["prior_auth"] = None
    context.used_lines.update(ids)
    return InjectedError("missing_auth", tuple(ids), {"removed_ref": removed})


def expired_auth(claim: Claim, context: Context) -> InjectedError | None:
    """Make the authorization end before the visit."""
    ids = _free_auth_lines(claim, context)
    if not ids or not claim.get("prior_auth"):
        return None
    service_date = date.fromisoformat(claim["date_of_service"])
    valid_until = service_date - timedelta(days=context.rng.randint(1, 30))
    valid_from = valid_until - timedelta(days=context.rng.randint(14, 60))
    claim["prior_auth"]["valid_from"] = valid_from.isoformat()
    claim["prior_auth"]["valid_until"] = valid_until.isoformat()
    context.used_lines.update(ids)
    return InjectedError(
        "expired_auth", tuple(ids), {"days_expired": (service_date - valid_until).days}
    )


def missing_attachment(claim: Claim, context: Context) -> InjectedError | None:
    """Remove a required document. Every line that needs it is affected."""
    attached = claim.get("attachments") or []
    lines_by_document: dict[str, list[str]] = {}
    for line in claim["service_lines"]:
        document = PROCEDURES[line["procedure_code"]].attachment
        if document in attached:
            lines_by_document.setdefault(document, []).append(line["line_id"])
    choices = [
        document
        for document, ids in lines_by_document.items()
        if not context.used_lines.intersection(ids)
    ]
    if not choices:
        return None
    removed = context.rng.choice(choices)
    claim["attachments"] = [document for document in attached if document != removed]
    context.used_lines.update(lines_by_document[removed])
    return InjectedError(
        "missing_attachment", tuple(lines_by_document[removed]), {"removed": removed}
    )


def code_mismatch(claim: Claim, context: Context) -> InjectedError | None:
    """Bill a procedure that none of the diagnoses justifies.

    The new procedure never needs an authorization or a document, so that this
    is the only new error. It replaces a line of the same kind, or is added.
    """
    lines = claim["service_lines"]
    billed = {line["procedure_code"] for line in lines}
    wrong_codes = [
        code
        for code, procedure in PROCEDURES.items()
        if procedure.is_plain
        and code not in billed
        and not is_compatible(code, claim["diagnosis_codes"])
    ]
    if not wrong_codes:
        return None
    replaceable = [
        line
        for line in lines
        if PROCEDURES[line["procedure_code"]].is_plain
        and line["line_id"] not in context.used_lines
    ]
    wrong = PROCEDURES[context.rng.choice(wrong_codes)]
    if len(replaceable) > 1:
        # Keep at least one plain line, normally the visit itself.
        line = replaceable[-1]
        replaced = line["procedure_code"]
    elif len(lines) < MAX_LINES:
        line = {"line_id": f"L{len(lines) + 1}"}
        lines.append(line)
        replaced = None
    else:
        return None
    line.update(procedure_code=wrong.code, units=1, charge=wrong.fee)
    context.used_lines.add(line["line_id"])
    return InjectedError(
        "code_mismatch", (line["line_id"],), {"procedure": wrong.code, "replaced": replaced}
    )


def overcharge(claim: Claim, context: Context) -> InjectedError | None:
    """Charge more than the fee schedule allows."""
    free = [
        line for line in claim["service_lines"] if line["line_id"] not in context.used_lines
    ]
    if not free:
        return None
    line = context.rng.choice(free)
    allowed = PROCEDURES[line["procedure_code"]].fee * line["units"]
    line["charge"] = round(allowed * context.rng.uniform(1.3, 3.0), 2)
    context.used_lines.add(line["line_id"])
    return InjectedError(
        "overcharge", (line["line_id"],), {"charge": line["charge"], "allowed": allowed}
    )


def wrong_patient_id(claim: Claim, context: Context) -> InjectedError | None:
    """Change one digit of the patient ID, which makes its check digit wrong."""
    patient = claim["patient"]
    correct = patient["patient_id"]
    if not is_valid_patient_id(correct):
        return None
    position = context.rng.randrange(len("PT-"), len(correct))
    digit = context.rng.choice([d for d in "0123456789" if d != correct[position]])
    patient["patient_id"] = correct[:position] + digit + correct[position + 1 :]
    return InjectedError(
        "wrong_patient_id",
        tuple(line["line_id"] for line in claim["service_lines"]),
        {"correct_patient_id": correct},
    )


INJECTORS: dict[str, Callable[[Claim, Context], InjectedError | None]] = {
    "late_filing": late_filing,
    "missing_auth": missing_auth,
    "expired_auth": expired_auth,
    "missing_attachment": missing_attachment,
    "code_mismatch": code_mismatch,
    "overcharge": overcharge,
    "wrong_patient_id": wrong_patient_id,
}


def find_errors(
    claim: Claim, filing_date: date, auth_exempt: frozenset[str] = frozenset()
) -> set[str]:
    """Return every error type visible in a claim, except duplicates.

    This is written independently from the injectors. The tests use it to prove
    that clean claims are clean and that the truth lists every error. Scoring
    code must never import it.
    """
    found: set[str] = set()
    service_date = date.fromisoformat(claim["date_of_service"])
    auth = claim.get("prior_auth")
    attachments = claim.get("attachments") or []
    if (filing_date - service_date).days > FILING_DEADLINE_DAYS:
        found.add("late_filing")
    if not is_valid_patient_id(claim["patient"]["patient_id"]):
        found.add("wrong_patient_id")
    for line in claim["service_lines"]:
        procedure = PROCEDURES[line["procedure_code"]]
        if procedure.requires_auth and procedure.code not in auth_exempt:
            if not auth:
                found.add("missing_auth")
            elif not (
                date.fromisoformat(auth["valid_from"])
                <= service_date
                <= date.fromisoformat(auth["valid_until"])
            ):
                found.add("expired_auth")
        if procedure.attachment and procedure.attachment not in attachments:
            found.add("missing_attachment")
        if not is_compatible(procedure.code, claim["diagnosis_codes"]):
            found.add("code_mismatch")
        if line["charge"] > procedure.fee * line["units"] + 0.005:
            found.add("overcharge")
    return found
