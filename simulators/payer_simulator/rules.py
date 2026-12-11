"""Payer rules: loaded from rules/<payer>.yaml, switched on and off by date and scenario.

A rule decides about one claim line (or the whole claim) and returns a
:class:`Finding` when the line must be denied or reduced. Rules read the reference
data of the claim generator (``codes.py``, the patient ID check digit), so at the
start they agree exactly with what the generator considers an error.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import yaml

from simulators.claim_generator.codes import PROCEDURES, is_compatible
from simulators.claim_generator.visits import is_valid_patient_id

Claim = dict[str, Any]
Line = dict[str, Any]

# Order in which rules are checked. The first rule that fires decides a line.
# Claim-level rules come first: a claim that cannot be accepted at all is denied
# on every line, whatever else is wrong with it.
RULE_ORDER = (
    "patient_eligibility",
    "filing_deadline",
    "duplicate_detection",
    "coverage_by_plan_type",
    "authorization_required",
    "attachment_required",
    "coding_consistency",
    "fee_schedule_cap",
)
CLAIM_LEVEL = frozenset({"patient_eligibility", "filing_deadline", "duplicate_detection"})


@dataclass(frozen=True)
class Rule:
    """One payer rule, active on dates in [effective_from, effective_until)."""

    id: str
    type: str
    effective_from: date
    effective_until: date | None
    params: dict[str, Any]
    scenario: str | None = None  # the scenario that created this version, if any

    def active_on(self, day: date) -> bool:
        """Return True when the rule applies to a claim with this rule date."""
        return self.effective_from <= day and (
            self.effective_until is None or day < self.effective_until
        )


@dataclass(frozen=True)
class Finding:
    """A rule fired on a line: the line is denied, or reduced to ``paid``."""

    rule: Rule
    paid: float = 0.0
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Payer:
    """A payer: its rules and its answer delay."""

    payer_id: str
    delay_days: tuple[float, float]
    rules: tuple[Rule, ...]

    def active_rules(self, day: date) -> list[Rule]:
        """Rules in force on ``day``, in checking order."""
        active = [rule for rule in self.rules if rule.active_on(day)]
        return sorted(active, key=lambda rule: RULE_ORDER.index(rule.type))


# --- loading ---------------------------------------------------------------------------


def _to_date(value: Any) -> date | None:
    if value is None or isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def load_payer(path: Path, min_delay: float, max_delay: float) -> Payer:
    """Read one rules file and check it."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    low, high = (float(d) for d in raw["answer_delay_days"])
    if not min_delay <= low <= high <= max_delay:
        raise ValueError(
            f"{path.name}: answer_delay_days {low}-{high} is outside {min_delay}-{max_delay}"
        )
    rules = []
    for entry in raw["rules"]:
        if entry["type"] not in RULE_ORDER:
            raise ValueError(f"{path.name}: unknown rule type {entry['type']!r}")
        rules.append(
            Rule(
                id=entry["id"],
                type=entry["type"],
                effective_from=_to_date(entry["effective_from"]),
                effective_until=_to_date(entry.get("effective_until")),
                params=dict(entry.get("params") or {}),
            )
        )
    ids = [rule.id for rule in rules]
    if len(ids) != len(set(ids)):
        raise ValueError(f"{path.name}: rule ids must be unique")
    return Payer(raw["payer_id"], (low, high), tuple(rules))


def load_payers(rules_dir: Path, min_delay: float, max_delay: float) -> dict[str, Payer]:
    """Read every ``rules/<payer>.yaml`` file."""
    payers = [load_payer(p, min_delay, max_delay) for p in sorted(rules_dir.glob("*.yaml"))]
    return {payer.payer_id: payer for payer in payers}


# --- scenarios -------------------------------------------------------------------------


@dataclass(frozen=True)
class Scenario:
    """A scenario file: rule changes, each starting on a simulated day."""

    id: str
    description: str
    changes: tuple[dict[str, Any], ...]
    generator: dict[str, Any]


def load_scenario(path: Path) -> Scenario:
    """Read one ``simulators/scenarios/S*.yaml`` file."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return Scenario(
        raw["id"],
        raw.get("description", ""),
        tuple(raw.get("changes") or ()),
        dict(raw.get("generator") or {}),
    )


def day_to_date(sim_start: date, sim_day: int) -> date:
    """Calendar date of a simulated day; day 1 is ``sim_start``."""
    return sim_start + timedelta(days=sim_day - 1)


def apply_scenario(payers: dict[str, Payer], scenario: Scenario, sim_start: date) -> None:
    """Change ``payers`` in place: each changed rule ends on its day and a new version starts.

    A change with ``remove: true`` only ends the rule: no new version starts. The old
    version keeps deciding claims whose rule date is before that day, so a claim's
    answer never depends on when it happens to be processed.
    """
    for change in scenario.changes:
        payer = payers[change["payer"]]
        switch = day_to_date(sim_start, int(change["from_day"]))
        old = next((r for r in payer.rules if r.id == change["rule"] and r.scenario is None), None)
        if old is None:
            raise ValueError(f"{scenario.id}: {change['payer']} has no rule {change['rule']}")
        if not old.active_on(switch):
            day = change["from_day"]
            raise ValueError(f"{scenario.id}: rule {old.id} is not active on day {day}")
        rules = [replace(r, effective_until=switch) if r is old else r for r in payer.rules]
        if not change.get("remove", False):
            new = replace(
                old,
                id=f"{old.id}@{scenario.id}",
                effective_from=switch,
                params=dict(change["params"]),
                scenario=scenario.id,
            )
            rules.append(new)
        payers[payer.payer_id] = replace(payer, rules=tuple(rules))


# --- rule checks -----------------------------------------------------------------------
# Each check gets (rule, claim, line, context) and returns a Finding or None.


@dataclass
class CheckContext:
    """What rules need besides the claim: the submission date and duplicate lookup."""

    submission_date: date
    is_duplicate: Callable[[Claim], str | None]  # earlier claim_id with the same content


def _patient_eligibility(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    if is_valid_patient_id(claim["patient"]["patient_id"]):
        return None
    return Finding(rule, detail={"patient_id": claim["patient"]["patient_id"]})


def _filing_deadline(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    days = (ctx.submission_date - date.fromisoformat(claim["date_of_service"])).days
    if days <= int(rule.params["days"]):
        return None
    return Finding(rule, detail={"days_after_service": days, "deadline": rule.params["days"]})


def _duplicate(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    original = ctx.is_duplicate(claim)
    return None if original is None else Finding(rule, detail={"duplicate_of": original})


def _coverage(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    plan = claim["patient"].get("plan_type")
    if line["procedure_code"] not in rule.params.get("not_covered", {}).get(plan, ()):
        return None
    return Finding(rule, detail={"plan_type": plan})


def _selected(params: dict[str, Any], code: str, needs: Callable[[str], bool]) -> bool:
    """True when ``code`` is selected by params (a list, or the codes.py default)."""
    chosen = params.get("procedures", "from_codes")
    selected = needs(code) if isinstance(chosen, str) else code in chosen
    return selected and code not in params.get("exempt", ())


def _authorization(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    code = line["procedure_code"]
    if not _selected(rule.params, code, lambda c: PROCEDURES[c].requires_auth):
        return None
    auth = claim.get("prior_auth")
    if not auth:
        return Finding(rule, detail={"problem": "missing"})
    service = date.fromisoformat(claim["date_of_service"])
    valid = (
        date.fromisoformat(auth["valid_from"]) <= service <= date.fromisoformat(auth["valid_until"])
    )
    return None if valid else Finding(rule, detail={"problem": "not_valid_on_service_date"})


def _attachment(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    code = line["procedure_code"]
    document = PROCEDURES[code].attachment
    if document is None or code in rule.params.get("exempt", ()):
        return None
    if document in (claim.get("attachments") or ()):
        return None
    return Finding(rule, detail={"missing": document})


def _coding(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    if is_compatible(line["procedure_code"], claim["diagnosis_codes"]):
        return None
    return Finding(rule, detail={"diagnoses": list(claim["diagnosis_codes"])})


def _fee_cap(rule: Rule, claim: Claim, line: Line, ctx: CheckContext) -> Finding | None:
    allowed = round(PROCEDURES[line["procedure_code"]].fee * line["units"], 2)
    if line["charge"] <= allowed + 0.005:  # same tolerance as the generator
        return None
    return Finding(rule, paid=allowed, detail={"charge": line["charge"], "allowed": allowed})


CHECKS: dict[str, Callable[[Rule, Claim, Line, CheckContext], Finding | None]] = {
    "patient_eligibility": _patient_eligibility,
    "filing_deadline": _filing_deadline,
    "duplicate_detection": _duplicate,
    "coverage_by_plan_type": _coverage,
    "authorization_required": _authorization,
    "attachment_required": _attachment,
    "coding_consistency": _coding,
    "fee_schedule_cap": _fee_cap,
}


def first_finding(
    rules: Iterable[Rule], claim: Claim, line: Line, ctx: CheckContext
) -> Finding | None:
    """Return the finding of the first rule (in checking order) that fires on ``line``."""
    for rule in rules:
        finding = CHECKS[rule.type](rule, claim, line, ctx)
        if finding is not None:
            return finding
    return None
