"""Decides the payer's answer to a claim: per line PAID, DENIED or REDUCED, with codes.

Each claim gets its own random generator, seeded with the simulator seed and the
claim ID. The answer (wording, noise, delay) therefore does not depend on the order
in which claims arrive, and a replay gives exactly the same answers.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml

from contracts import SCHEMA_VERSION
from simulators.clock import format_utc
from simulators.payer_simulator.rules import (
    CheckContext,
    Claim,
    Payer,
    first_finding,
)

SIMULATOR_VERSION = "payer-sim-1.0"


@dataclass(frozen=True)
class Settings:
    """Behaviour settings from config.yaml."""

    seed: int
    rule_date: str
    min_delay_days: float
    max_delay_days: float
    random_denial_rate: float
    wrong_reason_rate: float

    def __post_init__(self) -> None:
        if self.rule_date not in ("date_of_service", "submission_date"):
            raise ValueError("rule_date must be date_of_service or submission_date")
        for name in ("random_denial_rate", "wrong_reason_rate"):
            if not 0 <= getattr(self, name) <= 1:
                raise ValueError(f"{name} must be between 0 and 1")


@dataclass(frozen=True)
class Decision:
    """The answer to one claim, before it is released."""

    claim_id: str
    payer_id: str
    delay_days: float
    lines: list[dict[str, Any]]  # what the payer says (response lines)
    truth_lines: list[dict[str, Any]]  # what really decided each line
    claim_status: str


def load_reason_codes(path: Path) -> dict[str, dict[str, Any]]:
    """Read reference/reason_codes.yaml: codes and wordings per rule type."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))["rule_types"]
    for rule_type, entry in raw.items():
        if len(entry["messages"]) < 3:
            raise ValueError(f"{rule_type}: at least 3 message wordings are needed")
    return raw


def claim_status(statuses: list[str]) -> str:
    """PAID or DENIED when every line agrees, else PARTIAL (shared contract enum)."""
    if all(s == "PAID" for s in statuses):
        return "PAID"
    if all(s == "DENIED" for s in statuses):
        return "DENIED"
    return "PARTIAL"


class Engine:
    """Turns a claim into a :class:`Decision` using the payers' active rules."""

    def __init__(
        self,
        settings: Settings,
        payers: dict[str, Payer],
        reason_codes: dict[str, dict[str, Any]],
        is_duplicate: Callable[[Claim], str | None],
    ) -> None:
        self.settings = settings
        self.payers = payers
        self.reason_codes = reason_codes
        self._is_duplicate = is_duplicate
        self._denial_types = sorted(
            t for t, entry in reason_codes.items() if entry["outcome"] == "DENIED"
        )

    def rng_for(self, claim_id: str) -> random.Random:
        """The random generator of one claim."""
        return random.Random(f"{self.settings.seed}:{claim_id}")

    def decide(self, claim: Claim) -> Decision:
        """Decide every line of ``claim``. Raises KeyError for an unknown payer."""
        payer = self.payers[claim["payer_id"]]
        rng = self.rng_for(claim["claim_id"])
        submitted = datetime.fromisoformat(claim["event_time"].replace("Z", "+00:00")).date()
        rule_day = (
            date.fromisoformat(claim["date_of_service"])
            if self.settings.rule_date == "date_of_service"
            else submitted
        )
        rules = payer.active_rules(rule_day)
        duplicate_of = self._is_duplicate(claim)  # looked up once per claim
        ctx = CheckContext(submitted, lambda _claim: duplicate_of)

        lines, truth = [], []
        for line in claim["service_lines"]:
            finding = first_finding(rules, claim, line, ctx)
            if finding is None:
                lines.append({"line_id": line["line_id"], "status": "PAID", "paid": line["charge"]})
                truth.append(_truth_line(line, "PAID", line["charge"], None, None))
                continue
            entry = self.reason_codes[finding.rule.type]
            status = entry["outcome"]
            paid = finding.paid if status == "REDUCED" else 0.0
            lines.append(_response_line(line, status, paid, entry, rng))
            truth.append(_truth_line(line, status, paid, finding.rule, entry, finding.detail))

        self._add_noise(lines, truth, rng)
        low, high = payer.delay_days
        return Decision(
            claim["claim_id"],
            payer.payer_id,
            rng.uniform(low, high),
            lines,
            truth,
            claim_status([line["status"] for line in lines]),
        )

    def _add_noise(
        self, lines: list[dict[str, Any]], truth: list[dict[str, Any]], rng: random.Random
    ) -> None:
        """Random denial (per claim) and wrong reason codes (per denied line)."""
        paid = [i for i, line in enumerate(lines) if line["status"] == "PAID"]
        if paid and rng.random() < self.settings.random_denial_rate:
            i = rng.choice(paid)
            reason = rng.choice(self._denial_types)
            entry = self.reason_codes[reason]
            source = {"line_id": lines[i]["line_id"]}
            lines[i] = _response_line(source, "DENIED", 0.0, entry, rng)
            truth[i].update(status="DENIED", paid=0.0, noise="random_denial", shown_reason=reason)
        for i, line in enumerate(lines):
            if line["status"] != "DENIED" or truth[i]["noise"] is not None:
                continue
            if rng.random() < self.settings.wrong_reason_rate:
                actual = truth[i]["rule_type"]
                reason = rng.choice([t for t in self._denial_types if t != actual])
                lines[i] = _response_line(line, "DENIED", 0.0, self.reason_codes[reason], rng)
                truth[i].update(noise="wrong_reason", shown_reason=reason)


def _response_line(
    line: dict[str, Any], status: str, paid: float, entry: dict[str, Any], rng: random.Random
) -> dict[str, Any]:
    out = {
        "line_id": line["line_id"],
        "status": status,
        "paid": paid,
        "group_code": entry["group_code"],
        "carc": entry["carc"],
        "message": rng.choice(entry["messages"]),
    }
    if entry.get("rarc"):
        out["rarc"] = entry["rarc"]
    return out


def _truth_line(
    line: dict[str, Any],
    status: str,
    paid: float,
    rule: Any,
    entry: dict[str, Any] | None,
    detail: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "line_id": line["line_id"],
        "status": status,
        "paid": paid,
        "rule_id": rule.id if rule else None,
        "rule_type": rule.type if rule else None,
        "category": entry["category"] if entry else None,
        "scenario": rule.scenario if rule else None,
        "detail": detail or {},
        "noise": None,  # random_denial or wrong_reason
        "shown_reason": None,  # the rule type whose codes were sent, when noise changed them
    }


def response_message(decision: Decision, release_time: datetime) -> dict[str, Any]:
    """The payer.responses message, released at ``release_time`` (simulated)."""
    return {
        "schema_version": SCHEMA_VERSION,
        "response_id": f"R-{decision.claim_id}",
        "claim_id": decision.claim_id,
        "event_time": format_utc(release_time),
        "claim_status": decision.claim_status,
        "lines": decision.lines,
    }


def truth_record(
    decision: Decision,
    release_time: datetime,
    decided_day: int,
    released_day: int,
    active_scenarios: list[str],
    seed: int,
) -> dict[str, Any]:
    """The truth.claim_labels record (record_type payer_outcome) for one answer."""
    return {
        "record_type": "payer_outcome",
        "claim_id": decision.claim_id,
        "event_time": format_utc(release_time),
        "payload": {
            "claim_status": decision.claim_status,
            "lines": decision.truth_lines,
            "has_noise": any(line["noise"] for line in decision.truth_lines),
            "decided_sim_day": decided_day,
            "released_sim_day": released_day,
            "active_scenarios": active_scenarios,
            "simulator_version": SIMULATOR_VERSION,
            "seed": seed,
        },
    }


def due_time(decided_at: datetime, decision: Decision) -> datetime:
    """Simulated time at which the answer is released."""
    return decided_at + timedelta(days=decision.delay_days)
