"""The payer simulator without Kafka: validate a claim, decide, queue, release.

:class:`PayerSimulator` holds the logic. ``service.run`` connects it to Kafka, and
``__main__ simulate`` drives it offline with Person A's claim generator.
"""

from __future__ import annotations

import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

import contracts
from simulators.clock import SimClock, format_utc
from simulators.payer_simulator.answer_queue import AnswerQueue
from simulators.payer_simulator.engine import (
    Decision,
    Engine,
    Settings,
    due_time,
    load_reason_codes,
    response_message,
    truth_record,
)
from simulators.payer_simulator.rules import apply_scenario, load_payers, load_scenario

HERE = Path(__file__).resolve().parent


def load_config(path: Path = HERE / "config.yaml") -> dict[str, Any]:
    """Read config.yaml; file paths are resolved relative to its folder."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    for key in ("rules_dir", "reason_codes", "scenarios_dir"):
        raw[key] = (path.parent / raw[key]).resolve()
    return raw


def dead_letter(
    reasons: list[str], topic: str, partition: int, offset: int, key: str | None, raw: bytes
) -> dict[str, Any]:
    """A message for ``<topic>.dlq`` (contracts/schemas/dlq.schema.json)."""
    return {
        "schema_version": contracts.SCHEMA_VERSION,
        "source_topic": topic,
        "source_partition": partition,
        "source_offset": offset,
        "source_key": key,
        "reasons": reasons or ["invalid message"],
        "raw_value": raw.decode("utf-8", errors="replace"),
        "failed_at": format_utc(datetime.now(UTC)),
    }


class PayerSimulator:
    """Decides claims and releases the answers when the simulated clock reaches them."""

    def __init__(
        self,
        config: dict[str, Any],
        clock: SimClock,
        queue: AnswerQueue,
        active_scenarios: list[str] | None = None,
    ) -> None:
        self.config = config
        self.clock = clock
        self.queue = queue
        self.settings = Settings(
            seed=config["seed"],
            rule_date=config["rule_date"],
            min_delay_days=config["min_delay_days"],
            max_delay_days=config["max_delay_days"],
            random_denial_rate=config["random_denial_rate"],
            wrong_reason_rate=config["wrong_reason_rate"],
        )
        self.reason_codes = load_reason_codes(config["reason_codes"])
        self.active_scenarios: list[str] = []
        self.engine = self._build_engine([])
        self.set_scenarios(active_scenarios or [])

    def _build_engine(self, scenario_ids: list[str]) -> Engine:
        payers = load_payers(
            self.config["rules_dir"], self.settings.min_delay_days, self.settings.max_delay_days
        )
        for scenario_id in scenario_ids:
            scenario = load_scenario(self.config["scenarios_dir"] / f"{scenario_id}.yaml")
            apply_scenario(payers, scenario, self.clock.sim_start.date())
        return Engine(self.settings, payers, self.reason_codes, self.queue.original_of)

    def set_scenarios(self, scenario_ids: list[str]) -> None:
        """Load the base rules again, then apply these scenarios in order."""
        if scenario_ids != self.active_scenarios:
            self.engine = self._build_engine(scenario_ids)
            self.active_scenarios = list(scenario_ids)

    # --- input ---------------------------------------------------------------------

    def validate(self, raw: bytes) -> tuple[dict[str, Any] | None, list[str]]:
        """Parse a claims.submitted message. Return (claim, []) or (None, reasons)."""
        try:
            claim = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            return None, [f"not JSON: {error}"]
        if not isinstance(claim, dict):
            return None, ["not a JSON object"]
        errors = contracts.validation_errors("claim", claim)
        if errors:
            return None, [str(e) for e in errors]
        if claim["payer_id"] not in self.engine.payers:
            return None, [f"unknown payer {claim['payer_id']!r}: no rules file"]
        return claim, []

    def receive(self, claim: dict[str, Any], now: datetime | None = None) -> Decision | None:
        """Decide a valid claim and queue the answer. None for a repeated message."""
        if self.queue.has(claim["claim_id"]):
            return None
        now = now or self.clock.now()
        decision = self.engine.decide(claim)
        added = self.queue.add(
            claim,
            due_time(now, decision),
            self.clock.day(now),
            self.active_scenarios,
            asdict(decision),
        )
        return decision if added else None

    # --- output --------------------------------------------------------------------

    def due_answers(
        self, now: datetime | None = None
    ) -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
        """(claim_id, response, truth) of every answer whose release time has come.

        ``event_time`` is the release time (the due time), not the time it was decided.
        """
        now = now or self.clock.now()
        out = []
        for waiting in self.queue.due(now):
            decision = Decision(**waiting.decision)
            response = response_message(decision, waiting.due_at)
            truth = truth_record(
                decision,
                waiting.due_at,
                waiting.decided_day,
                self.clock.day(waiting.due_at),
                waiting.scenarios,
                self.settings.seed,
            )
            out.append((waiting.claim_id, response, truth))
        return out
