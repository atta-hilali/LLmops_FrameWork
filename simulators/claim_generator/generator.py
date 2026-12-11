"""Builds claims, injects errors and records the hidden truth of every claim.

A claim is always built clean first, then errors are injected on purpose. The
truth therefore lists exactly what is wrong with it. The same seed, run ID and
event times always produce the same claims.
"""

from __future__ import annotations

import copy
import random
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

from simulators.claim_generator import GENERATOR_VERSION
from simulators.claim_generator.codes import PROCEDURES
from simulators.claim_generator.errors import (
    ERROR_TYPES,
    FILING_DEADLINE_DAYS,
    INJECTORS,
    Claim,
    Context,
    InjectedError,
)
from simulators.claim_generator.notes import add_typo, write_contradicting_note, write_note
from simulators.claim_generator.visits import MAX_LINES, Visit
from simulators.clock import format_utc

# Scenario files (cahier 4.4), shared with the payer simulator (Person B).
SCENARIOS = Path(__file__).resolve().parents[1] / "scenarios"

# A duplicate copies one of the latest clean claims.
_HISTORY_SIZE = 500
_MAX_TRIES = 100


@dataclass(frozen=True)
class VolumeSpike:
    """A provider that sends more claims for some days (scenario S3)."""

    provider_id: str
    factor: float
    from_day: int
    to_day: int


@dataclass(frozen=True)
class GeneratorSettings:
    """Settings read from config.yaml."""

    rate_per_second: float
    burst_rate_per_second: float
    seed: int
    error_rate: float
    second_error_rate: float
    error_weights: dict[str, float]
    resend_rate: float
    missing_note_rate: float
    typo_rate: float
    contradicting_note_rate: float
    malformed_rate: float
    submit_delay_days: list[tuple[int, int, float]]
    payer_weights: dict[str, float]
    auth_exempt: dict[str, frozenset[str]]
    provider_weights: dict[str, float]
    volume_spikes: list[VolumeSpike] = field(default_factory=list)

    def __post_init__(self) -> None:
        for name in (
            "error_rate",
            "second_error_rate",
            "resend_rate",
            "missing_note_rate",
            "typo_rate",
            "contradicting_note_rate",
            "malformed_rate",
        ):
            if not 0 <= getattr(self, name) <= 1:
                raise ValueError(f"{name} must be between 0 and 1")
        unknown = set(self.error_weights) - set(ERROR_TYPES)
        if unknown:
            raise ValueError(f"unknown error types: {sorted(unknown)}")
        missing = {spike.provider_id for spike in self.volume_spikes} - set(self.provider_weights)
        if missing:
            raise ValueError(f"volume_spikes names unknown providers: {sorted(missing)}")

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> GeneratorSettings:
        """Build the settings from the content of config.yaml."""
        values = dict(raw)
        payers = values.pop("payers")
        return cls(
            payer_weights={name: payer["weight"] for name, payer in payers.items()},
            auth_exempt={
                name: frozenset(payer.get("auth_exempt", ())) for name, payer in payers.items()
            },
            provider_weights=values.pop("providers"),
            submit_delay_days=[tuple(row) for row in values.pop("submit_delay_days")],
            volume_spikes=[VolumeSpike(**row) for row in values.pop("volume_spikes")],
            **values,
        )

    @classmethod
    def load(cls, **overrides: Any) -> GeneratorSettings:
        """Read config.yaml. Overrides that are ``None`` are ignored."""
        raw = default_config()
        raw.update({key: value for key, value in overrides.items() if value is not None})
        return cls.from_dict(raw)


def default_config() -> dict[str, Any]:
    """Return the content of config.yaml."""
    text = resources.files(__package__).joinpath("config.yaml").read_text(encoding="utf-8")
    return yaml.safe_load(text)


def scenario_settings(name: str, folder: Path = SCENARIOS) -> dict[str, Any]:
    """Return what a scenario changes in the generator, by ID (S3) or by file path.

    A scenario's ``generator`` section uses the names of config.yaml, for example
    ``volume_spikes``. Scenarios that only change payer rules have none: they are
    switched on in the payer simulator (make scenario S=...).
    """
    path = Path(name) if name.endswith((".yaml", ".yml")) else folder / f"{name}.yaml"
    if not path.is_file():
        raise ValueError(f"there is no scenario file {path}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    changes = raw.get("generator")
    if not changes:
        raise ValueError(
            f"{raw.get('id', name)} changes no generator setting. Switch it on in the "
            "payer simulator instead: make scenario S=..."
        )
    unknown = set(changes) - set(default_config())
    if unknown:
        raise ValueError(f"{path} changes unknown generator settings: {sorted(unknown)}")
    return changes


@dataclass(frozen=True)
class GeneratedClaim:
    """A claim message and its hidden truth."""

    claim: Claim
    truth: dict[str, Any]


class ClaimGenerator:
    """Produces one claim at a time."""

    def __init__(
        self,
        settings: GeneratorSettings,
        next_visit: Callable[[], Visit],
        rng: random.Random,
        run_id: str,
    ) -> None:
        self._settings = settings
        self._next_visit = next_visit
        self._rng = rng
        self._run_id = run_id
        self._count = 0
        self._clean_claims: deque[Claim] = deque(maxlen=_HISTORY_SIZE)
        # Patient and service date of every claim. A patient has at most one visit
        # per day, so only an injected duplicate can look like a duplicate.
        self._billed: set[tuple[str, str]] = set()

    def rate_factor(self, sim_day: int) -> float:
        """Return how much faster to send claims on this day because of volume spikes."""
        normal = sum(self._settings.provider_weights.values())
        return sum(self._provider_weights(sim_day).values()) / normal

    def next(self, event_time: datetime, sim_day: int = 1) -> GeneratedClaim:
        """Create the next claim, sent at ``event_time``."""
        self._count += 1
        claim_id = f"C-{self._run_id}-{self._count:07d}"
        rng = self._rng

        wanted = self._pick_error_types() if rng.random() < self._settings.error_rate else []
        if wanted and wanted[0] == "duplicate":
            duplicate = self._duplicate(claim_id, event_time)
            if duplicate is not None:
                return duplicate  # otherwise there is nothing to copy yet: use another error

        for _ in range(_MAX_TRIES):
            visit = self._next_visit()
            clean, contradicting = self._clean_claim(visit, claim_id, event_time, sim_day)
            claim, errors = self._inject(clean, wanted, event_time)
            key = (visit.patient.patient_id, claim["date_of_service"])
            if key not in self._billed:
                break
        else:
            raise RuntimeError("too few patients: every visit date tried was already billed")

        self._billed.add(key)
        if not errors:
            self._clean_claims.append(copy.deepcopy(claim))
        return GeneratedClaim(
            claim, self._truth(claim, errors, visit.source, contradicting_note=contradicting)
        )

    def _provider_weights(self, sim_day: int) -> dict[str, float]:
        weights = dict(self._settings.provider_weights)
        for spike in self._settings.volume_spikes:
            if spike.from_day <= sim_day <= spike.to_day:
                weights[spike.provider_id] *= spike.factor
        return weights

    def _pick_error_types(self) -> list[str]:
        """Return all error types in random order, the most likely ones usually first."""
        remaining = {k: w for k, w in self._settings.error_weights.items() if w > 0}
        order: list[str] = []
        while remaining:
            chosen = self._rng.choices(list(remaining), list(remaining.values()))[0]
            order.append(chosen)
            del remaining[chosen]
        return order

    def _inject(
        self, clean: Claim, wanted: list[str], event_time: datetime
    ) -> tuple[Claim, list[InjectedError]]:
        """Return a copy of the claim with one error, or sometimes two.

        Impossible errors are skipped. Every attempt starts again from the clean
        claim and follows the INJECTORS order (dates come first), so a failed
        attempt leaves nothing behind.
        """
        best: tuple[Claim, list[InjectedError]] = (copy.deepcopy(clean), [])
        if not wanted:
            return best
        target = 2 if self._rng.random() < self._settings.second_error_rate else 1
        exempt = self._settings.auth_exempt[clean["payer_id"]]
        order = list(INJECTORS)
        selected: list[str] = []
        for name in wanted:
            if name not in INJECTORS:
                continue
            attempt = sorted([*selected, name], key=order.index)
            claim = copy.deepcopy(clean)
            context = Context(self._rng, event_time.date(), exempt)
            errors = [INJECTORS[step](claim, context) for step in attempt]
            injected = [error for error in errors if error is not None]
            if len(injected) == len(attempt):
                selected, best = attempt, (claim, injected)
                if len(selected) == target:
                    break
        return best

    def _payer_of(self, patient_id: str) -> str:
        """Return the patient's payer. It never changes during a simulation."""
        weights = self._settings.payer_weights
        return random.Random(patient_id).choices(list(weights), list(weights.values()))[0]

    def _clean_claim(
        self, visit: Visit, claim_id: str, event_time: datetime, sim_day: int
    ) -> tuple[Claim, bool]:
        settings, rng = self._settings, self._rng
        payer_id = self._payer_of(visit.patient.patient_id)
        providers = self._provider_weights(sim_day)
        low, high, _ = rng.choices(
            settings.submit_delay_days, [row[2] for row in settings.submit_delay_days]
        )[0]
        service_date = event_time.date() - timedelta(days=rng.randint(low, high))

        codes = list(visit.procedure_codes[:MAX_LINES])
        lines = []
        for number, code in enumerate(codes, start=1):
            procedure = PROCEDURES[code]
            units = rng.randint(1, procedure.max_units)
            # Round down to the cent so a clean charge is never above the fee schedule.
            charge = int(procedure.fee * units * rng.uniform(0.85, 1.0) * 100) / 100
            lines.append(
                {
                    "line_id": f"L{number}",
                    "procedure_code": code,
                    "units": units,
                    "charge": charge,
                }
            )

        claim: Claim = {
            "schema_version": "1.0",
            "claim_id": claim_id,
            "event_time": format_utc(event_time),
            "provider_id": rng.choices(list(providers), list(providers.values()))[0],
            "payer_id": payer_id,
            "patient": {
                "patient_id": visit.patient.patient_id,
                "age": visit.patient.age,
                "plan_type": visit.patient.plan_type,
            },
            "date_of_service": service_date.isoformat(),
            "diagnosis_codes": list(visit.diagnosis_codes),
            "service_lines": lines,
            "prior_auth": None,
            "attachments": sorted(
                {PROCEDURES[code].attachment for code in codes if PROCEDURES[code].attachment}
            ),
        }

        exempt = settings.auth_exempt[payer_id]
        if any(PROCEDURES[code].requires_auth and code not in exempt for code in codes):
            claim["prior_auth"] = {
                "ref": f"AUTH-{rng.randrange(100_000, 1_000_000)}",
                "valid_from": (service_date - timedelta(days=rng.randint(1, 30))).isoformat(),
                "valid_until": (service_date + timedelta(days=rng.randint(1, 60))).isoformat(),
            }

        contradicting = False
        if rng.random() >= settings.missing_note_rate:
            contradicting = rng.random() < settings.contradicting_note_rate
            write = write_contradicting_note if contradicting else write_note
            note = write(rng, visit.patient.age, claim["diagnosis_codes"], codes)
            if rng.random() < settings.typo_rate:
                note = add_typo(rng, note)
            claim["clinical_note"] = note
        return claim, contradicting

    def _duplicate(self, claim_id: str, event_time: datetime) -> GeneratedClaim | None:
        """Bill an earlier clean claim again under a new claim ID.

        Claims that have passed the filing deadline since then are left out:
        copying one would add a second error.
        """
        oldest = (event_time.date() - timedelta(days=FILING_DEADLINE_DAYS)).isoformat()
        sources = [c for c in self._clean_claims if c["date_of_service"] >= oldest]
        if not sources:
            return None
        source = self._rng.choice(sources)
        claim = copy.deepcopy(source)
        claim["claim_id"] = claim_id
        claim["event_time"] = format_utc(event_time)
        error = InjectedError(
            "duplicate",
            tuple(line["line_id"] for line in claim["service_lines"]),
            {"duplicate_of": source["claim_id"]},
        )
        return GeneratedClaim(claim, self._truth(claim, [error], "duplicate"))

    def _truth(
        self,
        claim: Claim,
        errors: list[InjectedError],
        source: str,
        contradicting_note: bool = False,
    ) -> dict[str, Any]:
        return {
            "record_type": "injected_errors",
            "claim_id": claim["claim_id"],
            "event_time": claim["event_time"],
            "payload": {
                "has_error": bool(errors),
                "errors": [error.as_dict() for error in errors],
                "source": source,
                "contradicting_note": contradicting_note,
                "generator_version": GENERATOR_VERSION,
                "run_id": self._run_id,
                "seed": self._settings.seed,
            },
        }
