"""Reads Synthea CSV files (SNOMED CT) and builds visits (ICD-10-CM and CPT).

Synthea's output has no real patient data. Run Synthea with
``--exporter.csv.export=true``, then give its ``csv`` folder to this module.

Coverage report: python -m simulators.claim_generator.synthea.loader --dir FOLDER
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import random
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

from simulators.claim_generator.codes import PROCEDURES, checkup_code, is_compatible
from simulators.claim_generator.visits import (
    MAX_LINES,
    PLAN_TYPES,
    PLAN_WEIGHTS,
    Patient,
    Visit,
    make_patient_id,
)

# Share of suitable visits that get one more procedure (see SyntheaVisits).
_EXTRA_PROCEDURE_RATE = 0.4


def load_mapping() -> dict[str, Any]:
    """Read mapping.yaml."""
    text = resources.files(__package__).joinpath("mapping.yaml").read_text(encoding="utf-8")
    return yaml.safe_load(text)


@dataclass
class Coverage:
    """How much of the Synthea data the mapping covers."""

    rows: Counter[str] = field(default_factory=Counter)
    mapped: Counter[str] = field(default_factory=Counter)
    unmapped: dict[str, Counter[str]] = field(default_factory=lambda: defaultdict(Counter))
    visits: int = 0
    skipped: Counter[str] = field(default_factory=Counter)
    removed_lines: int = 0

    def record(self, kind: str, label: str, is_mapped: bool) -> None:
        """Count one row of the Synthea data."""
        self.rows[kind] += 1
        if is_mapped:
            self.mapped[kind] += 1
        else:
            self.unmapped[kind][label] += 1

    def report(self, top: int = 10) -> str:
        """Return the report as text."""
        lines = ["Synthea mapping coverage"]
        for kind in ("conditions", "procedures", "encounters"):
            total, mapped = self.rows[kind], self.mapped[kind]
            share = f"{mapped / total:.1%}" if total else "no rows"
            lines.append(f"  {kind}: {mapped} of {total} rows mapped ({share})")
            for label, number in self.unmapped[kind].most_common(top):
                lines.append(f"    not mapped, {number} rows: {label}")
        lines.append(f"  usable visits: {self.visits}")
        for reason, number in self.skipped.most_common():
            lines.append(f"  skipped encounters, {reason}: {number}")
        lines.append(
            f"  procedures removed because no diagnosis justifies them: {self.removed_lines}"
        )
        return "\n".join(lines)


@dataclass(frozen=True)
class LoadedVisits:
    """Visits and the coverage of the mapping."""

    visits: list[Visit]
    coverage: Coverage


def _rows(folder: Path, name: str) -> Iterator[dict[str, str]]:
    with (folder / f"{name}.csv").open(encoding="utf-8", newline="") as file:
        yield from csv.DictReader(file)


def _age(birth: date, day: date) -> int:
    return max(0, day.year - birth.year - ((day.month, day.day) < (birth.month, birth.day)))


def load_visits(folder: str | Path) -> LoadedVisits:
    """Read the Synthea files and build every usable visit.

    Only procedures justified by one of the visit's diagnoses are kept, so every
    claim is clean before errors are injected.
    """
    folder = Path(folder)
    mapping = load_mapping()
    coverage = Coverage()
    births = {
        row["Id"]: date.fromisoformat(row["BIRTHDATE"]) for row in _rows(folder, "patients")
    }

    diagnoses: dict[str, list[str]] = defaultdict(list)
    for row in _rows(folder, "conditions"):
        code = mapping["conditions"].get(row["CODE"])
        coverage.record("conditions", f"{row['CODE']} {row['DESCRIPTION']}", code is not None)
        if code:
            diagnoses[row["ENCOUNTER"]].append(code)

    procedures: dict[str, list[str]] = defaultdict(list)
    for row in _rows(folder, "procedures"):
        target = mapping["procedures"].get(row["CODE"])
        coverage.record("procedures", f"{row['CODE']} {row['DESCRIPTION']}", target is not None)
        if target:
            procedures[row["ENCOUNTER"]].append(target["cpt"])
            reason = mapping["conditions"].get(row.get("REASONCODE", ""))
            for code in (target.get("diagnosis"), reason):
                if code:
                    diagnoses[row["ENCOUNTER"]].append(code)

    visits: list[Visit] = []
    for row in _rows(folder, "encounters"):
        visit_code = mapping["encounters"].get(row["ENCOUNTERCLASS"])
        coverage.record("encounters", row["ENCOUNTERCLASS"], visit_code is not None)
        if visit_code is None:
            coverage.skipped["encounter class not mapped"] += 1
            continue
        birth = births.get(row["PATIENT"])
        if birth is None:
            coverage.skipped["unknown patient"] += 1
            continue
        age = min(120, _age(birth, date.fromisoformat(row["START"][:10])))

        codes = list(diagnoses[row["Id"]])
        reason = mapping["conditions"].get(row.get("REASONCODE", ""))
        if reason:
            codes.append(reason)
        if visit_code == "checkup":
            visit_code = checkup_code(age)
            codes.insert(0, "Z00.00" if age >= 18 else "Z00.129")
        unique_codes = tuple(dict.fromkeys(codes))
        if not unique_codes:
            coverage.skipped["no mapped diagnosis"] += 1
            continue

        wanted = list(dict.fromkeys([visit_code, *procedures[row["Id"]]]))
        kept = [code for code in wanted if is_compatible(code, unique_codes)]
        coverage.removed_lines += len(wanted) - len(kept)
        visits.append(
            Visit(
                # The plan and the final patient ID are set by SyntheaVisits.
                patient=Patient(row["PATIENT"], age, ""),
                diagnosis_codes=unique_codes,
                procedure_codes=tuple(kept[:MAX_LINES]),
                source="synthea",
            )
        )
    coverage.visits = len(visits)
    return LoadedVisits(visits, coverage)


class SyntheaVisits:
    """Goes through the Synthea visits in random order, again and again.

    Each time around, the visits belong to a new group of patients. Without
    this, a small Synthea population would soon have several visits per day.

    The mapped Synthea procedures almost never need an authorization or a
    document, so 3 of the 8 types of error could never happen. Some visits
    therefore get one more procedure that does, chosen for their diagnosis.
    """

    def __init__(self, visits: list[Visit], rng: random.Random, run_id: str) -> None:
        if not visits:
            raise ValueError("the Synthea folder has no usable visits")
        self._visits = list(visits)
        self._rng = rng
        self._run_id = run_id
        self._round = 0
        self._next = len(self._visits)

    def _procedures(self, visit: Visit) -> tuple[str, ...]:
        codes = visit.procedure_codes
        if len(codes) >= MAX_LINES or any(not PROCEDURES[code].is_plain for code in codes):
            return codes
        extra = [
            code
            for code, procedure in PROCEDURES.items()
            if not procedure.is_plain and is_compatible(code, visit.diagnosis_codes)
        ]
        if not extra or self._rng.random() >= _EXTRA_PROCEDURE_RATE:
            return codes
        return (*codes, self._rng.choice(extra))

    def next(self) -> Visit:
        """Return the next visit."""
        if self._next == len(self._visits):
            self._round += 1
            self._next = 0
            self._rng.shuffle(self._visits)
        visit = self._visits[self._next]
        self._next += 1
        text = f"{self._run_id}:{self._round}:{visit.patient.patient_id}"
        number = int(hashlib.sha256(text.encode("utf-8")).hexdigest(), 16) % 10_000_000
        patient_id = make_patient_id(number)
        plan = random.Random(f"plan:{patient_id}").choices(PLAN_TYPES, PLAN_WEIGHTS)[0]
        return Visit(
            Patient(patient_id, visit.patient.age, plan),
            visit.diagnosis_codes,
            self._procedures(visit),
            visit.source,
        )


def main() -> None:
    """Print the coverage report."""
    parser = argparse.ArgumentParser(description="Synthea mapping coverage report")
    parser.add_argument("--dir", required=True, help="Synthea csv folder")
    print(load_visits(parser.parse_args().dir).coverage.report())


if __name__ == "__main__":
    main()
