"""Patient visits: the medical facts a claim is built from."""

from __future__ import annotations

import random
from dataclasses import dataclass

from simulators.claim_generator.codes import DIAGNOSES, PROCEDURES, checkup_code, is_compatible

PLAN_TYPES = ("PPO", "HMO", "EPO", "POS")
PLAN_WEIGHTS = (45, 30, 15, 10)
MAX_LINES = 6

_CHECKUP_CODES = frozenset({"99391", "99392", "99393", "99394", "99395", "99396", "99397"})
_VISIT_CODES = ("99213", "99214", "99203")
_VISIT_WEIGHTS = (60, 25, 15)
_VISIT_LIKE = frozenset({*_VISIT_CODES, "99232", "99283"})

# Youngest and oldest age for diagnoses that only make sense at some ages.
_AGE_RANGES: dict[str, tuple[int, int]] = {
    "joint": (40, 120),
    "hip": (50, 120),
    "cardio": (35, 120),
    "kidney": (40, 120),
    "kidney_failure": (40, 120),
    "metabolic": (25, 120),
    "back": (18, 120),
    "mental": (14, 120),
    "pregnancy": (18, 45),
    "breast_screening": (40, 74),
    "colon_screening": (45, 75),
}


@dataclass(frozen=True)
class Patient:
    """A synthetic patient."""

    patient_id: str
    age: int
    plan_type: str


@dataclass(frozen=True)
class Visit:
    """What happened during one visit. Every procedure has a matching diagnosis."""

    patient: Patient
    diagnosis_codes: tuple[str, ...]
    procedure_codes: tuple[str, ...]
    source: str


def check_digit(digits: str) -> int:
    """Return the Luhn check digit for a string of digits."""
    total = 0
    for position, char in enumerate(reversed(digits)):
        value = int(char)
        if position % 2 == 0:
            value *= 2
            if value > 9:
                value -= 9
        total += value
    return (10 - total % 10) % 10


def make_patient_id(number: int) -> str:
    """Build a patient ID whose last digit is a check digit, for example PT-00055218."""
    digits = f"{number:07d}"
    return f"PT-{digits}{check_digit(digits)}"


def is_valid_patient_id(patient_id: str) -> bool:
    """Return True when the ID has the right form and the right check digit.

    The Luhn check digit detects any single wrong digit, which is how a payer can
    tell that a patient ID was mistyped.
    """
    digits = patient_id.removeprefix("PT-")
    if not patient_id.startswith("PT-") or len(digits) != 8 or not digits.isascii():
        return False
    return digits.isdigit() and int(digits[-1]) == check_digit(digits[:-1])


def allowed_at_age(diagnosis_code: str, age: int) -> bool:
    """Return True when the diagnosis is plausible at this age."""
    if diagnosis_code in ("Z00.00", "Z00.129"):
        return (age >= 18) == (diagnosis_code == "Z00.00")
    low, high = _AGE_RANGES.get(DIAGNOSES[diagnosis_code].family, (0, 120))
    return low <= age <= high


class RandomVisits:
    """Creates random but consistent visits, without Synthea."""

    def __init__(self, rng: random.Random, patients: int = 50_000) -> None:
        self._rng = rng
        self._patients = [
            Patient(
                patient_id=make_patient_id(number),
                age=min(95, max(0, int(rng.gauss(48, 22)))),
                plan_type=rng.choices(PLAN_TYPES, PLAN_WEIGHTS)[0],
            )
            for number in rng.sample(range(1, 10_000_000), patients)
        ]

    def next(self) -> Visit:
        """Return the next visit."""
        rng = self._rng
        patient = rng.choice(self._patients)
        possible = [code for code in DIAGNOSES if allowed_at_age(code, patient.age)]
        main = rng.choice(possible)
        diagnoses = [main]
        if DIAGNOSES[main].family != "wellness" and rng.random() < 0.3:
            extra = rng.choice([c for c in possible if DIAGNOSES[c].family != "wellness"])
            if extra not in diagnoses:
                diagnoses.append(extra)

        if DIAGNOSES[main].family == "wellness":
            visit_code = checkup_code(patient.age)
        else:
            visit_code = rng.choices(_VISIT_CODES, _VISIT_WEIGHTS)[0]

        other = [
            code
            for code in PROCEDURES
            if code not in _CHECKUP_CODES
            and code not in _VISIT_LIKE
            and is_compatible(code, diagnoses)
        ]
        # Procedures tied to the diagnosis are more likely than general blood tests.
        # Those needing an authorization are the most likely, because only they can
        # have an authorization error and few diagnoses lead to them.
        weights = [
            1 if PROCEDURES[c].families is None else 24 if PROCEDURES[c].requires_auth else 4
            for c in other
        ]
        count = min(len(other), rng.choices((0, 1, 2, 3, 4, 5), (20, 38, 22, 11, 6, 3))[0])
        chosen: list[str] = []
        while len(chosen) < count:
            code = rng.choices(other, weights)[0]
            if code not in chosen:
                chosen.append(code)
        return Visit(patient, tuple(diagnoses), (visit_code, *chosen), "random")
