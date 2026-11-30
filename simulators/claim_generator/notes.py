"""Short clinical notes built from templates."""

from __future__ import annotations

import random

from simulators.claim_generator.codes import DIAGNOSES, PROCEDURES

_OPENINGS = (
    "Patient seen for {problem}.",
    "Follow-up visit for {problem}.",
    "{age}-year-old patient reports {problem}.",
    "Patient presents with {problem} for {weeks} weeks.",
)
_FINDINGS = (
    "Exam documented and findings discussed with the patient.",
    "Symptoms are stable since the last visit.",
    "Symptoms are worse than at the last visit.",
    "Previous treatment gave partial relief.",
)
_CLOSINGS = (
    "Plan: {procedures}.",
    "Performed today: {procedures}.",
    "Ordered and completed: {procedures}. Return if symptoms continue.",
)


def write_note(rng: random.Random, age: int, diagnoses: list[str], procedures: list[str]) -> str:
    """Write a note that agrees with the codes of the claim."""
    return " ".join(
        (
            rng.choice(_OPENINGS).format(
                problem=" and ".join(DIAGNOSES[code].description.lower() for code in diagnoses),
                age=age,
                weeks=rng.randint(2, 12),
            ),
            rng.choice(_FINDINGS),
            rng.choice(_CLOSINGS).format(
                procedures=", ".join(PROCEDURES[c].description.lower() for c in procedures)
            ),
        )
    )


def write_contradicting_note(
    rng: random.Random, age: int, diagnoses: list[str], procedures: list[str]
) -> str:
    """Write a note about a medical problem that is not on the claim."""
    families = {DIAGNOSES[code].family for code in diagnoses}
    other = rng.choice([d.code for d in DIAGNOSES.values() if d.family not in families])
    return write_note(rng, age, [other], procedures)


def add_typo(rng: random.Random, text: str) -> str:
    """Swap two different neighbouring letters inside one word."""
    places = [
        i
        for i in range(1, len(text) - 2)
        if text[i].isalpha() and text[i + 1].isalpha() and text[i] != text[i + 1]
    ]
    if not places:
        return text
    i = rng.choice(places)
    return text[:i] + text[i + 1] + text[i] + text[i + 2 :]
