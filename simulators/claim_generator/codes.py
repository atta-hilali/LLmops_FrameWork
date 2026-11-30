"""Curated diagnosis (ICD-10-CM) and procedure (CPT-style) codes.

Descriptions are short and written for this project. Fees are invented: they are
the simulated fee schedule, not real prices.

``families`` says which diagnoses justify a procedure. ``None`` means any
diagnosis does. A claim is consistent when each line has at least one
diagnosis from an allowed family.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class Diagnosis:
    """One diagnosis code and the medical family it belongs to."""

    code: str
    description: str
    family: str


@dataclass(frozen=True)
class Procedure:
    """One procedure code and what a clean claim needs in order to bill it."""

    code: str
    description: str
    fee: float
    families: frozenset[str] | None = None
    requires_auth: bool = False
    attachment: str | None = None
    max_units: int = 1

    @property
    def is_plain(self) -> bool:
        """True when the procedure needs neither an authorization nor a document."""
        return not self.requires_auth and self.attachment is None


def _dx(family: str, **codes: str) -> list[Diagnosis]:
    # Keyword names cannot contain a dot, so "M54_50" stands for "M54.50".
    return [Diagnosis(code.replace("_", "."), text, family) for code, text in codes.items()]


DIAGNOSES: dict[str, Diagnosis] = {
    d.code: d
    for d in [
        *_dx("back", M54_50="Low back pain", M54_16="Lumbar radiculopathy"),
        *_dx(
            "joint",
            M17_9="Osteoarthritis of knee",
            M17_11="Osteoarthritis of right knee",
            M25_561="Pain in right knee",
        ),
        *_dx("hip", M16_9="Osteoarthritis of hip"),
        *_dx(
            "cardio",
            I10="High blood pressure",
            I25_10="Coronary artery disease",
        ),
        *_dx(
            "metabolic",
            E11_9="Type 2 diabetes",
            E78_5="High blood lipids",
            E78_1="High triglycerides",
            E66_9="Obesity",
            R73_03="Prediabetes",
        ),
        *_dx(
            "respiratory",
            J45_909="Asthma",
            J20_9="Acute bronchitis",
            J06_9="Acute upper respiratory infection",
        ),
        *_dx(
            "ent",
            J02_9="Acute sore throat",
            J02_0="Strep throat",
            J01_90="Acute sinusitis",
            J32_9="Chronic sinusitis",
            H66_90="Middle ear infection",
        ),
        *_dx("neuro", G43_909="Migraine", R51_9="Headache", G40_909="Epilepsy"),
        *_dx(
            "kidney",
            N18_1="Kidney disease stage 1",
            N18_2="Kidney disease stage 2",
            N18_30="Kidney disease stage 3",
            N18_4="Kidney disease stage 4",
        ),
        *_dx("kidney_failure", N18_6="End-stage kidney disease"),
        *_dx("blood", D64_9="Anemia"),
        *_dx("mental", F41_1="Generalized anxiety", F32_A="Depression"),
        *_dx("pregnancy", Z34_90="Normal pregnancy"),
        *_dx("breast_screening", Z12_31="Breast cancer screening"),
        *_dx("colon_screening", Z12_11="Colon cancer screening"),
        *_dx("wellness", Z00_00="Adult check-up", Z00_129="Child check-up"),
        *_dx(
            "wound",
            S61_419A="Cut on hand",
            S51_819A="Cut on forearm",
            S71_119A="Cut on thigh",
            S91_319A="Cut on foot",
        ),
        *_dx("sprain", S93_409A="Sprained ankle"),
    ]
}


def _families(*names: str) -> frozenset[str]:
    return frozenset(names)


PROCEDURES: dict[str, Procedure] = {
    p.code: p
    for p in [
        # Visits
        Procedure("99203", "Office visit, new patient", 150.0),
        Procedure("99213", "Office visit, low complexity", 120.0),
        Procedure("99214", "Office visit, moderate complexity", 175.0),
        Procedure("99232", "Hospital follow-up visit", 160.0),
        Procedure("99283", "Emergency visit", 310.0),
        Procedure("99391", "Check-up, under 1 year", 140.0, _families("wellness")),
        Procedure("99392", "Check-up, 1 to 4 years", 145.0, _families("wellness")),
        Procedure("99393", "Check-up, 5 to 11 years", 145.0, _families("wellness")),
        Procedure("99394", "Check-up, 12 to 17 years", 160.0, _families("wellness")),
        Procedure("99395", "Check-up, 18 to 39 years", 165.0, _families("wellness")),
        Procedure("99396", "Check-up, 40 to 64 years", 180.0, _families("wellness")),
        Procedure("99397", "Check-up, 65 years and over", 190.0, _families("wellness")),
        # Laboratory
        Procedure("85025", "Complete blood count", 30.0),
        Procedure("80053", "Metabolic blood panel", 45.0),
        Procedure("96127", "Short mental health questionnaire", 12.0),
        Procedure(
            "83036", "HbA1c blood test", 35.0, _families("metabolic", "wellness")
        ),
        Procedure(
            "80061", "Lipid blood panel", 40.0, _families("metabolic", "cardio", "wellness")
        ),
        Procedure("87880", "Rapid strep test", 25.0, _families("ent")),
        Procedure("81025", "Urine pregnancy test", 20.0, _families("pregnancy")),
        # Tests and imaging
        Procedure("93000", "Electrocardiogram", 60.0, _families("cardio")),
        Procedure(
            "93306", "Heart ultrasound", 650.0, _families("cardio"), attachment="imaging_order"
        ),
        Procedure("94010", "Breathing test", 110.0, _families("respiratory")),
        Procedure("71046", "Chest X-ray", 75.0, _families("respiratory", "cardio")),
        Procedure("72100", "Lower back X-ray", 90.0, _families("back")),
        Procedure("73560", "Knee X-ray", 80.0, _families("joint")),
        Procedure("73610", "Ankle X-ray", 85.0, _families("sprain")),
        Procedure("76805", "Pregnancy ultrasound", 300.0, _families("pregnancy")),
        Procedure("77067", "Screening mammography", 210.0, _families("breast_screening")),
        Procedure(
            "72148",
            "Lower back MRI",
            900.0,
            _families("back"),
            requires_auth=True,
            attachment="imaging_order",
        ),
        Procedure(
            "73721",
            "Knee or ankle MRI",
            850.0,
            _families("joint", "sprain"),
            requires_auth=True,
            attachment="imaging_order",
        ),
        Procedure(
            "70551",
            "Brain MRI",
            950.0,
            _families("neuro"),
            requires_auth=True,
            attachment="imaging_order",
        ),
        # Treatment
        Procedure("12001", "Wound repair with stitches", 260.0, _families("wound")),
        Procedure(
            "97110",
            "Therapeutic exercise, 15 minutes",
            65.0,
            _families("back", "joint", "hip", "sprain"),
            attachment="therapy_plan",
            max_units=4,
        ),
        Procedure(
            "90837",
            "Psychotherapy, 60 minutes",
            160.0,
            _families("mental"),
            attachment="treatment_plan",
        ),
        Procedure("45378", "Colonoscopy", 1100.0, _families("colon_screening")),
        Procedure("90935", "Hemodialysis", 320.0, _families("kidney_failure")),
        Procedure(
            "27447",
            "Knee replacement",
            3200.0,
            _families("joint"),
            requires_auth=True,
            attachment="operative_report",
        ),
    ]
}

MRI_CODES = ("70551", "72148", "73721")


def is_compatible(procedure_code: str, diagnosis_codes: Iterable[str]) -> bool:
    """Return True when at least one diagnosis justifies the procedure."""
    families = PROCEDURES[procedure_code].families
    if families is None:
        return True
    return any(DIAGNOSES[code].family in families for code in diagnosis_codes)


def checkup_code(age: int) -> str:
    """Return the check-up code for a patient of this age."""
    for oldest, code in (
        (0, "99391"), (4, "99392"), (11, "99393"), (17, "99394"), (39, "99395"), (64, "99396"),
    ):
        if age <= oldest:
            return code
    return "99397"
