"""Synthea data becomes clean visits, and the coverage report counts what is skipped."""

import random
from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest

from simulators.claim_generator.codes import DIAGNOSES, PROCEDURES, is_compatible
from simulators.claim_generator.errors import ERROR_TYPES, find_errors
from simulators.claim_generator.generator import ClaimGenerator, GeneratorSettings
from simulators.claim_generator.synthea.loader import SyntheaVisits, load_mapping, load_visits
from simulators.claim_generator.visits import Patient, Visit, is_valid_patient_id

FILES = {
    "patients": """Id,BIRTHDATE
p1,1970-05-01
p2,2018-01-01
""",
    "encounters": """Id,START,PATIENT,ENCOUNTERCLASS,REASONCODE
mammo,2024-04-30T09:00:00Z,p1,outpatient,
suture,2024-06-01T09:00:00Z,p1,emergency,
checkup,2024-06-02T09:00:00Z,p2,wellness,
nothing,2024-06-03T09:00:00Z,p1,ambulatory,
virtual,2024-06-04T09:00:00Z,p1,virtual,
ghost,2024-06-05T09:00:00Z,p9,ambulatory,
unjustified,2024-06-06T09:00:00Z,p1,ambulatory,59621000
""",
    "conditions": """ENCOUNTER,CODE,DESCRIPTION
suture,284549007,Laceration of hand
nothing,160903007,Full-time employment (finding)
""",
    "procedures": """ENCOUNTER,CODE,DESCRIPTION,REASONCODE
mammo,71651007,Mammography,
suture,288086009,Suture open wound,284549007
unjustified,609588000,Total knee replacement,
nothing,430193006,Medication reconciliation,
""",
}


@pytest.fixture
def folder(tmp_path):
    for name, text in FILES.items():
        (tmp_path / f"{name}.csv").write_text(text, encoding="utf-8")
    return tmp_path


def test_every_mapped_code_exists():
    mapping = load_mapping()
    for code in mapping["conditions"].values():
        assert code in DIAGNOSES
    for target in mapping["procedures"].values():
        assert target["cpt"] in PROCEDURES
        assert target.get("diagnosis", "I10") in DIAGNOSES
    for code in mapping["encounters"].values():
        assert code == "checkup" or code in PROCEDURES


def test_mammography_and_suture_are_mapped():
    procedures = load_mapping()["procedures"]
    assert procedures["71651007"]["cpt"] == "77067"
    assert procedures["288086009"]["cpt"] == "12001"
    # Both can be billed on a clean claim.
    assert is_compatible("77067", [procedures["71651007"]["diagnosis"]])
    assert is_compatible("12001", ["S61.419A"])


def test_visits_are_built_from_the_files(folder):
    visits = load_visits(folder).visits
    assert [(v.patient.age, v.diagnosis_codes, v.procedure_codes) for v in visits] == [
        (53, ("Z12.31",), ("99214", "77067")),
        (54, ("S61.419A",), ("99283", "12001")),
        (6, ("Z00.129",), ("99393",)),
        (54, ("I10",), ("99213",)),
    ]
    for visit in visits:
        assert all(is_compatible(code, visit.diagnosis_codes) for code in visit.procedure_codes)


def test_coverage_counts_what_was_mapped_and_skipped(folder):
    coverage = load_visits(folder).coverage
    assert (coverage.mapped["procedures"], coverage.rows["procedures"]) == (3, 4)
    assert (coverage.mapped["conditions"], coverage.rows["conditions"]) == (1, 2)
    assert coverage.skipped == {
        "no mapped diagnosis": 1,
        "encounter class not mapped": 1,
        "unknown patient": 1,
    }
    assert coverage.removed_lines == 1
    report = coverage.report()
    assert "procedures: 3 of 4 rows mapped (75.0%)" in report
    assert "430193006 Medication reconciliation" in report


def test_each_round_uses_new_patients(folder):
    visits = load_visits(folder).visits
    source = SyntheaVisits(visits, random.Random(1), "run")
    first = {source.next().patient.patient_id for _ in visits}
    second = {source.next().patient.patient_id for _ in visits}
    assert not first & second
    assert all(is_valid_patient_id(patient) for patient in first | second)


def test_every_error_is_common_and_exact_with_realistic_synthea_visits():
    # As in real Synthea data, almost all the visits are check-ups and dialysis.
    # Only 1% can need an authorization, and none needs one or a document yet.
    kinds = [("Z00.00", "99396")] * 600 + [("N18.6", "90935")] * 340 + [("I10", "99213")] * 50
    kinds += [("M17.9", "99213"), ("M54.50", "99213")] * 5
    visits = [
        Visit(Patient(f"p{number}", 55, ""), (diagnosis,), (procedure,), "synthea")
        for number, (diagnosis, procedure) in enumerate(kinds)
    ]
    settings, rng = GeneratorSettings.load(), random.Random(7)
    generator = ClaimGenerator(settings, SyntheaVisits(visits, rng, "t").next, rng, "t")
    found = Counter()
    for i in range(4000):
        item = generator.next(datetime(2026, 3, 1, tzinfo=UTC) + timedelta(seconds=36 * i))
        injected = {error["error_type"] for error in item.truth["payload"]["errors"]}
        filed = datetime.fromisoformat(item.claim["event_time"]).date()
        exempt = settings.auth_exempt[item.claim["payer_id"]]
        assert find_errors(item.claim, filed, exempt) == injected - {"duplicate"}
        found.update(injected)
    assert set(found) == set(ERROR_TYPES)
    assert min(found.values()) >= 0.03 * sum(found.values()), found


def test_empty_data_is_refused():
    with pytest.raises(ValueError, match="no usable visits"):
        SyntheaVisits([], random.Random(1), "run")
