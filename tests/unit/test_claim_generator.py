"""Claims follow the contract, and the truth lists exactly what is wrong with each one."""

import copy
import json
import random
from collections import Counter
from datetime import UTC, date, datetime, timedelta

import pytest

import contracts
from simulators.claim_generator.__main__ import parse_args, run
from simulators.claim_generator.codes import DIAGNOSES, MRI_CODES, PROCEDURES, checkup_code
from simulators.claim_generator.errors import ERROR_TYPES, find_errors
from simulators.claim_generator.generator import (
    ClaimGenerator,
    GeneratorSettings,
    scenario_settings,
)
from simulators.claim_generator.notes import add_typo
from simulators.claim_generator.producer import (
    PRODUCER_CONFIG,
    ClaimProducer,
    DeliveryError,
    malformed_message,
)
from simulators.claim_generator.visits import (
    RandomVisits,
    check_digit,
    is_valid_patient_id,
    make_patient_id,
)
from simulators.clock import SimClock

START = datetime(2026, 3, 1, tzinfo=UTC)


def make_generator(run_id="test", **overrides):
    settings = GeneratorSettings.load(**overrides)
    rng = random.Random(f"{settings.seed}:{run_id}")
    return ClaimGenerator(settings, RandomVisits(rng, patients=20_000).next, rng, run_id)


def generate(count, step=timedelta(seconds=36), **overrides):
    """Generate claims. The default step is 20 claims per second at normal speed."""
    generator = make_generator(**overrides)
    return [generator.next(START + step * i) for i in range(count)]


@pytest.fixture(scope="module")
def sample():
    return generate(8000)


def visible_errors(item):
    exempt = GeneratorSettings.load().auth_exempt[item.claim["payer_id"]]
    filed = datetime.fromisoformat(item.claim["event_time"]).date()
    return find_errors(item.claim, filed, exempt)


def injected(item):
    return {error["error_type"] for error in item.truth["payload"]["errors"]}


def test_every_claim_follows_the_contract(sample):
    for item in sample:
        assert contracts.validation_errors("claim", item.claim) == []
        assert 1 <= len(item.claim["service_lines"]) <= 6


def test_claim_ids_are_unique(sample):
    assert len({item.claim["claim_id"] for item in sample}) == len(sample)


def test_truth_lists_exactly_the_errors_in_every_claim(sample):
    for item in sample:
        assert visible_errors(item) == injected(item) - {"duplicate"}, item


def test_truth_is_exact_at_a_very_low_rate():
    # At this rate the oldest claims pass the filing deadline while they can still be copied.
    for item in generate(1500, step=timedelta(hours=6)):
        assert visible_errors(item) == injected(item) - {"duplicate"}, item


def test_all_eight_error_types_appear(sample):
    counts = Counter(error for item in sample for error in injected(item))
    assert set(counts) == set(ERROR_TYPES)
    # Every type needs enough examples to learn from: at least 3% of all errors.
    assert min(counts.values()) >= 0.03 * sum(counts.values()), counts


def test_share_of_claims_with_an_error_is_close_to_25_percent(sample):
    share = sum(item.truth["payload"]["has_error"] for item in sample) / len(sample)
    assert 0.23 < share < 0.27


def test_error_rate_can_be_changed():
    assert not any(injected(item) for item in generate(300, error_rate=0.0))
    # The very first claim cannot be a duplicate, so it must get another error.
    assert all(injected(item) for item in generate(300, error_rate=1.0))


def test_truth_names_real_lines_and_categories(sample):
    for item in sample:
        lines = {line["line_id"] for line in item.claim["service_lines"]}
        for error in item.truth["payload"]["errors"]:
            assert error["line_ids"]
            assert set(error["line_ids"]) <= lines
            assert error["category"] in contracts.categories()


def test_duplicate_is_an_exact_copy_under_a_new_id(sample):
    claims = {item.claim["claim_id"]: item for item in sample}
    duplicates = [item for item in sample if "duplicate" in injected(item)]
    for item in duplicates:
        original = claims[item.truth["payload"]["errors"][0]["detail"]["duplicate_of"]]
        assert not injected(original)
        same = {k: v for k, v in item.claim.items() if k not in ("claim_id", "event_time")}
        assert same == {k: original.claim[k] for k in same}


def test_only_injected_duplicates_look_like_duplicates(sample):
    seen = set()
    for item in sample:
        errors = item.truth["payload"]["errors"]
        patient = item.claim["patient"]["patient_id"]
        for error in errors:
            patient = error["detail"].get("correct_patient_id", patient)
        key = (patient, item.claim["date_of_service"])
        assert (key in seen) == ("duplicate" in injected(item)), item
        seen.add(key)


def test_a_patient_never_changes_payer(sample):
    payers = {}
    for item in sample:
        if "wrong_patient_id" not in injected(item):
            claim = item.claim
            patient = claim["patient"]["patient_id"]
            assert payers.setdefault(patient, claim["payer_id"]) == claim["payer_id"]


def test_same_seed_and_run_id_give_the_same_claims():
    assert generate(200) == generate(200)
    assert generate(5, run_id="a")[0].claim != generate(5, run_id="b")[0].claim


def test_scenario_s1_payer_b_mri_claims_start_without_authorization(sample):
    def mri_claims(payer):
        return [
            item.claim
            for item in sample
            if item.claim["payer_id"] == payer
            and not injected(item)
            and any(x["procedure_code"] in MRI_CODES for x in item.claim["service_lines"])
            and all(x["procedure_code"] != "27447" for x in item.claim["service_lines"])
        ]

    assert len(mri_claims("PAYER-B")) > 20
    assert all(claim["prior_auth"] is None for claim in mri_claims("PAYER-B"))
    assert all(claim["prior_auth"] is not None for claim in mri_claims("PAYER-A"))


def test_scenario_s4_some_clean_claims_arrive_after_61_to_89_days(sample):
    delays = [
        (
            datetime.fromisoformat(item.claim["event_time"]).date()
            - date.fromisoformat(item.claim["date_of_service"])
        ).days
        for item in sample
        if not injected(item)
    ]
    share = sum(61 <= delay <= 89 for delay in delays) / len(delays)
    assert 0.07 < share < 0.13
    assert max(delays) <= 90


def test_scenario_s3_volume_spike_only_changes_its_days():
    spike = {"provider_id": "PRV-03", "factor": 3, "from_day": 10, "to_day": 12}
    generator = make_generator(volume_spikes=[spike])
    assert generator.rate_factor(9) == generator.rate_factor(13) == 1.0
    # PRV-03 has weight 11 of 100, so tripling it adds 22%.
    assert generator.rate_factor(11) == pytest.approx(1.22)
    providers = Counter(
        generator.next(START + timedelta(days=10, seconds=i), 11).claim["provider_id"]
        for i in range(2000)
    )
    assert providers["PRV-03"] / 2000 == pytest.approx(33 / 122, abs=0.04)


def test_some_notes_contradict_the_codes_and_some_are_missing(sample):
    notes = [item for item in sample if item.truth["payload"]["source"] != "duplicate"]
    contradicting = sum(i.truth["payload"]["contradicting_note"] for i in notes) / len(notes)
    missing = sum("clinical_note" not in i.claim for i in notes) / len(notes)
    assert 0.03 < contradicting < 0.07
    assert 0.03 < missing < 0.07


def test_typo_swaps_two_letters():
    changed = add_typo(random.Random(1), "Patient reports pain")
    assert changed != "Patient reports pain"
    assert sorted(changed) == sorted("Patient reports pain")


def test_settings_reject_mistakes():
    with pytest.raises(ValueError, match="error_rate"):
        GeneratorSettings.load(error_rate=1.5)
    with pytest.raises(ValueError, match="unknown error types"):
        GeneratorSettings.load(error_weights={"bad_name": 1})
    spike = {"provider_id": "PRV-99", "factor": 3, "from_day": 1, "to_day": 2}
    with pytest.raises(ValueError, match="PRV-99"):
        GeneratorSettings.load(volume_spikes=[spike])


def test_patient_id_check_digit():
    assert check_digit("7992739871") == 3  # the usual Luhn example
    good = make_patient_id(5521)
    assert is_valid_patient_id(good)
    for position in range(3, len(good)):
        for digit in set("0123456789") - {good[position]}:
            assert not is_valid_patient_id(good[:position] + digit + good[position + 1 :])
    for bad in ("", "PT-", "PT-123", "XX-" + good[3:], "PT-1234567x"):
        assert not is_valid_patient_id(bad)


def test_codes_are_consistent():
    families = {diagnosis.family for diagnosis in DIAGNOSES.values()}
    for procedure in PROCEDURES.values():
        assert procedure.fee > 0
        assert (procedure.families or set()) <= families
    assert [checkup_code(age) for age in (0, 4, 11, 17, 39, 64, 65)] == [
        "99391", "99392", "99393", "99394", "99395", "99396", "99397",
    ]  # fmt: skip


class FakeTime:
    def __init__(self):
        self.value = 0.0

    def now(self):
        return self.value

    def sleep(self, seconds):
        self.value += seconds


class Recorder:
    def __init__(self):
        self.events = []

    def send(self, key, value):
        self.events.append(("claim", key, value))

    def add(self, records):
        self.events.extend(("truth", record["claim_id"], None) for record in records)


def run_recorded(rate=20.0, count=None, duration=None, **overrides):
    recorder, fake = Recorder(), FakeTime()
    counts = run(
        make_generator(**overrides),
        GeneratorSettings.load(**overrides),
        SimClock(START, 0.0),
        recorder,
        recorder,
        rate,
        count=count,
        duration=duration,
        virtual_time=True,
        now=fake.now,
        sleep=fake.sleep,
    )
    return counts, recorder.events


def test_truth_is_saved_before_its_claim_is_sent():
    _, events = run_recorded(count=300)
    saved = set()
    for kind, key, _ in events:
        if kind == "truth":
            saved.add(key)
        else:
            assert key in saved


def test_claims_are_sent_at_the_requested_rate():
    for rate in (20.0, 100.0):
        counts, _ = run_recorded(rate=rate, duration=60.0)
        assert counts.claims == pytest.approx(rate * 60, rel=0.02)


def test_count_is_exact():
    assert run_recorded(count=137)[0].claims == 137


def test_resent_messages_are_identical_to_the_first_one():
    counts, events = run_recorded(count=1000)
    values = {}
    for kind, key, value in events:
        if kind == "claim":
            values.setdefault(key, []).append(value)
    assert counts.resent > 0
    assert sum(len(sent) - 1 for sent in values.values()) == counts.resent
    assert all(len(set(sent)) == 1 for sent in values.values())


def test_virtual_time_makes_a_run_repeatable():
    assert run_recorded(count=200)[1] == run_recorded(count=200)[1]


def test_every_malformed_message_breaks_the_contract():
    good = generate(1)[0].claim
    rng = random.Random(0)
    kinds = set()
    for _ in range(60):
        raw = malformed_message(rng, copy.deepcopy(good))
        try:
            errors = contracts.validation_errors("claim", json.loads(raw))
        except json.JSONDecodeError:
            errors = ["not JSON"]
        assert errors
        kinds.add(errors[0])
    assert len(kinds) == 5


S3 = """id: S3
description: PRV-03 sends 3 times more claims on days 10 to 12
changes: []
generator:
  volume_spikes:
    - {provider_id: PRV-03, factor: 3, from_day: 10, to_day: 12}
"""


def test_scenario_s3_reaches_the_generator(tmp_path):
    (tmp_path / "S3.yaml").write_text(S3, encoding="utf-8")
    changes = scenario_settings("S3", tmp_path)
    settings = GeneratorSettings.load(**changes)
    assert [spike.provider_id for spike in settings.volume_spikes] == ["PRV-03"]
    rng = random.Random(1)
    generator = ClaimGenerator(settings, RandomVisits(rng, 1000).next, rng, "s3")
    assert generator.rate_factor(9) == 1.0
    assert generator.rate_factor(11) > 1.0
    # A path works too.
    assert scenario_settings(str(tmp_path / "S3.yaml")) == changes


def test_scenarios_without_generator_settings_are_refused(tmp_path):
    (tmp_path / "S1.yaml").write_text("id: S1\nchanges: [{payer: PAYER-B}]\n")
    with pytest.raises(ValueError, match="make scenario"):
        scenario_settings("S1", tmp_path)
    (tmp_path / "S9.yaml").write_text("id: S9\ngenerator: {speed: 3}\n")
    with pytest.raises(ValueError, match="speed"):
        scenario_settings("S9", tmp_path)
    with pytest.raises(ValueError, match="no scenario file"):
        scenario_settings("S0", tmp_path)


def test_rate_and_burst_cannot_be_combined():
    with pytest.raises(SystemExit):
        parse_args(["--rate", "5", "--burst"])


class FakeKafka:
    def __init__(self, error=None, unsent=0, full_times=0):
        self.error, self.unsent, self.full_times = error, unsent, full_times
        self.sent = []

    def produce(self, topic, key, value, on_delivery):
        if self.full_times:
            self.full_times -= 1
            raise BufferError
        self.sent.append((topic, key, value))
        on_delivery(self.error, None)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return self.unsent


def test_producer_is_idempotent_and_uses_the_claim_id_as_key():
    assert PRODUCER_CONFIG["acks"] == "all"
    assert PRODUCER_CONFIG["enable.idempotence"] is True
    kafka = FakeKafka(full_times=2)
    producer = ClaimProducer("unused", "claims.submitted", kafka)
    producer.send("C-1", b"{}")
    producer.close()
    assert kafka.sent == [("claims.submitted", b"C-1", b"{}")]
    assert producer.delivered == 1


@pytest.mark.parametrize("kafka", [FakeKafka(error="broker down"), FakeKafka(unsent=3)])
def test_producer_reports_lost_messages(kafka):
    producer = ClaimProducer("unused", "claims.submitted", kafka)
    producer.send("C-1", b"{}")
    with pytest.raises(DeliveryError):
        producer.close()
