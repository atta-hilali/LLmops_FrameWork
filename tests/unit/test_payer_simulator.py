import copy
import json
import random
from datetime import date, timedelta

import pytest

import contracts
from simulators.claim_generator.codes import PROCEDURES
from simulators.claim_generator.generator import ClaimGenerator, GeneratorSettings
from simulators.claim_generator.visits import RandomVisits, make_patient_id
from simulators.clock import DEFAULT_SIM_START, SimClock
from simulators.payer_simulator.answer_queue import AnswerQueue
from simulators.payer_simulator.rules import (
    RULE_ORDER,
    apply_scenario,
    load_payers,
    load_scenario,
)
from simulators.payer_simulator.simulator import PayerSimulator, dead_letter, load_config

CONFIG = load_config()
START = DEFAULT_SIM_START  # day 1 = 2026-03-01


def make_sim(queue=None, scenarios=(), **overrides):
    config = {**CONFIG, **overrides}
    clock = SimClock(START, real_start=0.0)
    return PayerSimulator(config, clock, queue or AnswerQueue(":memory:"), list(scenarios))


def quiet_sim(**kw):
    return make_sim(random_denial_rate=0.0, wrong_reason_rate=0.0, **kw)


def clean_claim(claim_id="C-1", payer="PAYER-A", service_day=5, submit_day=7, lines=None):
    """A claim that every payer pays at the start."""
    service = START.date() + timedelta(days=service_day - 1)
    submitted = START + timedelta(days=submit_day - 1, hours=10)
    lines = lines or [("99213", 1, 120.0)]
    return {
        "schema_version": "1.0",
        "claim_id": claim_id,
        "event_time": submitted.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "provider_id": "PRV-01",
        "payer_id": payer,
        "patient": {"patient_id": make_patient_id(12345), "age": 54, "plan_type": "PPO"},
        "date_of_service": service.isoformat(),
        "diagnosis_codes": ["M54.50"],
        "service_lines": [
            {"line_id": f"L{i}", "procedure_code": code, "units": units, "charge": charge}
            for i, (code, units, charge) in enumerate(lines, start=1)
        ],
        "prior_auth": None,
        "attachments": [],
    }


def decide(claim, **kw):
    return quiet_sim(**kw).engine.decide(claim)


def test_clean_claim_is_valid_and_paid():
    claim = clean_claim()
    assert contracts.validation_errors("claim", claim) == []
    decision = decide(claim)
    assert decision.claim_status == "PAID"
    assert decision.lines == [{"line_id": "L1", "status": "PAID", "paid": 120.0}]


# --- one test per rule type -----------------------------------------------------------


def _denied_by(decision, line=0):
    return decision.truth_lines[line]["rule_type"], decision.lines[line]


def test_rule_patient_eligibility():
    claim = clean_claim()
    patient_id = claim["patient"]["patient_id"]
    wrong_digit = str((int(patient_id[-1]) + 1) % 10)
    claim["patient"]["patient_id"] = patient_id[:-1] + wrong_digit  # bad check digit
    rule, line = _denied_by(decide(claim))
    assert rule == "patient_eligibility"
    assert (line["status"], line["group_code"], line["carc"]) == ("DENIED", "CO", "31")


def test_rule_filing_deadline():
    rule, line = _denied_by(decide(clean_claim(service_day=1, submit_day=92)))
    assert rule == "filing_deadline" and line["carc"] == "29"
    assert decide(clean_claim(service_day=1, submit_day=91)).claim_status == "PAID"  # 90 days


def test_rule_duplicate_detection():
    sim = quiet_sim()
    first = clean_claim("C-1")
    assert sim.receive(first, START).claim_status == "PAID"
    second = copy.deepcopy(first) | {"claim_id": "C-2"}
    decision = sim.receive(second, START)
    assert decision.truth_lines[0]["rule_type"] == "duplicate_detection"
    assert decision.truth_lines[0]["detail"] == {"duplicate_of": "C-1"}
    assert sim.receive(first, START) is None  # same claim_id again: a repeated message


def test_rule_coverage_by_plan_type(tmp_path):
    rules = tmp_path / "rules"
    rules.mkdir()
    text = (CONFIG["rules_dir"] / "PAYER-A.yaml").read_text()
    (rules / "PAYER-A.yaml").write_text(
        text.replace("params: {not_covered: {}}", 'params: {not_covered: {PPO: ["99213"]}}')
    )
    rule, line = _denied_by(decide(clean_claim(), rules_dir=rules))
    assert rule == "coverage_by_plan_type"
    assert (line["group_code"], line["carc"]) == ("PR", "204")


def test_rule_authorization_required():
    claim = clean_claim(lines=[("72148", 1, 900.0)])
    claim["attachments"] = ["imaging_order"]
    rule, line = _denied_by(decide(claim))  # PAYER-A requires it for MRI
    assert rule == "authorization_required" and line["carc"] == "197"
    service = date.fromisoformat(claim["date_of_service"])
    claim["prior_auth"] = {
        "ref": "AUTH-1",
        "valid_from": (service - timedelta(days=1)).isoformat(),
        "valid_until": service.isoformat(),  # valid on the date of service, inclusive
    }
    assert decide(claim).claim_status == "PAID"
    claim["prior_auth"]["valid_until"] = (service - timedelta(days=1)).isoformat()
    assert decide(claim).truth_lines[0]["detail"] == {"problem": "not_valid_on_service_date"}


def test_payer_b_exempts_mri_at_the_start():
    claim = clean_claim(payer="PAYER-B", lines=[("72148", 1, 900.0)])
    claim["attachments"] = ["imaging_order"]
    assert decide(claim).claim_status == "PAID"


def test_rule_attachment_required():
    claim = clean_claim(lines=[("97110", 2, 130.0)])
    rule, line = _denied_by(decide(claim))
    assert rule == "attachment_required" and line["carc"] == "252"
    claim["attachments"] = ["therapy_plan"]
    assert decide(claim).claim_status == "PAID"


def test_rule_coding_consistency():
    claim = clean_claim(lines=[("87880", 1, 25.0)])  # strep test, back-pain diagnosis
    rule, line = _denied_by(decide(claim))
    assert rule == "coding_consistency" and line["carc"] == "11"


def test_rule_fee_schedule_cap_reduces_the_line():
    claim = clean_claim(lines=[("99213", 1, 300.0), ("85025", 1, 30.0)])
    decision = decide(claim)
    line = decision.lines[0]
    assert decision.truth_lines[0]["rule_type"] == "fee_schedule_cap"
    assert (line["status"], line["paid"], line["carc"]) == ("REDUCED", 120.0, "45")
    assert decision.claim_status == "PARTIAL"


def test_every_rule_type_has_codes_and_three_wordings():
    codes = make_sim().reason_codes
    assert set(codes) == set(RULE_ORDER)
    assert all(len(entry["messages"]) >= 3 for entry in codes.values())


# --- scenarios ------------------------------------------------------------------------


def _mri_claim_on(day, payer="PAYER-B"):
    claim = clean_claim(f"C-{payer}-{day}", payer=payer, service_day=day, submit_day=day,
                        lines=[("72148", 1, 900.0)])  # fmt: skip
    claim["attachments"] = ["imaging_order"]
    return claim


@pytest.mark.parametrize(("day", "denied"), [(9, False), (10, True), (11, True)])
def test_s1_switches_payer_b_mri_on_day_10(day, denied):
    decision = quiet_sim(scenarios=["S1"]).engine.decide(_mri_claim_on(day))
    assert (decision.claim_status == "DENIED") is denied
    if denied:
        assert decision.truth_lines[0]["rule_type"] == "authorization_required"
        assert decision.truth_lines[0]["scenario"] == "S1"


@pytest.mark.parametrize("payer", ["PAYER-A", "PAYER-C", "PAYER-D"])
def test_s1_does_not_change_other_payers(payer):
    without = quiet_sim().engine.decide(_mri_claim_on(12, payer))
    with_s1 = quiet_sim(scenarios=["S1"]).engine.decide(_mri_claim_on(12, payer))
    assert with_s1.truth_lines == without.truth_lines


@pytest.mark.parametrize(("day", "late"), [(9, False), (10, True), (11, True)])
def test_s4_cuts_the_filing_deadline_to_60_days_on_day_10(day, late):
    # The default rule date is the submission date, so the switch follows the day the
    # claim is sent, not the visit 75 days earlier.
    claim = clean_claim(service_day=day - 75, submit_day=day)  # sent 75 days after the visit
    decision = quiet_sim(scenarios=["S4"]).engine.decide(claim)
    assert (decision.truth_lines[0]["rule_type"] == "filing_deadline") is late


def test_s4_with_the_date_of_service_keeps_the_old_deadline_for_old_visits():
    claim = clean_claim(service_day=-65, submit_day=12)  # visit before day 10
    sim = quiet_sim(scenarios=["S4"], rule_date="date_of_service")
    assert sim.engine.decide(claim).claim_status == "PAID"


@pytest.mark.parametrize(("procedure", "diagnosis"), [("97110", "M54.50"), ("93306", "I10")])
@pytest.mark.parametrize(("day", "required"), [(9, True), (10, False), (11, False)])
def test_s5_payer_c_stops_requiring_attachments_on_day_10(day, required, procedure, diagnosis):
    claim = clean_claim(payer="PAYER-C", service_day=day, submit_day=day,
                        lines=[(procedure, 1, 65.0)])  # fmt: skip
    claim["diagnosis_codes"] = [diagnosis]
    decision = quiet_sim(scenarios=["S5"]).engine.decide(claim)
    assert (decision.claim_status == "DENIED") is required
    if required:
        assert decision.truth_lines[0]["rule_type"] == "attachment_required"


def test_s5_removes_the_rule_without_a_new_version():
    payers = load_payers(CONFIG["rules_dir"], 3, 14)
    apply_scenario(payers, load_scenario(CONFIG["scenarios_dir"] / "S5.yaml"), START.date())
    attach = [rule for rule in payers["PAYER-C"].rules if rule.type == "attachment_required"]
    assert len(attach) == 1
    assert attach[0].effective_until == date(2026, 3, 10)


def test_scenario_change_ends_the_old_rule_version():
    payers = load_payers(CONFIG["rules_dir"], 3, 14)
    apply_scenario(payers, load_scenario(CONFIG["scenarios_dir"] / "S1.yaml"), START.date())
    auth = [rule for rule in payers["PAYER-B"].rules if rule.type == "authorization_required"]
    old, new = sorted(auth, key=lambda rule: rule.effective_from)
    assert old.effective_until == new.effective_from == date(2026, 3, 10)
    assert new.id == "B-AUTH@S1"


def test_s3_changes_no_payer_rule_and_names_the_generator_setting():
    scenario = load_scenario(CONFIG["scenarios_dir"] / "S3.yaml")
    assert scenario.changes == ()
    assert scenario.generator["volume_spikes"][0]["factor"] == 3


# --- delays, noise, contract ----------------------------------------------------------


def generated_claims(count, seed=7, error_rate=None):
    settings = GeneratorSettings.load(seed=seed, error_rate=error_rate)
    rng = random.Random(f"{seed}:test")
    generator = ClaimGenerator(settings, RandomVisits(rng).next, rng, "test")
    now = START
    for _ in range(count):
        yield generator.next(now, 1)
        now += timedelta(minutes=5)


def test_delays_stay_within_3_to_14_days():
    sim = make_sim()
    delays = [sim.receive(g.claim, START).delay_days for g in generated_claims(2000)]
    assert min(delays) >= 3 and max(delays) <= 14
    assert max(delays) - min(delays) > 8  # the range is really used


def test_noise_rates_over_a_large_seeded_sample():
    sim = make_sim()
    claims = random_denials = denied_lines = wrong = 0
    for i in range(20000):
        claim = clean_claim(f"C-{i}", lines=[("99213", 1, 120.0), ("85025", 1, 30.0)])
        decision = sim.engine.decide(claim)
        claims += 1
        random_denials += any(t["noise"] == "random_denial" for t in decision.truth_lines)
    for generated in generated_claims(20000, seed=11, error_rate=0.6):
        decision = sim.engine.decide(generated.claim)
        for truth in decision.truth_lines:
            if truth["status"] == "DENIED" and truth["noise"] != "random_denial":
                denied_lines += 1
                wrong += truth["noise"] == "wrong_reason"
    assert random_denials / claims == pytest.approx(0.02, abs=0.004)
    assert denied_lines > 5000
    assert wrong / denied_lines == pytest.approx(0.03, abs=0.007)


def test_noisy_answer_is_marked_in_the_truth_and_shows_other_codes():
    sim = make_sim(wrong_reason_rate=1.0, random_denial_rate=0.0)
    claim = clean_claim(lines=[("87880", 1, 25.0)])
    decision = sim.engine.decide(claim)
    truth = decision.truth_lines[0]
    assert truth["rule_type"] == "coding_consistency" and truth["noise"] == "wrong_reason"
    assert decision.lines[0]["carc"] != "11"


def test_every_answer_validates_against_the_shared_contract():
    sim = make_sim()
    end = START + timedelta(days=30)
    for generated in generated_claims(3000, error_rate=0.5):
        sim.receive(generated.claim, START)
    answers = []
    while batch := sim.due_answers(end):  # at most 1000 per call
        answers.extend(batch)
        sim.queue.mark_sent([claim_id for claim_id, _, _ in batch], end)
    assert len(answers) == sim.queue.counts()["claims_in"] > 2900  # some messages are resent
    assert sim.queue.counts()["waiting"] == 0
    for _, response, truth in answers:
        assert contracts.validation_errors("response", response) == []
        assert truth["record_type"] == "payer_outcome"
        assert truth["event_time"] == response["event_time"]


def test_without_noise_the_payer_agrees_with_the_generator_truth():
    """At the start, clean claims are paid and every injected error is denied or reduced."""
    sim = quiet_sim()
    for generated in generated_claims(3000, seed=3, error_rate=0.5):
        decision = sim.receive(generated.claim, START)
        if decision is None:
            continue  # a resent message
        errors = generated.truth["payload"]["errors"]
        error_lines = {line_id for error in errors for line_id in error["line_ids"]}
        for truth in decision.truth_lines:
            assert (truth["status"] != "PAID") is (truth["line_id"] in error_lines), (
                generated.claim["claim_id"],
                generated.truth["payload"]["errors"],
                truth,
            )


# --- queue, release, dead letters -----------------------------------------------------


def test_answer_is_released_at_its_due_time_with_that_event_time():
    sim = quiet_sim()
    decision = sim.receive(clean_claim(), START)
    due = START + timedelta(days=decision.delay_days)
    assert sim.due_answers(due - timedelta(seconds=1)) == []
    [(claim_id, response, truth)] = sim.due_answers(due)
    assert claim_id == "C-1"
    assert response["event_time"] == due.strftime("%Y-%m-%dT%H:%M:%SZ")
    assert truth["payload"]["decided_sim_day"] == 1


def test_queue_survives_a_restart(tmp_path):
    path = tmp_path / "queue.sqlite"
    first = quiet_sim(queue=AnswerQueue(path))
    first.receive(clean_claim(), START)
    first.queue.close()
    second = quiet_sim(queue=AnswerQueue(path))
    assert second.queue.counts() == {"claims_in": 1, "answers_out": 0, "waiting": 1}
    assert second.receive(clean_claim(), START) is None  # not decided twice
    [(claim_id, _, _)] = second.due_answers(START + timedelta(days=15))
    second.queue.mark_sent([claim_id], START + timedelta(days=15))
    assert second.queue.counts() == {"claims_in": 1, "answers_out": 1, "waiting": 0}


@pytest.mark.parametrize(
    "raw",
    [
        b"{not json",
        json.dumps({"claim_id": "C-1"}).encode(),
        json.dumps(clean_claim(payer="PAYER-Z")).encode(),
    ],  # fmt: skip
)
def test_invalid_claims_get_reasons_and_a_valid_dead_letter(raw):
    sim = quiet_sim()
    claim, reasons = sim.validate(raw)
    assert claim is None and reasons
    letter = dead_letter(reasons, "claims.submitted", 2, 41, "C-1", raw)
    assert contracts.validation_errors("dlq", letter) == []


def test_every_payer_in_the_generator_has_a_rules_file():
    settings = GeneratorSettings.load()
    assert set(settings.payer_weights) == set(make_sim().engine.payers)


def test_rules_read_the_generator_codes():
    assert PROCEDURES["72148"].requires_auth  # the rules files rely on codes.py
