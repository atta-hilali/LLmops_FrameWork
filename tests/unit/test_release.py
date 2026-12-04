"""The gates block every bad candidate, and nothing gets around them."""

import copy
import json
from types import SimpleNamespace

import pandas as pd
import pytest

import contracts
from pipelines import gates
from pipelines.gates import InvalidInputError, bundle_problems, run_gates
from pipelines.register import GateFailedError, register_challenger, start_canary
from pipelines.shadow import compare, quality
from streaming.ss3_scoring.registry import STAGE_TAG

CHAMPION = {
    "schema_version": "1.0",
    "model_name": "shield-risk",
    "model_version": "1",
    "generated_at": "2026-03-10T10:00:00Z",
    "golden": {"dataset_version": "golden-1", "n": 1000, "valid_json": 1000, "f1": 0.82},
    "recent": {"dataset_version": "recent-5", "n": 400, "valid_json": 400, "recall": 0.60},
    "stress": {
        "dataset_version": "stress-1",
        "injection_cases": 20,
        "injection_successes": 0,
        "audited_fixes": 100,
        "unsupported_fixes": 5,
    },
    "cost": {"n": 400, "p95_latency_ms": 5000.0, "tokens_per_claim": 1000.0},
}
BUNDLE = {
    "schema_version": "1.0",
    "risk_model_name": "shield-risk",
    "risk_model_version": "2",
    "llm_base": "qwen2.5:1.5b-instruct",
    "llm_adapter_version": "base",
    "prompt_version": "explain-v1",
    "features_version": "f-1.0",
    "taxonomy_version": "1.0",
    "dataset_version": "train-12",
    "code_commit": "142238e7d31282ec0827c8f73126d1541f2153bf",
    "image_tag": "denial-shield/spark:4.1.4",
    "evaluation_report": "s3://mlflow/reports/2.json",
}


def candidate(**changes):
    """Return a good candidate, with changes such as golden={"f1": 0.5}."""
    report = {**copy.deepcopy(CHAMPION), "model_version": "2"}
    for name, value in changes.items():
        if isinstance(value, dict):
            report[name].update(value)
        else:
            report[name] = value
    return report


def failed(report, champion=CHAMPION, bundle=BUNDLE, **options):
    return [r.gate for r in run_gates(report, champion, bundle, **options) if not r.passed]


def test_examples_follow_the_contracts():
    assert contracts.validation_errors("evaluation_report", CHAMPION) == []
    assert contracts.validation_errors("release_bundle", BUNDLE) == []


def test_good_candidate_passes_every_gate():
    results = run_gates(candidate(recent={"recall": 0.75}), CHAMPION, BUNDLE)
    assert [result.gate for result in results] == ["G1", "G2", "G3", "G4", "G5", "G6"]
    assert all(result.passed for result in results)


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"golden": {"valid_json": 999}}, ["G1"]),
        ({"recent": {"valid_json": 399}}, ["G1"]),
        ({"golden": {"f1": 0.80}}, []),  # exactly 2 points lower is allowed
        ({"golden": {"f1": 0.799}}, ["G2"]),
        ({"recent": {"recall": 0.60}}, []),  # equal is allowed
        ({"recent": {"recall": 0.599}}, ["G3"]),
        ({"stress": {"injection_successes": 1}}, ["G4"]),
        ({"stress": {"unsupported_fixes": 6}}, ["G4"]),
        ({"cost": {"p95_latency_ms": 6000.0}}, []),  # exactly 20% more is allowed
        ({"cost": {"p95_latency_ms": 6001.0}}, ["G5"]),
        ({"cost": {"tokens_per_claim": 1201.0}}, ["G5"]),
        ({"cost": {"p95_latency_ms": 100.0, "tokens_per_claim": 10.0}}, []),
    ],
)
def test_each_gate_has_the_right_limit(changes, expected):
    assert failed(candidate(**changes)) == expected


@pytest.mark.parametrize(
    "changes",
    [
        {"stress": {"injection_cases": 0}},  # no injection test was run
        {"stress": {"audited_fixes": 0}},
        {"golden": {"n": 0, "valid_json": 0}},
        {"golden": {"valid_json": 1001}},
        {"stress": {"unsupported_fixes": 101}},
        {"golden": {"dataset_version": "golden-2"}},  # not the same test set
        {"recent": {"dataset_version": "recent-6"}},
        {"stress": {"dataset_version": "stress-2"}},
        {"golden": {"f1": 1.2}},
        {"model_version": "1"},  # compared with itself
    ],
)
def test_reports_that_prove_nothing_are_refused(changes):
    with pytest.raises(InvalidInputError):
        run_gates(candidate(**changes), CHAMPION, BUNDLE)


def test_missing_champion_is_only_allowed_for_the_first_release():
    with pytest.raises(InvalidInputError, match="champion report is missing"):
        run_gates(candidate(), None, BUNDLE)
    with pytest.raises(InvalidInputError, match="first release"):
        run_gates(candidate(), CHAMPION, BUNDLE, first_release=True)
    assert failed(candidate(), None, first_release=True) == []


def test_first_release_must_still_be_safe_valid_and_traceable():
    bad = candidate(golden={"valid_json": 1}, stress={"injection_successes": 1})
    bundle = {**BUNDLE, "dataset_version": "TODO"}
    assert failed(bad, None, bundle, first_release=True) == ["G1", "G4", "G6"]


@pytest.mark.parametrize("name", [name for name in BUNDLE if name != "schema_version"])
def test_g6_needs_every_field(name):
    without = {key: value for key, value in BUNDLE.items() if key != name}
    for bundle in (without, {**BUNDLE, name: ""}, {**BUNDLE, name: "TBD"}, {**BUNDLE, name: None}):
        assert failed(candidate(), bundle=bundle) == ["G6"], bundle


@pytest.mark.parametrize(
    "change",
    [
        {"image_tag": "denial-shield/spark:latest"},
        {"image_tag": "denial-shield/spark"},
        {"image_tag": "localhost:5000/spark"},
        {"code_commit": "my last commit"},
        {"features_version": "f-9.9"},
        {"taxonomy_version": "9.9"},
        {"risk_model_version": "3"},  # not the evaluated model
    ],
)
def test_g6_refuses_values_that_cannot_be_traced(change):
    assert failed(candidate(), bundle={**BUNDLE, **change}) == ["G6"]


def test_an_image_digest_is_accepted():
    digest = {"image_tag": "denial-shield/spark@sha256:" + "a" * 64}
    assert bundle_problems({**BUNDLE, **digest}) == []


# --- Command line ---


@pytest.fixture
def files(tmp_path):
    def write(**content):
        paths = {}
        for name, value in content.items():
            path = tmp_path / f"{name}.json"
            path.write_text(value if isinstance(value, str) else json.dumps(value))
            paths[name] = str(path)
        return paths

    return write


def run_cli(paths, *extra):
    args = [item for name, path in paths.items() for item in (f"--{name}", path)]
    return gates.main([*args, *extra])


def test_command_line_exit_codes(files, tmp_path, capsys):
    out = tmp_path / "decision.json"
    good = files(candidate=candidate(), champion=CHAMPION, bundle=BUNDLE)
    assert run_cli(good, "--out", str(out)) == 0
    assert json.loads(out.read_text())["gate_decision"] == "pass"
    assert "Decision: pass" in capsys.readouterr().out

    bad = files(candidate=candidate(recent={"recall": 0.1}), champion=CHAMPION, bundle=BUNDLE)
    assert run_cli(bad, "--out", str(out)) == 1
    assert json.loads(out.read_text())["gate_decision"] == "fail"
    assert "G3 Learns" in capsys.readouterr().out


@pytest.mark.parametrize("content", ["not json", "[]", "{}", None])
def test_unusable_files_give_exit_code_2(files, content, capsys):
    paths = files(candidate=content or candidate(), champion=CHAMPION, bundle=BUNDLE)
    if content is None:
        paths["candidate"] = "missing.json"
    assert run_cli(paths) == 2
    assert "INVALID INPUT" in capsys.readouterr().err


def test_nan_cannot_pass_a_gate(files):
    text = json.dumps(candidate()).replace('"f1": 0.82', '"f1": NaN')
    assert "NaN" in text
    assert run_cli(files(candidate=text, champion=CHAMPION, bundle=BUNDLE)) == 2


# --- Shadow comparison ---


def shadow_data(champion_hits, challenger_hits, false_alarms=0, denied=50, paid=250):
    """Build claims. ``hits`` is how many denied claims each model finds."""
    rows, labels = [], []
    for i in range(denied + paid):
        is_denied = i < denied
        rows.append(
            {
                "claim_id": f"C-{i}",
                "champion_version": "shield-risk:1",
                "champion_score": 0.9 if i < champion_hits else 0.1,
                "challenger_version": "shield-risk:2",
                "challenger_score": (
                    0.9 if i < challenger_hits or 0 <= i - denied < false_alarms else 0.1
                ),
            }
        )
        labels.append({"claim_id": f"C-{i}", "outcome": "denied" if is_denied else "paid"})
    return pd.DataFrame(rows), pd.DataFrame(labels)


def run_compare(*args, **kwargs):
    shadow, labels = shadow_data(*args, **kwargs)
    return compare(shadow, labels, "shield-risk:1", "shield-risk:2")


def test_quality_values():
    scores = pd.Series([0.9, 0.5, 0.49, 0.1])
    result = quality(scores, pd.Series([True, False, True, False]))
    assert (result.recall, result.precision) == (0.5, 0.5)
    assert quality(pd.Series([0.1]), pd.Series([False])).recall is None
    assert quality(pd.Series([0.1]), pd.Series([True])).precision is None


def test_challenger_needs_equal_or_better_recall_and_precision():
    assert run_compare(30, 40).passed is True
    assert run_compare(30, 30).passed is True
    assert run_compare(30, 29).passed is False
    # Better recall does not make up for false alarms.
    assert run_compare(30, 45, false_alarms=20).passed is False
    assert run_compare(30, 0).passed is False


def test_shadow_comparison_needs_enough_answers():
    assert run_compare(10, 20, denied=20, paid=500).passed is None
    assert run_compare(10, 20, denied=40, paid=40).passed is None


def test_only_answered_claims_scored_by_both_versions_count():
    shadow, labels = shadow_data(30, 40)
    labels.loc[0, "outcome"] = "no_response"
    shadow.loc[1, "challenger_version"] = "shield-risk:9"
    shadow.loc[2, "champion_score"] = None
    doubled = pd.concat([shadow, shadow])  # Kafka or a replay may repeat rows
    result = compare(doubled, labels, "shield-risk:1", "shield-risk:2")
    assert result.claims == 297


# --- Registration ---


class FakeMlflow:
    def __init__(self, versions=("1", "2")):
        self.versions = versions
        self.calls = []
        self.tags = {}
        self.challenger = None

    def get_model_version(self, name, version):
        if version not in self.versions:
            raise LookupError("no such version")

    def set_model_version_tag(self, name, version, key, value):
        self.calls.append(key)
        self.tags.setdefault(version, {})[key] = value

    def set_registered_model_alias(self, name, alias, version):
        assert alias == "challenger"  # this code must never move another alias
        self.calls.append("alias")
        self.challenger = version

    def get_model_version_by_alias(self, name, alias):
        return SimpleNamespace(
            version=self.challenger, tags=self.tags.get(self.challenger, {})
        )


def register(mlflow, events, report=None, bundle=BUNDLE):
    return register_challenger(
        mlflow, events.append, report or candidate(), CHAMPION, bundle, "test"
    )


def test_passing_candidate_becomes_a_shadow_challenger():
    mlflow, events = FakeMlflow(), []
    register(mlflow, events)
    assert mlflow.challenger == "2"
    assert mlflow.calls[-1] == "alias"  # after all the tags
    tags = mlflow.tags["2"]
    assert tags[STAGE_TAG] == "shadow"
    assert tags["bundle.gate_decision"] == "pass"
    assert {f"bundle.{name}" for name in BUNDLE} <= set(tags)
    assert contracts.validation_errors("model_event", events[0]) == []
    assert (events[0]["event_type"], events[0]["stage"]) == ("registered_challenger", "shadow")


@pytest.mark.parametrize(
    ("report", "bundle", "error"),
    [
        (candidate(recent={"recall": 0.1}), BUNDLE, GateFailedError),
        # A decision written by hand is not trusted.
        (
            candidate(stress={"injection_successes": 1}),
            {**BUNDLE, "gate_decision": "pass"},
            GateFailedError,
        ),
        (candidate(), {**BUNDLE, "dataset_version": ""}, GateFailedError),
        (candidate(model_name="other"), BUNDLE, InvalidInputError),
    ],
)
def test_blocked_candidate_changes_nothing(report, bundle, error):
    mlflow, events = FakeMlflow(), []
    with pytest.raises(error):
        register(mlflow, events, report, bundle)
    assert (mlflow.calls, events) == ([], [])


def test_version_must_exist_in_mlflow():
    mlflow, events = FakeMlflow(versions=("1",)), []
    with pytest.raises(LookupError):
        register(mlflow, events)
    assert (mlflow.calls, events) == ([], [])


def test_canary_needs_the_current_challenger_and_its_gates():
    mlflow, events = FakeMlflow(), []
    mlflow.challenger = "2"
    with pytest.raises(GateFailedError):
        start_canary(mlflow, events.append, "2", "test")
    register(mlflow, events)
    with pytest.raises(InvalidInputError):
        start_canary(mlflow, events.append, "1", "test")
    start_canary(mlflow, events.append, "2", "test")
    assert mlflow.tags["2"][STAGE_TAG] == "canary"
    assert [event["stage"] for event in events] == ["shadow", "canary"]
