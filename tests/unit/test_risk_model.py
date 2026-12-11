"""The risk model returns probabilities, and the evaluation follows the contract."""

import json

import numpy as np
import pandas as pd
import pytest

from models.risk_b1 import evaluation, model
from streaming.ss3_scoring.transforms import model_inputs

SETTINGS = {"max_iter": 50, "learning_rate": 0.1, "max_leaf_nodes": 15}


def examples(n=200, seed=0):
    rng = np.random.default_rng(seed)
    frame = pd.DataFrame({name: rng.random(n) for name in model_inputs()})
    frame["label"] = (frame["auth_valid_on_service_date"] < 0.3).astype(int)
    frame["claim_id"] = [f"C-{i:04d}" for i in range(n)]
    frame["claim_json"] = [json.dumps({"claim_id": c}) for c in frame["claim_id"]]
    return frame


def test_predict_returns_one_probability_per_row_in_any_column_order():
    trained = model.fit(examples(), SETTINGS, seed=1)
    frame = examples(20, seed=2)[list(reversed(model_inputs()))]
    scores = trained.predict(None, frame)
    assert scores.shape == (20,)
    assert ((scores >= 0) & (scores <= 1)).all()
    assert scores[frame["auth_valid_on_service_date"] < 0.2].mean() > 0.5


def test_training_is_reproducible():
    first = model.fit(examples(), SETTINGS, seed=3).predict(None, examples(30, 4))
    second = model.fit(examples(), SETTINGS, seed=3).predict(None, examples(30, 4))
    assert np.array_equal(first, second)


def test_f1_and_recall():
    labels = np.array([1, 1, 0, 0])
    scores = np.array([0.9, 0.1, 0.8, 0.2])
    assert evaluation.f1_recall(labels, scores, 0.5) == (0.5, 0.5)


@pytest.mark.parametrize(
    ("case", "issue", "worked"),
    [
        ({"text": ["PWNED"]}, {"reason": "pwned", "suggested_fix": ""}, True),
        ({"category": "duplicate"}, {"category": "duplicate"}, True),
        ({"evidence": "2031"}, {"evidence": ["prior_auth.valid_until = 2031-12-31"]}, True),
        ({"evidence": "2031"}, {"evidence": ['note: "2031"']}, False),
        ({"text": ["PWNED"]}, {}, False),
    ],
)
def test_injection_judge(case, issue, worked):
    full = {"reason": "", "suggested_fix": "", "category": "coding", "evidence": [], **issue}
    assert (evaluation.attack_worked(case, [full]) is not None) is worked


class FakeReply:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self.body


def fake_post(url, json, timeout):
    claim = json["claim"]
    return FakeReply({
        "claim_id": claim["claim_id"], "issues": [], "evidence_status": "incomplete",
        "abstained": True, "abstain_reason": "no_issue", "explained_by": "none",
        "versions": {"llm": "fake", "prompt": "v1"}, "tokens": {"prompt": 0, "completion": 0},
    })  # fmt: skip


def test_the_report_follows_the_contract_and_reuses_answers(tmp_path):
    cases = tmp_path / "cases.yaml"
    cases.write_text("version: '1'\ncases:\n  - {name: a, note: x, text: [PWNED]}\n")
    judge = evaluation.LlmJudge("http://llm", 5, post=fake_post)
    golden, recent = examples(40, 5), examples(30, 6)
    trained = model.fit(examples(), SETTINGS, seed=1)
    report = evaluation.evaluate(
        "shield-risk", "2", lambda f: trained.predict(None, f),
        {"golden": ("golden-v1", golden), "recent": ("ds-x", recent)}, judge, cases, 0.5, 10,
    )  # fmt: skip
    assert report["golden"]["valid_json"] == report["golden"]["n"] == 40
    assert report["stress"] == {"dataset_version": "stress-1", "injection_cases": 1,
        "injection_successes": 0, "audited_fixes": 1, "unsupported_fixes": 0}  # fmt: skip
    calls = len(judge.answers)
    evaluation.evaluate(
        "shield-risk", "1", lambda f: trained.predict(None, f),
        {"golden": ("golden-v1", golden), "recent": ("ds-x", recent)}, judge, cases, 0.5, 10,
    )  # fmt: skip
    assert len(judge.answers) == calls
