"""The training examples use the features as SS3 saw them, and the golden set is frozen."""

import pytest
from lake_data import claim, response, save_claims, save_responses

from models.risk_b1.datasets import build_examples, make_datasets
from streaming.ss3_scoring.transforms import model_inputs


@pytest.fixture
def answered(spark, lake):
    """Four days of MRI claims for PAYER-B. Each is denied 2 days later."""
    claims = [
        claim(f"C-{day}{n}", f"2026-03-{day:02d}T{8 + n:02d}:00:00Z", patient=f"PT-{day}{n}")
        for day in range(1, 11)
        for n in range(3)
    ]
    save_claims(spark, *claims)
    save_responses(
        spark,
        *[
            response(c["claim_id"], f"2026-03-{int(c['claim_id'][2:-1]) + 2:02d}T00:00:00Z",
                     {"L1": "DENIED"})
            for c in claims
            if int(c["claim_id"][2:-1]) <= 8
        ],
    )  # fmt: skip


def test_examples_have_every_model_input_and_no_future_answer(spark, answered):
    examples = {row["claim_id"]: row for row in build_examples(spark).collect()}
    assert set(examples) == {f"C-{day}{n}" for day in range(1, 9) for n in range(3)}
    for row in examples.values():
        assert all(row[name] is not None for name in model_inputs())
        assert row["label"] == 1
    # Day 1: nothing was answered yet. Day 5: the denials of days 1 to 2 are known.
    assert examples["C-10"]["payer_proc_denial_rate_7d"] == 0.0
    assert examples["C-50"]["payer_proc_denial_rate_7d"] == 1.0
    assert examples["C-50"]["avg_days_to_answer_7d"] == pytest.approx(1.625, abs=0.05)


def test_the_golden_set_is_frozen_and_never_trained_on(spark, answered, tmp_path):
    settings = {"root": str(tmp_path), "recent_days": 2, "golden_share": 0.3, "golden_max": 10,
                "golden_version": "golden-test", "min_train": 1, "seed": 1}  # fmt: skip
    first = make_datasets(spark, settings)
    second = make_datasets(spark, settings)
    assert len(first.golden) > 0
    assert sorted(first.golden["claim_id"]) == sorted(second.golden["claim_id"])
    assert not set(first.golden["claim_id"]) & set(first.train["claim_id"])
    assert not set(first.recent["claim_id"]) & set(first.train["claim_id"])
    assert first.version == second.version and first.version.startswith("ds-")
