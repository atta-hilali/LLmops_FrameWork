"""Compares the challenger with the champion on the same live claims (cahier 9.6).

    python -m pipelines.shadow --champion shield-risk:1 --challenger shield-risk:2

Exit code: 0 the challenger may go on, 1 it may not, 2 there is not enough data.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass

import pandas as pd

MIN_CLAIMS = 200
MIN_DENIED = 30
THRESHOLD = 0.5


@dataclass(frozen=True)
class Quality:
    """Recall and precision of one model. ``None`` means it cannot be calculated."""

    recall: float | None
    precision: float | None


@dataclass(frozen=True)
class Comparison:
    """The result of the comparison. ``passed`` is ``None`` without enough data."""

    champion: Quality
    challenger: Quality
    claims: int
    denied: int
    passed: bool | None
    reason: str


def quality(scores: pd.Series, denied: pd.Series, threshold: float = THRESHOLD) -> Quality:
    """Calculate recall and precision. A score at the threshold predicts a denial."""
    flagged = scores >= threshold
    correct = int((flagged & denied).sum())
    return Quality(
        recall=correct / int(denied.sum()) if denied.any() else None,
        precision=correct / int(flagged.sum()) if flagged.any() else None,
    )


def compare(
    shadow: pd.DataFrame,
    labels: pd.DataFrame,
    champion: str,
    challenger: str,
) -> Comparison:
    """Compare two versions on the claims that both scored and the payer answered.

    Recall and precision must both be at least as good as the champion's.
    Claims without an answer are left out: nobody knows who was right.
    """
    pairs = shadow[
        (shadow["champion_version"] == champion)
        & (shadow["challenger_version"] == challenger)
        & shadow["champion_score"].notna()
        & shadow["challenger_score"].notna()
    ].drop_duplicates("claim_id")
    answers = labels[labels["outcome"].isin(["denied", "paid"])].drop_duplicates("claim_id")
    merged = pairs.merge(answers[["claim_id", "outcome"]], on="claim_id")
    denied = merged["outcome"] == "denied"

    old = quality(merged["champion_score"], denied)
    new = quality(merged["challenger_score"], denied)
    claims, denials = len(merged), int(denied.sum())
    if claims < MIN_CLAIMS or denials < MIN_DENIED:
        reason = (
            f"not enough answers: {claims} claims (at least {MIN_CLAIMS}), "
            f"{denials} denied (at least {MIN_DENIED})"
        )
        return Comparison(old, new, claims, denials, None, reason)

    # A model that flags nothing has no precision, and cannot be better.
    def at_least(value: float | None, reference: float | None) -> bool:
        return value is not None and (reference is None or value >= reference)

    passed = at_least(new.recall, old.recall) and at_least(new.precision, old.precision)
    reason = "equal or better" if passed else "recall or precision is lower"
    return Comparison(old, new, claims, denials, passed, reason)


def main(argv: list[str] | None = None) -> int:
    """Compare the models from the command line."""
    from monitoring.drift.__main__ import read_table, storage_options

    parser = argparse.ArgumentParser(prog="shadow", description="Compare two models")
    parser.add_argument("--champion", required=True, help="for example shield-risk:1")
    parser.add_argument("--challenger", required=True, help="for example shield-risk:2")
    args = parser.parse_args(argv)

    options = storage_options(dict(os.environ))
    shadow = read_table(
        "silver.predictions_shadow",
        [
            "claim_id",
            "champion_version",
            "champion_score",
            "challenger_version",
            "challenger_score",
        ],
        options,
    )
    labels = read_table("gold.labeled_predictions", ["claim_id", "outcome"], options)
    result = compare(shadow, labels, args.champion, args.challenger)

    def show(value: float | None) -> str:
        return "not available" if value is None else f"{value:.3f}"

    print(f"Claims with an answer: {result.claims}, denied: {result.denied}")
    for name, values in (("champion", result.champion), ("challenger", result.challenger)):
        print(f"{name:<11} recall {show(values.recall)}, precision {show(values.precision)}")
    print(f"Result: {result.reason}")
    return 2 if result.passed is None else 0 if result.passed else 1


if __name__ == "__main__":
    sys.exit(main())
