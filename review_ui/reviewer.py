"""The simulated reviewer (reviewer_id = SIM): decides on the review queue by itself.

    python -m review_ui.reviewer --interval 10

It decides like a reviewer who knows how the payer answered, from the outcome SS4
saved in gold.labeled_predictions (never from the truth bucket):
- denied with the predicted category: accepted;
- denied with another category: edited to the payer's category;
- paid: rejected (a false alarm).
A prediction without an answer yet waits. A share of decisions is skipped, like a
busy human.
"""

from __future__ import annotations

import argparse
import logging
import random
import time
from typing import Any

import pandas as pd

from review_ui import queue

log = logging.getLogger("reviewer")
REVIEWER_ID = "SIM"


def outcomes(labeled: pd.DataFrame) -> dict[str, tuple[str, str | None]]:
    """Return (outcome, category) of each prediction the payer answered."""
    answered = labeled[labeled["outcome"].isin(["denied", "paid"])]
    return {row.prediction_id: (row.outcome, row.outcome_category) for row in answered.itertuples()}


def decide(row: Any, answered: dict[str, tuple[str, str | None]]) -> tuple[str, str | None] | None:
    """Return (decision, corrected category), or None while the answer is unknown."""
    if row.prediction_id not in answered:
        return None
    outcome, actual = answered[row.prediction_id]
    if outcome == "paid":
        return "rejected", None
    issues = row.issues if row.issues is not None else []
    predicted = issues[0]["category"] if len(issues) else None
    if predicted == actual:
        return "accepted", None
    return "edited", actual or "unknown"


def review_once(rng: random.Random, skip_share: float, limit: int) -> int:
    """Decide on the queue once. Return the number of decisions sent."""
    rows = queue.load_queue(limit)
    if rows.empty:
        return 0
    labeled = queue.read_table(
        "gold.labeled_predictions", ["prediction_id", "outcome", "outcome_category"]
    )
    answered = outcomes(labeled)
    now = queue.sim_now()
    messages = []
    for row in rows.itertuples():
        choice = decide(row, answered)
        if choice is None or rng.random() < skip_share:
            continue
        decision, category = choice
        reason = f"The payer denied it for {category}." if category else None
        messages.append(
            queue.feedback_message(
                row.prediction_id, row.claim_id, REVIEWER_ID, decision, now, category, reason
            )
        )
    if messages:
        queue.send(messages)
    return len(messages)


def main(argv: list[str] | None = None) -> None:
    """Review the queue again and again."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(prog="reviewer")
    parser.add_argument("--interval", type=float, default=10.0)
    parser.add_argument("--skip-share", type=float, default=0.2)
    parser.add_argument("--limit", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)
    rng = random.Random(args.seed)
    while True:
        try:
            log.info("sent %d decisions", review_once(rng, args.skip_share, args.limit))
        except Exception:
            log.exception("review failed; trying again")
        if args.once:
            return
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
