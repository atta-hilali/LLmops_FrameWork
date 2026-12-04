"""Sends test feedback for saved predictions, then prints what SS5 should produce.

Each prediction gets 3 decisions with different times. They are sent in random
order, some of them twice, with some unreadable messages. The same predictions
always get the same messages.

Usage: python send_test_feedback.py PREDICTIONS MESSAGES_PER_SECOND
"""

from __future__ import annotations

import json
import os
import random
import sys
import time

from monitoring.drift.__main__ import read_table, storage_options
from simulators.claim_generator.producer import ClaimProducer, encode

TOPIC = "review.feedback"
MALFORMED = 5


def main() -> None:
    """Send the messages."""
    count, rate = int(sys.argv[1]), float(sys.argv[2])
    saved = read_table(
        "silver.predictions", ["prediction_id", "claim_id"], storage_options(dict(os.environ))
    )
    chosen = saved.sort_values("claim_id").head(count).to_dict("records")
    if len(chosen) < count:
        raise SystemExit(f"there are only {len(chosen)} predictions")

    rng = random.Random(42)
    messages, expected = [], {}
    for prediction in chosen:
        decisions = ["accepted", "edited", "rejected"]
        rng.shuffle(decisions)
        for minute, decision in enumerate(decisions):
            edited = decision == "edited"
            messages.append(
                {
                    "schema_version": "1.0",
                    "feedback_id": f"F-{prediction['prediction_id']}-{minute}",
                    "prediction_id": prediction["prediction_id"],
                    "claim_id": prediction["claim_id"],
                    "event_time": f"2026-03-05T10:{minute:02d}:00Z",
                    "reviewer_id": "SIM",
                    "decision": decision,
                    "corrected_category": "coding" if edited else None,
                    "corrected_reason": "Test correction" if edited else None,
                    "comment": None,
                }
            )
        expected[prediction["prediction_id"]] = decisions[-1]

    different = len(messages)
    to_send = messages + rng.sample(messages, k=different // 5)
    rng.shuffle(to_send)
    producer = ClaimProducer(os.environ["KAFKA_BOOTSTRAP_SERVERS"], TOPIC)
    for message in to_send:
        producer.send(message["claim_id"], encode(message))
        time.sleep(1 / rate)
    for number in range(MALFORMED):
        producer.send(f"BAD-{number}", b'{"feedback_id": "F-bad", "decision": ')
    producer.close()
    print(
        "EXPECTED "
        + json.dumps({"feedback": different, "malformed": MALFORMED, "decisions": expected})
    )


if __name__ == "__main__":
    main()
