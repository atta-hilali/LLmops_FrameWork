# Review screen and simulated reviewer (Person B)

**Screen** (`app.py`, http://localhost:8501, `make review`): lists the predictions
with `risk_level = high` or `abstained = true` that have no decision yet, with the
LLM's explanation. Accept, reject, or edit the category and reason. Each decision is
sent to `review.feedback` (key `claim_id`); SS5 saves it.

- The same click gives the same `feedback_id` (UUID5 of the prediction, reviewer,
  decision and correction), so a double click makes one record. A new decision gets
  a new ID and a later `event_time` (the simulated clock), so SS5 keeps it.
- It reads the lake only, never the truth bucket.

**Simulated reviewer** (`reviewer.py`, `reviewer_id = SIM`): decides on the queue
every 10 s from the payer's answer that SS4 saved: denied with the predicted
category: accepted; another category: edited; paid: rejected. It skips 20% of the
claims, like a busy human.
