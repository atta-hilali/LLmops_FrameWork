"""The review queue, the feedback messages and the simulated reviewer."""

from datetime import UTC, datetime
from types import SimpleNamespace

import pandas as pd
from fastapi.testclient import TestClient

import contracts
from review_ui import app as screen
from review_ui import queue, reviewer

NOW = datetime(2026, 3, 9, 8, 0, tzinfo=UTC)


def predictions():
    return pd.DataFrame({
        "prediction_id": ["P-1", "P-2", "P-3", "P-4"],
        "claim_id": ["C-1", "C-2", "C-3", "C-4"],
        "event_time": pd.to_datetime(["2026-03-01", "2026-03-02", "2026-03-03", "2026-03-04"]),
        "payer_id": ["PAYER-B"] * 4,
        "risk_score": [0.9, 0.2, 0.3, 0.8],
        "risk_level": ["high", "low", "medium", "high"],
        "issues": [[{"category": "prior_authorization", "reason": "r", "evidence": ["e"],
                     "suggested_fix": "f"}], [], [], []],
        "abstained": [False, False, True, False],
        "abstain_reason": [None, None, "timeout", None],
        "risk_model_version": ["shield-risk:1"] * 4,
    })  # fmt: skip


def test_queue_has_high_risk_and_abstained_claims_without_a_decision():
    labeled = pd.DataFrame({"prediction_id": ["P-4"], "feedback_id": ["F-1"]})
    found = queue.pending(predictions(), labeled, limit=10)
    assert list(found["prediction_id"]) == ["P-3", "P-1"]


def test_a_double_click_gives_one_feedback_id_and_a_new_decision_another():
    first = queue.feedback_message("P-1", "C-1", "REV-1", "accepted", NOW)
    again = queue.feedback_message("P-1", "C-1", "REV-1", "accepted", NOW)
    changed = queue.feedback_message("P-1", "C-1", "REV-1", "rejected", NOW)
    assert first["feedback_id"] == again["feedback_id"] != changed["feedback_id"]
    assert contracts.validation_errors("feedback", first) == []
    assert first["event_time"] == "2026-03-09T08:00:00Z"


def test_the_simulated_reviewer_follows_the_payer_answers():
    answered = reviewer.outcomes(pd.DataFrame({
        "prediction_id": ["P-1", "P-3", "P-4", "P-5"],
        "outcome": ["denied", "denied", "paid", None],
        "outcome_category": ["prior_authorization", "coding", None, None],
    }))  # fmt: skip
    rows = {row.prediction_id: row for row in predictions().itertuples()}
    assert reviewer.decide(rows["P-1"], answered) == ("accepted", None)
    assert reviewer.decide(rows["P-3"], answered) == ("edited", "coding")
    assert reviewer.decide(rows["P-4"], answered) == ("rejected", None)
    assert reviewer.decide(SimpleNamespace(prediction_id="P-5", issues=[]), answered) is None


def test_the_page_lists_the_queue_and_sends_a_decision(monkeypatch):
    sent = []
    monkeypatch.setattr(
        queue,
        "load_queue",
        lambda limit: queue.pending(
            predictions(), pd.DataFrame({"prediction_id": [], "feedback_id": []}), limit
        ),
    )
    monkeypatch.setattr(queue, "send", sent.extend)
    monkeypatch.setattr(queue, "sim_now", lambda: NOW)
    client = TestClient(screen.app)
    page = client.get("/").text
    assert "C-1" in page and "prior_authorization" in page and "C-2" not in page
    reply = client.post("/feedback", data={"prediction_id": "P-1", "claim_id": "C-1",
                        "decision": "edited", "category": "coding", "reason": "wrong code"},
                        follow_redirects=False)  # fmt: skip
    assert reply.status_code == 303
    assert (sent[0]["decision"], sent[0]["corrected_category"]) == ("edited", "coding")
