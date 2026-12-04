"""Turns measurements into alerts, and decides when to retrain (cahier 8.3).

Only these start retraining: quality drift, label drift with at least 200 new
labels for the payer, and 2,000 new labels in total. Input drift and prediction
drift alone never do.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from monitoring.drift.detectors import ALL, Measurement
from simulators.clock import format_utc

MIN_NEW_LABELS_FOR_PAYER = 200
MIN_NEW_LABELS = 2000

# Simulated time between two retraining runs. The same drift usually lasts for
# several checks, and one run is enough to react to it.
COOLDOWN = timedelta(days=1)

_MAX_REMEMBERED_ALERTS = 5000


@dataclass
class State:
    """What the monitor must remember between two checks."""

    sent_alerts: list[str] = field(default_factory=list)
    last_retraining: datetime | None = None
    # Alerts whose retraining could not start yet. They are tried again.
    pending: list[str] = field(default_factory=list)

    @classmethod
    def load(cls, path: Path) -> State:
        """Read the state, or start with an empty one."""
        if not path.exists():
            return cls()
        raw = json.loads(path.read_text(encoding="utf-8"))
        last = raw["last_retraining"]
        return cls(
            sent_alerts=raw["sent_alerts"],
            last_retraining=datetime.fromisoformat(last) if last else None,
            pending=raw["pending"],
        )

    def save(self, path: Path) -> None:
        """Replace the file in one step, so a crash cannot leave half a file."""
        path.parent.mkdir(parents=True, exist_ok=True)
        last = self.last_retraining
        content = {
            "sent_alerts": self.sent_alerts[-_MAX_REMEMBERED_ALERTS:],
            "last_retraining": last.isoformat() if last else None,
            "pending": self.pending,
        }
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(content), encoding="utf-8")
        os.replace(temporary, path)


def alert_id(measurement: Measurement) -> str:
    """Return the same ID for the same alert, so it is never reported twice."""
    parts = (
        measurement.alert_type,
        measurement.payer_id,
        measurement.feature,
        measurement.window_end.isoformat(),
    )
    return "A-" + hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:20]


def data_volume(new_labels: dict[str, int], window_end: datetime) -> Measurement:
    """Count the new labels since the last retraining."""
    total = sum(new_labels.values())
    return Measurement(
        alert_type="data_volume",
        payer_id=ALL,
        feature="new_labeled_claims",
        value=float(total),
        threshold=float(MIN_NEW_LABELS),
        change=float(total),
        window_end=window_end,
        exceeded=total >= MIN_NEW_LABELS,
        message=f"{total} new labeled claims since the last retraining",
        support=total,
    )


def asks_for_retraining(measurement: Measurement, new_labels: dict[str, int]) -> bool:
    """Return True when this alert alone is a reason to retrain."""
    if not measurement.exceeded:
        return False
    if measurement.alert_type == "label_drift":
        return new_labels.get(measurement.payer_id, 0) >= MIN_NEW_LABELS_FOR_PAYER
    return measurement.alert_type in ("quality_drift", "data_volume")


def to_message(measurement: Measurement, retrain: bool) -> dict[str, Any]:
    """Build the message for the alerts topic."""
    return {
        "schema_version": "1.0",
        "alert_id": alert_id(measurement),
        "alert_type": measurement.alert_type,
        "event_time": format_utc(measurement.window_end),
        "payer_id": measurement.payer_id,
        "feature": measurement.feature,
        "value": round(measurement.value, 6),
        "baseline": None if measurement.baseline is None else round(measurement.baseline, 6),
        "threshold": measurement.threshold,
        "change": round(measurement.change, 6),
        "support": measurement.support,
        "message": measurement.message,
        "retrain_requested": retrain,
    }


def new_alerts(
    measurements: list[Measurement],
    new_labels: dict[str, int],
    state: State,
    now: datetime,
) -> list[dict[str, Any]]:
    """Return the alerts to send.

    Alerts already sent are left out, with one exception. A label drift alert may
    be sent before its payer has 200 new labels. Once it has them, the alert is
    sent again, this time asking for retraining.
    """
    in_cooldown = state.last_retraining is not None and now - state.last_retraining < COOLDOWN
    sent = set(state.sent_alerts)
    alerts = []
    for measurement in measurements:
        if not measurement.exceeded:
            continue
        retrain = not in_cooldown and asks_for_retraining(measurement, new_labels)
        key = alert_id(measurement) + (":retrain" if retrain else "")
        already_sent = key in sent or f"{alert_id(measurement)}:retrain" in sent
        if not already_sent:
            alerts.append(to_message(measurement, retrain))
    return alerts


def remember(state: State, alerts: list[dict[str, Any]]) -> None:
    """Record the alerts that Kafka confirmed."""
    for alert in alerts:
        retrain = alert["retrain_requested"]
        state.sent_alerts.append(alert["alert_id"] + (":retrain" if retrain else ""))
        if retrain and alert["alert_id"] not in state.pending:
            state.pending.append(alert["alert_id"])


def retraining_key(pending: list[str]) -> str:
    """Return a key that stops Prefect from starting the same retraining twice."""
    text = "|".join(sorted(pending))
    return "retrain-" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:24]
