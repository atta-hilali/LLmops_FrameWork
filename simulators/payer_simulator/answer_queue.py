"""Durable, time-ordered queue of answers waiting for their release time.

SQLite, in one file on the ``app-data`` volume, so answers survive a restart:

- a claim is added once (``claim_id`` is the key), so a repeated Kafka message never
  gets a second answer;
- the Kafka offset is committed only after the answer is saved here;
- an answer is marked as sent only after Kafka confirmed it. After a crash in between
  it is sent again with the same ``response_id`` (at least once).

It also keeps a fingerprint of every claim, to detect duplicates: same patient, date
of service and lines as an earlier claim, but another ``claim_id``.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS answers (
    claim_id     TEXT PRIMARY KEY,
    due_at       TEXT NOT NULL,      -- simulated release time, ISO 8601 UTC (sortable)
    decided_day  INTEGER NOT NULL,
    scenarios    TEXT NOT NULL,      -- JSON list of active scenarios at decision time
    decision     TEXT NOT NULL,      -- JSON of engine.Decision
    sent_at      TEXT                -- simulated time it was released; NULL = waiting
);
CREATE INDEX IF NOT EXISTS answers_waiting ON answers (sent_at, due_at);
CREATE TABLE IF NOT EXISTS fingerprints (
    fingerprint TEXT PRIMARY KEY,
    claim_id    TEXT NOT NULL
);
"""


def fingerprint(claim: dict[str, Any]) -> str:
    """Same patient, same date of service and same lines means the same service."""
    lines = sorted(
        (line["procedure_code"], line["units"], line["charge"]) for line in claim["service_lines"]
    )
    return json.dumps([claim["patient"]["patient_id"], claim["date_of_service"], lines])


@dataclass(frozen=True)
class Waiting:
    """An answer read back from the queue."""

    claim_id: str
    due_at: datetime
    decided_day: int
    scenarios: list[str]
    decision: dict[str, Any]


class AnswerQueue:
    """The queue and the fingerprints, in one SQLite file."""

    def __init__(self, path: str | Path) -> None:
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path))
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(_SCHEMA)

    def has(self, claim_id: str) -> bool:
        """True when this claim was already decided (a repeated message)."""
        row = self._db.execute("SELECT 1 FROM answers WHERE claim_id = ?", (claim_id,)).fetchone()
        return row is not None

    def original_of(self, claim: dict[str, Any]) -> str | None:
        """The earlier claim with the same content, or None."""
        row = self._db.execute(
            "SELECT claim_id FROM fingerprints WHERE fingerprint = ?", (fingerprint(claim),)
        ).fetchone()
        return None if row is None or row[0] == claim["claim_id"] else row[0]

    def add(
        self,
        claim: dict[str, Any],
        due_at: datetime,
        decided_day: int,
        scenarios: list[str],
        decision: dict[str, Any],
    ) -> bool:
        """Save a decided claim. Return False if it was already there. Commits."""
        with self._db:
            cursor = self._db.execute(
                "INSERT OR IGNORE INTO answers VALUES (?, ?, ?, ?, ?, NULL)",
                (
                    claim["claim_id"],
                    due_at.isoformat(),
                    decided_day,
                    json.dumps(scenarios),
                    json.dumps(decision),
                ),
            )
            self._db.execute(
                "INSERT OR IGNORE INTO fingerprints VALUES (?, ?)",
                (fingerprint(claim), claim["claim_id"]),
            )
        return cursor.rowcount == 1

    def due(self, now: datetime, limit: int = 1000) -> list[Waiting]:
        """Waiting answers whose release time has come, oldest first."""
        rows = self._db.execute(
            "SELECT claim_id, due_at, decided_day, scenarios, decision FROM answers "
            "WHERE sent_at IS NULL AND due_at <= ? ORDER BY due_at LIMIT ?",
            (now.isoformat(), limit),
        ).fetchall()
        return [
            Waiting(r[0], datetime.fromisoformat(r[1]), r[2], json.loads(r[3]), json.loads(r[4]))
            for r in rows
        ]

    def mark_sent(self, claim_ids: list[str], sent_at: datetime) -> None:
        """Record that Kafka confirmed these answers. Commits."""
        with self._db:
            self._db.executemany(
                "UPDATE answers SET sent_at = ? WHERE claim_id = ?",
                [(sent_at.isoformat(), claim_id) for claim_id in claim_ids],
            )

    def counts(self) -> dict[str, int]:
        """Claims received, answers sent, answers waiting."""
        received, sent = self._db.execute("SELECT COUNT(*), COUNT(sent_at) FROM answers").fetchone()
        return {"claims_in": received, "answers_out": sent, "waiting": received - sent}

    def waiting(self, limit: int = 50) -> list[tuple[str, str]]:
        """(claim_id, due_at) of answers not sent yet, oldest first."""
        return self._db.execute(
            "SELECT claim_id, due_at FROM answers WHERE sent_at IS NULL ORDER BY due_at LIMIT ?",
            (limit,),
        ).fetchall()

    def close(self) -> None:
        """Close the database."""
        self._db.close()
