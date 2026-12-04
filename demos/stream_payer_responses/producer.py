"""Write demo payer-response messages, one JSON file per message, into the inbox folder.

Stand-in for a Kafka producer on ``payer.responses``: each file is one message. A seeded
share of messages is broken on purpose so the stream job can show dead-letter routing.
The payer logic here is a toy (random outcomes); the real payer simulator is Phase 1.
"""

from __future__ import annotations

import json
import random
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from settings import load_settings

DENIAL_REASONS = [
    ("CO", "197", "N54", "Precertification/authorization absent."),
    ("CO", "11", "M76", "Procedure inconsistent with diagnosis."),
    ("CO", "29", None, "Time limit for filing has expired."),
    ("CO", "18", None, "Duplicate claim or service."),
]
SIM_START = datetime(2026, 3, 1, tzinfo=UTC)


def make_response(i: int, rng: random.Random) -> dict[str, Any]:
    """Build one valid payer response (contract v1.0) with 1 to 3 random lines."""
    lines: list[dict[str, Any]] = []
    for n in range(1, rng.randint(1, 3) + 1):
        billed = round(rng.uniform(50, 400), 2)
        roll = rng.random()
        if roll < 0.6:
            lines.append({"line_id": f"L{n}", "status": "PAID", "paid": billed})
        elif roll < 0.8:
            lines.append(
                {
                    "line_id": f"L{n}",
                    "status": "REDUCED",
                    "paid": round(billed * 0.7, 2),
                    "group_code": "CO",
                    "carc": "45",
                    "message": "Charge exceeds fee schedule.",
                }
            )
        else:
            group, carc, rarc, msg = rng.choice(DENIAL_REASONS)
            line = {"line_id": f"L{n}", "status": "DENIED", "paid": 0.0, "group_code": group}
            line |= {"carc": carc, "message": msg} | ({"rarc": rarc} if rarc else {})
            lines.append(line)
    statuses = {ln["status"] for ln in lines}
    # Shared contract: claim_status is PAID, DENIED or PARTIAL (a REDUCED line makes it PARTIAL).
    claim_status = statuses.pop() if statuses in ({"PAID"}, {"DENIED"}) else "PARTIAL"
    event_time = SIM_START + timedelta(hours=6 * i)
    return {
        "schema_version": "1.0",
        "response_id": f"R-{i:06d}",
        "claim_id": f"C-{i:06d}",
        "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "claim_status": claim_status,
        "lines": lines,
    }


def break_message(msg: dict[str, Any], rng: random.Random) -> str:
    """Return a malformed version of ``msg``: missing field, bad enum, or not JSON at all."""
    kind = rng.choice(["missing_claim_id", "bad_status", "not_json"])
    if kind == "missing_claim_id":
        msg.pop("claim_id")
    elif kind == "bad_status":
        msg["lines"][0]["status"] = "APPROVED"
    else:
        return '{"schema_version": "1.0", "response_id": '  # truncated payload
    return json.dumps(msg)


def main() -> None:
    """Write ``messages`` files into ``<workdir>/inbox``, one every ``interval_seconds``."""
    s = load_settings()
    inbox = s["workdir"] / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    rng = random.Random(s["seed"])
    for i in range(1, s["messages"] + 1):
        msg = make_response(i, rng)
        broken = rng.random() < s["malformed_rate"]
        payload = break_message(msg, rng) if broken else json.dumps(msg)
        tmp = inbox / f".msg-{i:06d}.tmp"
        tmp.write_text(payload + "\n")
        tmp.rename(inbox / f"msg-{i:06d}.json")  # atomic: Spark never sees a half-written file
        print(f"produced msg-{i:06d}.json{'  (malformed)' if broken else ''}", flush=True)
        time.sleep(s["interval_seconds"])


if __name__ == "__main__":
    main()
