"""Simulated clock shared by the simulators (cahier 4.1).

By default 1 simulated day lasts 120 real seconds. Both simulators must agree on
the time, so the first one to start saves the starting point in a small file and
the others read it. Delete the file to start a new simulation.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

DEFAULT_SECONDS_PER_DAY = 120.0
DEFAULT_SIM_START = datetime(2026, 3, 1, tzinfo=UTC)


def format_utc(moment: datetime) -> str:
    """Format a time the way every contract expects, for example 2026-03-02T10:15:00Z."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class SimClock:
    """Converts real time to simulated time."""

    sim_start: datetime
    real_start: float
    seconds_per_day: float = DEFAULT_SECONDS_PER_DAY

    def __post_init__(self) -> None:
        if self.seconds_per_day <= 0:
            raise ValueError("seconds_per_day must be greater than 0")
        if self.sim_start.tzinfo is None:
            raise ValueError("sim_start must include a time zone")

    def now(self, real_now: float | None = None) -> datetime:
        """Return the simulated time at ``real_now`` (default: the current time)."""
        elapsed = (time.time() if real_now is None else real_now) - self.real_start
        return self.sim_start + timedelta(days=elapsed / self.seconds_per_day)

    def day(self, moment: datetime) -> int:
        """Return the simulated day number of ``moment``; the first day is 1."""
        return (moment - self.sim_start).days + 1

    @classmethod
    def shared(
        cls,
        path: str | Path,
        sim_start: datetime = DEFAULT_SIM_START,
        seconds_per_day: float = DEFAULT_SECONDS_PER_DAY,
        real_now: float | None = None,
    ) -> SimClock:
        """Read the clock saved at ``path``, creating it if this is the first process.

        The file is written in full, then hard-linked into place. Linking fails if
        the file already exists, so two processes starting together still agree
        and neither can read a half-written file.
        """
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            new = {
                "sim_start": sim_start.isoformat(),
                "real_start": time.time() if real_now is None else real_now,
                "seconds_per_day": seconds_per_day,
            }
            temporary = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
            temporary.write_text(json.dumps(new), encoding="utf-8")
            try:
                os.link(temporary, path)
            except FileExistsError:
                pass  # another process created it first: use that one
            finally:
                temporary.unlink(missing_ok=True)

        saved = json.loads(path.read_text(encoding="utf-8"))
        if saved["seconds_per_day"] != seconds_per_day:
            raise ValueError(
                f"{path} runs at {saved['seconds_per_day']} seconds per day, but "
                f"{seconds_per_day} was requested. Delete the file to start a new simulation."
            )
        return cls(
            sim_start=datetime.fromisoformat(saved["sim_start"]),
            real_start=float(saved["real_start"]),
            seconds_per_day=float(saved["seconds_per_day"]),
        )
