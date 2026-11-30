"""The simulated clock runs at the right speed and is shared between processes."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest

from simulators.clock import SimClock, format_utc

START = datetime(2026, 3, 1, tzinfo=UTC)


def test_one_simulated_day_lasts_120_real_seconds():
    clock = SimClock(START, real_start=1000.0)
    assert clock.now(1000.0) == START
    assert clock.now(1120.0) == START + timedelta(days=1)
    assert clock.now(1060.0) == START + timedelta(hours=12)


def test_thirty_simulated_days_last_one_hour():
    assert SimClock(START, 0.0).now(3600.0) == START + timedelta(days=30)


def test_day_numbers_start_at_1():
    clock = SimClock(START, 0.0)
    assert clock.day(START) == 1
    assert clock.day(START + timedelta(days=9, hours=23)) == 10


def test_format_follows_the_contract():
    assert format_utc(datetime(2026, 3, 2, 10, 15, 0, 900, tzinfo=UTC)) == "2026-03-02T10:15:00Z"


def test_a_second_process_uses_the_saved_clock(tmp_path):
    path = tmp_path / "sim" / "clock.json"
    first = SimClock.shared(path, START, 120.0, real_now=1000.0)
    second = SimClock.shared(path, START + timedelta(days=99), 120.0, real_now=5000.0)
    assert first == second


def test_processes_starting_together_agree(tmp_path):
    path = tmp_path / "clock.json"
    with ThreadPoolExecutor(16) as pool:
        clocks = list(
            pool.map(lambda i: SimClock.shared(path, START, 120.0, real_now=float(i)), range(64))
        )
    assert len(set(clocks)) == 1
    assert [file.name for file in tmp_path.iterdir()] == ["clock.json"]


def test_a_different_speed_is_refused(tmp_path):
    path = tmp_path / "clock.json"
    SimClock.shared(path, START, 120.0)
    with pytest.raises(ValueError, match="Delete the file"):
        SimClock.shared(path, START, 60.0)


def test_invalid_settings_are_refused():
    with pytest.raises(ValueError, match="greater than 0"):
        SimClock(START, 0.0, 0)
    with pytest.raises(ValueError, match="time zone"):
        SimClock(datetime(2026, 3, 1), 0.0)
