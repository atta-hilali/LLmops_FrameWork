"""Command line of the claim generator.

Examples:
    python -m simulators.claim_generator --duration 600
    python -m simulators.claim_generator --burst --duration 300
    python -m simulators.claim_generator --dry-run --count 3
    python -m simulators.claim_generator --scenario S3    # volume spike
"""

from __future__ import annotations

import argparse
import logging
import os
import random
import sys
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from simulators.claim_generator.generator import (
    ClaimGenerator,
    GeneratorSettings,
    scenario_settings,
)
from simulators.claim_generator.producer import ClaimProducer, encode, malformed_message
from simulators.claim_generator.truth_store import TruthStore, storage_options
from simulators.claim_generator.visits import RandomVisits
from simulators.clock import DEFAULT_SECONDS_PER_DAY, SimClock

log = logging.getLogger("claim_generator")

TOPIC = "claims.submitted"
_TICK_SECONDS = 0.2
_MAX_RESEND_GAP = 50


class Sink(Protocol):
    """Anything that can send a message."""

    def send(self, key: str, value: bytes) -> None:
        """Send one message."""


class PrintSink:
    """Prints messages instead of sending them."""

    def send(self, key: str, value: bytes) -> None:
        """Print one message."""
        sys.stdout.write(f"{key}\t{value.decode('utf-8', 'replace')}\n")


@dataclass
class Counts:
    """How many messages a run sent."""

    claims: int = 0
    resent: int = 0
    malformed: int = 0


def run(
    generator: ClaimGenerator,
    settings: GeneratorSettings,
    clock: SimClock,
    sink: Sink,
    truth: TruthStore | None,
    rate: float,
    count: int | None = None,
    duration: float | None = None,
    virtual_time: bool = False,
    messy_rng: random.Random | None = None,
    now: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> Counts:
    """Send claims at ``rate`` per second until ``count`` or ``duration`` is reached.

    With ``virtual_time``, event times depend only on the claim number, so two
    runs with the same seed and run ID send exactly the same messages.
    """
    messy = messy_rng or random.Random(0)
    counts = Counts()
    resend: deque[tuple[int, str, bytes]] = deque()
    started = last = now()
    due = 1.0
    event_time = clock.sim_start if virtual_time else clock.now()

    while (count is None or counts.claims < count) and (
        duration is None or now() - started < duration
    ):
        batch = []
        while due >= 1 and (count is None or counts.claims + len(batch) < count):
            if virtual_time:
                seconds = (counts.claims + len(batch)) / rate
                event_time = clock.sim_start + timedelta(days=seconds / clock.seconds_per_day)
            else:
                event_time = clock.now()
            batch.append(generator.next(event_time, clock.day(event_time)))
            due -= 1

        if truth is not None:
            truth.add([item.truth for item in batch])  # always before sending the claims
        for item in batch:
            key, value = item.claim["claim_id"], encode(item.claim)
            sink.send(key, value)
            counts.claims += 1
            if messy.random() < settings.resend_rate:
                resend.append((counts.claims + messy.randint(1, _MAX_RESEND_GAP), key, value))
            if messy.random() < settings.malformed_rate:
                sink.send(f"BAD-{key}", malformed_message(messy, item.claim))
                counts.malformed += 1
            for _ in range(len(resend)):
                entry = resend.popleft()
                if entry[0] <= counts.claims:
                    sink.send(entry[1], entry[2])
                    counts.resent += 1
                else:
                    resend.append(entry)

        sleep(_TICK_SECONDS)
        current = now()
        due += (current - last) * rate * generator.rate_factor(
            clock.day(event_time if virtual_time else clock.now())
        )
        last = current

    for _, key, value in resend:
        sink.send(key, value)
        counts.resent += 1
    return counts


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Read the command line."""
    env = os.environ
    parser = argparse.ArgumentParser(prog="claim_generator", description="Send synthetic claims")
    parser.add_argument("--rate", type=float, help="claims per second (default: config.yaml)")
    parser.add_argument("--burst", action="store_true", help="use burst_rate_per_second")
    parser.add_argument("--count", type=int, help="stop after this many claims")
    parser.add_argument("--duration", type=float, help="stop after this many real seconds")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--run-id", help="part of every claim ID (default: current time)")
    parser.add_argument("--error-rate", type=float)
    parser.add_argument("--malformed-rate", type=float)
    parser.add_argument("--synthea-dir", help="Synthea CSV folder (default: random visits)")
    parser.add_argument(
        "--scenario", help="apply a scenario's generator settings: an ID such as S3, or a file"
    )
    parser.add_argument("--virtual-time", action="store_true", help="repeatable event times")
    parser.add_argument("--dry-run", action="store_true", help="print claims, store nothing")
    parser.add_argument(
        "--bootstrap-servers", default=env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    )
    parser.add_argument(
        "--truth-jsonl", default=env.get("TRUTH_JSONL", "data/truth/claim_labels.jsonl")
    )
    parser.add_argument(
        "--truth-table", default=env.get("TRUTH_TABLE_URI"), help="Delta table (default: none)"
    )
    parser.add_argument(
        "--clock-file", default=env.get("SIM_CLOCK_FILE", "data/sim/clock.json")
    )
    parser.add_argument(
        "--seconds-per-day",
        type=float,
        default=float(env.get("SIM_SECONDS_PER_DAY", DEFAULT_SECONDS_PER_DAY)),
    )
    args = parser.parse_args(argv)
    if args.burst and args.rate is not None:
        parser.error("use either --rate or --burst")
    if args.rate is not None and args.rate <= 0:
        parser.error("--rate must be greater than 0")
    return args


def main(argv: list[str] | None = None) -> None:
    """Run the generator."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    # Command-line options win over the scenario, which wins over config.yaml.
    scenario = scenario_settings(args.scenario) if args.scenario else {}
    settings = GeneratorSettings.load(
        **scenario, seed=args.seed, error_rate=args.error_rate, malformed_rate=args.malformed_rate
    )
    if scenario:
        log.info("scenario %s: %s", args.scenario, scenario)
    rate = args.rate or (
        settings.burst_rate_per_second if args.burst else settings.rate_per_second
    )
    run_id = args.run_id or datetime.now(UTC).strftime("%y%m%d%H%M%S")
    # The run ID is part of the seed. Otherwise, restarting the generator would bill
    # the same visits again under new claim IDs, which are unintended duplicates.
    rng = random.Random(f"{settings.seed}:{run_id}:claims")

    if args.synthea_dir:
        from simulators.claim_generator.synthea.loader import SyntheaVisits, load_visits

        visits = SyntheaVisits(load_visits(args.synthea_dir).visits, rng, run_id)
    else:
        visits = RandomVisits(rng)
    generator = ClaimGenerator(settings, visits.next, rng, run_id)
    clock = SimClock.shared(args.clock_file, seconds_per_day=args.seconds_per_day)

    kafka = None if args.dry_run else ClaimProducer(args.bootstrap_servers, TOPIC)
    truth = (
        None
        if args.dry_run
        else TruthStore(args.truth_jsonl, args.truth_table, storage_options())
    )
    log.info("run %s: %s claims per second, seed %s", run_id, rate, settings.seed)
    started = time.monotonic()
    counts = Counts()
    try:
        counts = run(
            generator,
            settings,
            clock,
            kafka or PrintSink(),
            truth,
            rate,
            args.count,
            args.duration,
            args.virtual_time,
            random.Random(f"{settings.seed}:{run_id}:messiness"),
        )
    except KeyboardInterrupt:
        log.info("stopped by the user")
    finally:
        # Close both, even if the first one fails.
        try:
            if kafka is not None:
                kafka.close()
        finally:
            if truth is not None:
                truth.close()
    seconds = time.monotonic() - started
    log.info(
        "run %s finished: %d claims in %.1f s (%.1f per second), %d resent, %d malformed%s",
        run_id,
        counts.claims,
        seconds,
        counts.claims / seconds if seconds else 0.0,
        counts.resent,
        counts.malformed,
        f", {kafka.delivered} confirmed by Kafka" if kafka is not None else "",
    )


if __name__ == "__main__":
    main()
