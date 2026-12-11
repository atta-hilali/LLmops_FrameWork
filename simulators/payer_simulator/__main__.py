"""Payer simulator command line.

python -m simulators.payer_simulator run           # the Kafka service
python -m simulators.payer_simulator scenario S1   # switch a scenario on
python -m simulators.payer_simulator status        # claims in, answers out, waiting
python -m simulators.payer_simulator simulate      # offline, with the claim generator
"""

from __future__ import annotations

import argparse
import logging
import os
import random
import signal
from collections import Counter
from datetime import timedelta
from pathlib import Path

from simulators.clock import DEFAULT_SECONDS_PER_DAY, DEFAULT_SIM_START, SimClock
from simulators.payer_simulator.answer_queue import AnswerQueue
from simulators.payer_simulator.rules import load_scenario
from simulators.payer_simulator.simulator import PayerSimulator, load_config

log = logging.getLogger("payer_simulator")
MRI = ("70551", "72148", "73721")


def _paths(env: dict[str, str]) -> dict[str, str]:
    return {
        "bootstrap": env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        "clock_file": env.get("SIM_CLOCK_FILE", "data/sim/clock.json"),
        "seconds_per_day": env.get("SIM_SECONDS_PER_DAY", str(DEFAULT_SECONDS_PER_DAY)),
        "queue_db": env.get("PAYER_QUEUE_DB", "data/payer/queue.sqlite"),
        "scenarios_file": env.get("PAYER_SCENARIOS_FILE", "data/payer/active_scenarios.txt"),
        "truth_jsonl": env.get("PAYER_TRUTH_JSONL", "data/truth/payer_outcomes.jsonl"),
        "truth_table": env.get("TRUTH_TABLE_URI", ""),
    }


def cmd_run(args: argparse.Namespace, paths: dict[str, str]) -> None:
    """Run the Kafka service until SIGINT or SIGTERM."""
    from confluent_kafka import Consumer

    from simulators.claim_generator.producer import ClaimProducer
    from simulators.claim_generator.truth_store import TruthStore, storage_options
    from simulators.payer_simulator import service

    config = load_config()
    clock = SimClock.shared(paths["clock_file"], seconds_per_day=float(paths["seconds_per_day"]))
    scenarios_file = Path(paths["scenarios_file"])
    sim = PayerSimulator(
        config, clock, AnswerQueue(paths["queue_db"]), service.read_scenarios(scenarios_file)
    )
    consumer = Consumer(
        {
            "bootstrap.servers": paths["bootstrap"],
            "group.id": config["consumer_group"],
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    truth = TruthStore(paths["truth_jsonl"], paths["truth_table"] or None, storage_options())
    stopping = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stopping.append(True))
    log.info("group %s, scenarios %s", config["consumer_group"], sim.active_scenarios)
    try:
        service.run(
            sim,
            consumer,
            ClaimProducer(paths["bootstrap"], service.RESPONSES_TOPIC),
            ClaimProducer(paths["bootstrap"], service.CLAIMS_TOPIC + service.DLQ_SUFFIX),
            truth,
            scenarios_file,
            float(config["release_interval_seconds"]),
            lambda: bool(stopping),
        )
    finally:
        consumer.close()
        truth.close()


def cmd_scenario(args: argparse.Namespace, paths: dict[str, str]) -> None:
    """Add a scenario to the active list. The running service picks it up."""
    config = load_config()
    scenario = load_scenario(config["scenarios_dir"] / f"{args.id}.yaml")
    path = Path(paths["scenarios_file"])
    path.parent.mkdir(parents=True, exist_ok=True)
    active = path.read_text(encoding="utf-8").split() if path.exists() else []
    if scenario.id in active:
        print(f"{scenario.id} is already active: {active}")
        return
    path.write_text("\n".join([*active, scenario.id]) + "\n", encoding="utf-8")
    print(f"switched on {scenario.id}: {scenario.description}")
    if scenario.generator:
        print(f"  this scenario also needs the claim generator: {scenario.generator}")


def cmd_status(args: argparse.Namespace, paths: dict[str, str]) -> None:
    """Print claims in, answers out, and the answers still waiting."""
    queue = AnswerQueue(paths["queue_db"])
    print(queue.counts())
    for claim_id, due_at in queue.waiting(args.limit):
        print(f"  waiting {claim_id}  due {due_at}")


def cmd_simulate(args: argparse.Namespace, paths: dict[str, str]) -> None:
    """Run claims from Person A's generator through the payer, offline, in simulated time."""
    from simulators.claim_generator.generator import ClaimGenerator, GeneratorSettings
    from simulators.claim_generator.visits import RandomVisits

    config = load_config()
    if args.no_noise:
        config.update(random_denial_rate=0.0, wrong_reason_rate=0.0)
    if args.rule_date:
        config["rule_date"] = args.rule_date
    clock = SimClock(DEFAULT_SIM_START, real_start=0.0)
    sim = PayerSimulator(config, clock, AnswerQueue(":memory:"), args.scenario)
    settings = GeneratorSettings.load(seed=args.seed)
    rng = random.Random(f"{args.seed}:sim:claims")
    generator = ClaimGenerator(settings, RandomVisits(rng).next, rng, "sim")

    step = timedelta(days=1) / args.claims_per_day
    now = clock.sim_start
    end = clock.sim_start + timedelta(days=args.days)
    received, released, delays = 0, 0, []
    by_day: Counter[tuple[int, str]] = Counter()
    while now < end:
        claim = generator.next(now, clock.day(now)).claim
        decision = sim.receive(claim, now)
        if decision is not None:
            received += 1
            delays.append(decision.delay_days)
            if args.payer in (None, claim["payer_id"]):
                day = clock.day(now)
                for line, truth in zip(claim["service_lines"], decision.truth_lines, strict=True):
                    if not args.mri or line["procedure_code"] in MRI:
                        by_day[(day, truth["rule_type"] or "paid")] += 1
        due = sim.due_answers(now)
        released += len(due)
        sim.queue.mark_sent([claim_id for claim_id, _, _ in due], now)
        now += step
    counts = sim.queue.counts()
    print(f"scenarios: {args.scenario or 'none'}   claims in: {received}   answers out: {released}")
    print(f"queue: {counts} (answers still waiting are due after day {args.days})")
    print(f"answer delay (days): min {min(delays):.2f}  max {max(delays):.2f}")
    lines = f"{args.payer or 'all payers'}, {'MRI lines' if args.mri else 'all lines'}"
    print(f"{lines}, per simulated day of submission (deciding rule):")
    for day in range(1, args.days + 1):
        row = {rule: n for (d, rule), n in by_day.items() if d == day}
        print(f"  day {day:2d}: {dict(sorted(row.items()))}")


def main(argv: list[str] | None = None) -> None:
    """Parse the command line and run the chosen command."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(prog="payer_simulator", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="consume claims and send answers")
    scenario = sub.add_parser("scenario", help="switch a scenario on (S1, S3, S4, S5)")
    scenario.add_argument("id")
    status = sub.add_parser("status", help="claims in, answers out, waiting answers")
    status.add_argument("--limit", type=int, default=20)
    simulate = sub.add_parser("simulate", help="offline run with the claim generator")
    simulate.add_argument("--days", type=int, default=20)
    simulate.add_argument("--claims-per-day", type=int, default=400)
    simulate.add_argument("--scenario", action="append", default=[])
    simulate.add_argument("--payer", help="report only this payer (default: all)")
    simulate.add_argument("--mri", action="store_true", help="report only MRI lines")
    simulate.add_argument("--seed", type=int, default=42)
    simulate.add_argument("--no-noise", action="store_true")
    simulate.add_argument("--rule-date", choices=["date_of_service", "submission_date"])
    args = parser.parse_args(argv)
    commands = {"run": cmd_run, "scenario": cmd_scenario, "status": cmd_status,
                "simulate": cmd_simulate}  # fmt: skip
    commands[args.command](args, _paths(dict(os.environ)))


if __name__ == "__main__":
    main()
