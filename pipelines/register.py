"""Makes a candidate the @challenger in MLflow, only if it passes every gate.

    python -m pipelines.register --candidate new.json --champion old.json \
        --bundle bundle.json --reason "Learns the new MRI rule"

The gates run again here. A saved decision file is never trusted, because it
could be out of date or changed by hand.

A new challenger always starts in shadow, where it never affects predictions.
Start the canary later, after a good shadow comparison:

    python -m pipelines.register --start-canary --version 2 --reason "Shadow passed"
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from contracts import validation_errors
from pipelines.gates import InvalidInputError, bundle_problems, read_json, run_gates
from streaming.ss3_scoring.registry import STAGE_TAG

MODEL_NAME = "shield-risk"
EVENTS_TOPIC = "model.events"

Publish = Callable[[dict[str, Any]], None]


class GateFailedError(RuntimeError):
    """The candidate did not pass every gate."""


def model_event(
    event_type: str, name: str, version: str, stage: str, reason: str
) -> dict[str, Any]:
    """Build the message for the model.events topic. Events use real time."""
    event = {
        "schema_version": "1.0",
        "event_type": event_type,
        "model_name": name,
        "model_version": version,
        "alias": "challenger",
        "stage": stage,
        "event_time": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "reason": reason,
    }
    problems = validation_errors("model_event", event)
    if problems:
        raise InvalidInputError("; ".join(problems))
    return event


def register_challenger(
    client: Any,
    publish: Publish,
    candidate: dict[str, Any],
    champion: dict[str, Any] | None,
    bundle: dict[str, Any],
    reason: str,
    first_release: bool = False,
) -> dict[str, Any]:
    """Run the gates, save the bundle on the model version, then move @challenger."""
    if candidate.get("model_name") != MODEL_NAME:
        raise InvalidInputError(f"only {MODEL_NAME} can be registered")
    results = run_gates(candidate, champion, bundle, first_release)
    failed = [f"{result.gate}: {result.reason}" for result in results if not result.passed]
    if failed:
        raise GateFailedError("; ".join(failed))

    final = {**bundle, "gate_decision": "pass"}
    problems = bundle_problems(final, require_decision=True)
    if problems:
        raise InvalidInputError("; ".join(problems))

    name, version = bundle["risk_model_name"], bundle["risk_model_version"]
    event = model_event("registered_challenger", name, version, "shadow", reason)
    client.get_model_version(name, version)  # an error here means it does not exist
    for field, value in final.items():
        client.set_model_version_tag(name, version, f"bundle.{field}", str(value))
    client.set_model_version_tag(name, version, STAGE_TAG, "shadow")
    # The alias moves last, so SS3 never sees a challenger without its tags.
    client.set_registered_model_alias(name, "challenger", version)
    publish(event)
    return event


def start_canary(client: Any, publish: Publish, version: str, reason: str) -> dict[str, Any]:
    """Let the current challenger score 20% of the claims."""
    current = client.get_model_version_by_alias(MODEL_NAME, "challenger")
    if str(current.version) != version:
        raise InvalidInputError(f"@challenger is version {current.version}, not {version}")
    if (current.tags or {}).get("bundle.gate_decision") != "pass":
        raise GateFailedError("this version was not registered through the gates")
    event = model_event("stage_changed", MODEL_NAME, version, "canary", reason)
    client.set_model_version_tag(MODEL_NAME, version, STAGE_TAG, "canary")
    publish(event)
    return event


def _kafka_publish(event: dict[str, Any]) -> None:
    from simulators.claim_generator.producer import ClaimProducer, encode

    servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    producer = ClaimProducer(servers, EVENTS_TOPIC)
    producer.send(event["model_name"], encode(event))
    producer.close()


def main(argv: list[str] | None = None) -> int:
    """Run the command line."""
    from mlflow import MlflowClient

    parser = argparse.ArgumentParser(prog="register", description="Release a challenger")
    parser.add_argument("--candidate", help="evaluation report")
    parser.add_argument("--champion", help="evaluation report of the current champion")
    parser.add_argument("--bundle", help="release bundle")
    parser.add_argument("--first-release", action="store_true", help="there is no champion")
    parser.add_argument("--start-canary", action="store_true")
    parser.add_argument("--version", help="model version, with --start-canary")
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    if args.start_canary and not args.version:
        parser.error("--start-canary needs --version")
    if not args.start_canary and not (args.candidate and args.bundle):
        parser.error("--candidate and --bundle are required")

    client = MlflowClient()  # uses MLFLOW_TRACKING_URI
    try:
        if args.start_canary:
            event = start_canary(client, _kafka_publish, args.version, args.reason)
        else:
            event = register_challenger(
                client,
                _kafka_publish,
                read_json(args.candidate),
                read_json(args.champion) if args.champion else None,
                read_json(args.bundle),
                args.reason,
                args.first_release,
            )
    except GateFailedError as error:
        print(f"REFUSED: {error}", file=sys.stderr)
        return 1
    except InvalidInputError as error:
        print(f"INVALID INPUT: {error}", file=sys.stderr)
        return 2
    print(f"{event['event_type']}: {event['model_name']} {event['model_version']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
