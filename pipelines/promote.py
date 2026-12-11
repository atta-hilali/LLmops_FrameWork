"""Promotes the challenger to champion, or rolls the champion back.

    python -m pipelines.promote promote --version 3 --reason "Shadow and canary passed"
    python -m pipelines.promote rollback --reason "Recall dropped after the release"
    python -m pipelines.promote status

Promotion: @previous moves to the old champion first, then @champion to the new
version, so a rollback target always exists. Rollback: @champion goes back to
@previous. In both cases a challenger in canary goes back to shadow, and a
model.events message is sent. SS3 follows the aliases at its next micro-batch.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from typing import Any

from contracts import validation_errors
from pipelines.gates import InvalidInputError
from pipelines.register import MODEL_NAME, GateFailedError, Publish, _kafka_publish
from streaming.ss3_scoring.registry import STAGE_TAG


def _version_of(client: Any, alias: str) -> str | None:
    try:
        return str(client.get_model_version_by_alias(MODEL_NAME, alias).version)
    except Exception as error:
        if getattr(error, "error_code", None) in {
            "RESOURCE_DOES_NOT_EXIST",
            "INVALID_PARAMETER_VALUE",
        }:
            return None
        raise


def event(event_type: str, version: str, reason: str) -> dict[str, Any]:
    """Build the model.events message for a change of @champion."""
    message = {
        "schema_version": "1.0",
        "event_type": event_type,
        "model_name": MODEL_NAME,
        "model_version": version,
        "alias": "champion",
        "stage": None,
        "event_time": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "reason": reason,
    }
    problems = validation_errors("model_event", message)
    if problems:
        raise InvalidInputError("; ".join(problems))
    return message


def _back_to_shadow(client: Any) -> None:
    challenger = _version_of(client, "challenger")
    if challenger is not None:
        client.set_model_version_tag(MODEL_NAME, challenger, STAGE_TAG, "shadow")


def promote(client: Any, publish: Publish, version: str, reason: str) -> dict[str, Any]:
    """Make ``version`` the champion. It must have passed the gates."""
    found = client.get_model_version(MODEL_NAME, version)
    if (found.tags or {}).get("bundle.gate_decision") != "pass":
        raise GateFailedError(f"version {version} was not registered through the gates")
    champion = _version_of(client, "champion")
    if champion == version:
        raise InvalidInputError(f"version {version} is already the champion")
    message = event("promoted", version, reason)
    if champion is not None:
        client.set_registered_model_alias(MODEL_NAME, "previous", champion)
    client.set_registered_model_alias(MODEL_NAME, "champion", version)
    if _version_of(client, "challenger") == version:
        client.delete_registered_model_alias(MODEL_NAME, "challenger")
    _back_to_shadow(client)
    publish(message)
    return message


def rollback(client: Any, publish: Publish, reason: str) -> dict[str, Any]:
    """Make @previous the champion again."""
    previous = _version_of(client, "previous")
    if previous is None:
        raise InvalidInputError("there is no @previous version to roll back to")
    message = event("rolled_back", previous, reason)
    client.set_registered_model_alias(MODEL_NAME, "champion", previous)
    _back_to_shadow(client)
    publish(message)
    return message


def status(client: Any) -> dict[str, str | None]:
    """Return the version behind each alias."""
    return {alias: _version_of(client, alias) for alias in ("champion", "challenger", "previous")}


def main(argv: list[str] | None = None) -> int:
    """Run the command line."""
    from mlflow import MlflowClient

    parser = argparse.ArgumentParser(prog="promote", description="Promote or roll back")
    sub = parser.add_subparsers(dest="command", required=True)
    up = sub.add_parser("promote", help="make a challenger the champion")
    up.add_argument("--version", required=True)
    up.add_argument("--reason", required=True)
    back = sub.add_parser("rollback", help="make @previous the champion again")
    back.add_argument("--reason", required=True)
    sub.add_parser("status", help="show the aliases")
    args = parser.parse_args(argv)

    client = MlflowClient()  # uses MLFLOW_TRACKING_URI
    try:
        if args.command == "status":
            print(status(client))
            return 0
        if args.command == "promote":
            message = promote(client, _kafka_publish, args.version, args.reason)
        else:
            message = rollback(client, _kafka_publish, args.reason)
    except GateFailedError as error:
        print(f"REFUSED: {error}", file=sys.stderr)
        return 1
    except InvalidInputError as error:
        print(f"INVALID INPUT: {error}", file=sys.stderr)
        return 2
    print(f"{message['event_type']}: {MODEL_NAME} {message['model_version']} is the champion")
    return 0


if __name__ == "__main__":
    sys.exit(main())
