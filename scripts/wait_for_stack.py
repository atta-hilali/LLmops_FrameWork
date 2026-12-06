"""Waits until every container is ready, or shows the logs of the one that failed.

Setup steps must finish without an error. Services must be healthy. Being
"running" is not enough: a service that keeps crashing is also running for a
moment after each restart, before its first health check.

Usage: python3 scripts/wait_for_stack.py [MINUTES]
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from typing import Any

SETUP_STEPS = frozenset({"kafka-init", "minio-init", "lake-init", "ollama-pull"})
NO_HEALTH_CHECK = frozenset(
    {"ss1", "ss2", "ss3", "ss4", "ss5", "ss6", "drift-monitor", "payer-simulator"}
)


def parse(output: str) -> list[dict[str, Any]]:
    """Read ``docker compose ps`` output: one object per line, or a single list."""
    output = output.strip()
    if output.startswith("["):
        return json.loads(output)
    return [json.loads(line) for line in output.splitlines() if line.strip()]


def status(container: dict[str, Any]) -> str:
    """Return ``ready``, ``waiting`` or ``failed``."""
    state, health = container["State"], container.get("Health") or ""
    if container["Service"] in SETUP_STEPS:
        if state == "exited":
            return "ready" if container["ExitCode"] == 0 else "failed"
        return "waiting"
    if state in ("exited", "dead"):
        return "failed"
    if state == "running" and (health == "healthy" or container["Service"] in NO_HEALTH_CHECK):
        return "ready"
    return "waiting"


def main() -> None:
    """Wait, then stop with an error if something is not ready."""
    minutes = float(sys.argv[1]) if len(sys.argv) > 1 else 20
    end = time.monotonic() + minutes * 60
    while True:
        result = subprocess.run(
            ["docker", "compose", "ps", "--all", "--format", "json"],
            check=True,
            capture_output=True,
            text=True,
        )
        states = {c["Service"]: status(c) for c in parse(result.stdout)}
        failed = [name for name, value in states.items() if value == "failed"]
        waiting = [name for name, value in states.items() if value == "waiting"]
        if failed or (waiting and time.monotonic() > end):
            for name in failed or waiting:
                print(f"\n--- {name} is not ready. Last log lines:", flush=True)
                subprocess.run(["docker", "compose", "logs", "--tail", "40", name], check=False)
            raise SystemExit(f"not ready: {', '.join(failed or waiting)}")
        if states and not waiting:
            print(f"all {len(states)} containers are ready: {', '.join(sorted(states))}")
            return
        print(f"waiting for: {', '.join(sorted(waiting))}", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    main()
