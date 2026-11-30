"""Create the Denial Shield Kafka topics and their dead-letter topics.

Idempotent: running it again creates only what is missing, raises partition counts
that are too low, and resets topic configs (cleanup policy, retention) that drifted.
It never deletes a topic and never lowers a partition count (Kafka cannot); those
cases are reported as errors and the script exits with status 1.

Settings:
    config file:  --config (default: config/kafka_topics.yaml)
    environment:  KAFKA_BOOTSTRAP_SERVERS (required), KAFKA_REPLICATION_FACTOR (optional)

Usage:
    python scripts/create_topics.py [--config PATH] [--dry-run] [--timeout SECONDS]
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

LOG = logging.getLogger("create_topics")
DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "config" / "kafka_topics.yaml"


@dataclass(frozen=True)
class TopicSpec:
    """Desired state of one Kafka topic."""

    name: str
    partitions: int
    configs: Mapping[str, str]


@dataclass(frozen=True)
class ExistingTopic:
    """Observed state of one Kafka topic (only the configs we manage)."""

    partitions: int
    configs: Mapping[str, str]


@dataclass
class Plan:
    """Changes needed to move the cluster from its current state to the desired one."""

    create: list[TopicSpec] = field(default_factory=list)
    add_partitions: dict[str, int] = field(default_factory=dict)
    alter_configs: dict[str, dict[str, str]] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)

    @property
    def is_empty(self) -> bool:
        """Return True when the cluster already matches the desired state."""
        return not (self.create or self.add_partitions or self.alter_configs)


def _topic_configs(entry: Mapping[str, Any]) -> dict[str, str]:
    """Translate a YAML topic entry into Kafka topic config keys."""
    configs = {"cleanup.policy": str(entry["cleanup_policy"])}
    if "retention_ms" in entry:
        configs["retention.ms"] = str(int(entry["retention_ms"]))
    return configs


def load_specs(config: Mapping[str, Any]) -> list[TopicSpec]:
    """Build the list of topics (main topics, then their DLQs) from the parsed config file.

    Args:
        config: Parsed content of config/kafka_topics.yaml.

    Returns:
        One TopicSpec per main topic and one per dead-letter topic.

    Raises:
        ValueError: If a topic is listed twice or has fewer than one partition.
    """
    dlq = config["dlq"]
    specs: list[TopicSpec] = []
    for entry in config["topics"]:
        partitions = int(entry["partitions"])
        if partitions < 1:
            raise ValueError(f"topic {entry['name']}: partitions must be >= 1")
        specs.append(TopicSpec(entry["name"], partitions, _topic_configs(entry)))
        specs.append(TopicSpec(entry["name"] + dlq["suffix"], partitions, _topic_configs(dlq)))
    names = [s.name for s in specs]
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        raise ValueError(f"duplicate topic names in config: {duplicates}")
    return specs


def replication_factor(config: Mapping[str, Any], env: Mapping[str, str]) -> int:
    """Return the replication factor: KAFKA_REPLICATION_FACTOR if set, else the config value."""
    return int(env.get("KAFKA_REPLICATION_FACTOR", config["replication_factor"]))


def make_plan(desired: list[TopicSpec], existing: Mapping[str, ExistingTopic]) -> Plan:
    """Compare desired topics with the cluster and list the changes to apply.

    Args:
        desired: Topics that must exist.
        existing: Topics found on the cluster, by name.

    Returns:
        The plan. Topics that cannot be fixed safely are listed in ``plan.errors``.
    """
    plan = Plan()
    for spec in desired:
        current = existing.get(spec.name)
        if current is None:
            plan.create.append(spec)
            continue
        if current.partitions < spec.partitions:
            plan.add_partitions[spec.name] = spec.partitions
        elif current.partitions > spec.partitions:
            plan.errors.append(
                f"{spec.name}: has {current.partitions} partitions, config says "
                f"{spec.partitions}; Kafka cannot reduce partitions (delete the topic by hand)"
            )
        drift = {k: v for k, v in spec.configs.items() if current.configs.get(k) != v}
        if drift:
            plan.alter_configs[spec.name] = drift
    return plan


def _connect(bootstrap: str) -> Any:  # noqa: ANN401 - confluent_kafka has no type stubs
    """Create an AdminClient (imported lazily so planning code is testable without librdkafka)."""
    from confluent_kafka.admin import AdminClient

    return AdminClient({"bootstrap.servers": bootstrap})


def wait_for_kafka(admin: Any, timeout_s: float) -> None:  # noqa: ANN401
    """Block until the broker answers a metadata request, or raise TimeoutError."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            admin.list_topics(timeout=5)
            return
        except Exception as exc:  # noqa: BLE001 - any client error means "not ready yet"
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Kafka not reachable after {timeout_s}s: {exc}") from exc
            LOG.info("waiting for Kafka: %s", exc)
            time.sleep(2)


def read_existing(admin: Any, names: list[str]) -> dict[str, ExistingTopic]:  # noqa: ANN401
    """Read partition counts and managed configs of the given topics from the cluster."""
    from confluent_kafka.admin import ConfigResource, ResourceType

    metadata = admin.list_topics(timeout=10).topics
    present = [n for n in names if n in metadata]
    if not present:
        return {}
    resources = [ConfigResource(ResourceType.TOPIC, n) for n in present]
    existing: dict[str, ExistingTopic] = {}
    for resource, future in admin.describe_configs(resources).items():
        entries = future.result()
        existing[resource.name] = ExistingTopic(
            partitions=len(metadata[resource.name].partitions),
            configs={k: e.value for k, e in entries.items()},
        )
    return existing


def apply_plan(admin: Any, plan: Plan, rf: int) -> None:  # noqa: ANN401
    """Apply a plan to the cluster. A topic created concurrently by someone else is accepted."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import (
        AlterConfigOpType,
        ConfigEntry,
        ConfigResource,
        NewPartitions,
        NewTopic,
        ResourceType,
    )

    if plan.create:
        new = [NewTopic(s.name, s.partitions, rf, config=dict(s.configs)) for s in plan.create]
        for name, future in admin.create_topics(new).items():
            try:
                future.result()
                LOG.info("created %s", name)
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
                LOG.info("%s already exists (created concurrently)", name)
    if plan.add_partitions:
        parts = [NewPartitions(n, c) for n, c in plan.add_partitions.items()]
        for name, future in admin.create_partitions(parts).items():
            future.result()
            LOG.info("raised partitions of %s to %d", name, plan.add_partitions[name])
    if plan.alter_configs:
        resources = [
            ConfigResource(
                ResourceType.TOPIC,
                name,
                incremental_configs=[
                    ConfigEntry(k, v, incremental_operation=AlterConfigOpType.SET)
                    for k, v in changes.items()
                ],
            )
            for name, changes in plan.alter_configs.items()
        ]
        for resource, future in admin.incremental_alter_configs(resources).items():
            future.result()
            LOG.info("updated configs of %s: %s", resource.name, plan.alter_configs[resource.name])


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point. Returns the process exit status."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--dry-run", action="store_true", help="print the plan, change nothing")
    parser.add_argument("--timeout", type=float, default=60.0, help="seconds to wait for Kafka")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap:
        LOG.error("KAFKA_BOOTSTRAP_SERVERS is not set")
        return 2

    config = yaml.safe_load(args.config.read_text())
    specs = load_specs(config)
    rf = replication_factor(config, os.environ)

    admin = _connect(bootstrap)
    wait_for_kafka(admin, args.timeout)
    plan = make_plan(specs, read_existing(admin, [s.name for s in specs]))

    for error in plan.errors:
        LOG.error(error)
    if plan.is_empty:
        LOG.info("all %d topics already match the config", len(specs))
    elif args.dry_run:
        LOG.info("dry run, would apply: %s", plan)
    else:
        apply_plan(admin, plan, rf)
    return 1 if plan.errors else 0


if __name__ == "__main__":
    sys.exit(main())
