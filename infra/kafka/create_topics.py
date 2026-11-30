"""Creates the Kafka topics in contracts/topics.yaml. Safe to run again.

An existing topic with the wrong number of partitions is an error. Adding
partitions would send a claim's new messages to another partition than its
older ones, so their order would be lost.
"""

from __future__ import annotations

import os
from typing import Any

from contracts import topics

_DAY_MS = 24 * 60 * 60 * 1000


def topic_settings() -> dict[str, tuple[int, dict[str, str]]]:
    """Return the number of partitions and the settings of every topic."""

    def settings(topic: dict[str, Any]) -> tuple[int, dict[str, str]]:
        days = topic["retention_days"]
        if days is None:
            return topic["partitions"], {"cleanup.policy": "compact"}
        return topic["partitions"], {
            "cleanup.policy": "delete",
            "retention.ms": str(days * _DAY_MS),
        }

    contract = topics()
    result = {name: settings(topic) for name, topic in contract["topics"].items()}
    dead_letter = contract["dead_letter"]
    for source in dead_letter["sources"]:
        result[source + dead_letter["suffix"]] = settings(dead_letter)
    return result


def main() -> None:
    """Create the missing topics, then check every topic."""
    from confluent_kafka.admin import AdminClient, NewTopic

    servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    replication = int(os.environ.get("KAFKA_REPLICATION_FACTOR", "1"))
    admin = AdminClient({"bootstrap.servers": servers})
    wanted = topic_settings()

    existing = admin.list_topics(timeout=30).topics
    missing = [
        NewTopic(name, partitions, replication, config=config)
        for name, (partitions, config) in wanted.items()
        if name not in existing
    ]
    if missing:
        for result in admin.create_topics(missing).values():
            result.result(timeout=30)

    for name, (partitions, _) in wanted.items():
        found = len(admin.list_topics(name, timeout=30).topics[name].partitions)
        if found != partitions:
            raise SystemExit(f"{name} has {found} partitions instead of {partitions}")
        print(f"topic ready: {name} ({partitions} partitions)")


if __name__ == "__main__":
    main()
