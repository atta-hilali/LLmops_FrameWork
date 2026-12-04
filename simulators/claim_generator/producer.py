"""Sends messages to Kafka without loss or reordering."""

from __future__ import annotations

import json
import random
from typing import Any

PRODUCER_CONFIG = {
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "lz4",
    "linger.ms": 20,
}


class DeliveryError(RuntimeError):
    """Kafka did not confirm at least one message."""


def encode(message: dict[str, Any]) -> bytes:
    """Encode a message as compact JSON."""
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class ClaimProducer:
    """Kafka producer that reports every message Kafka did not confirm."""

    def __init__(self, bootstrap_servers: str, topic: str, producer: Any = None) -> None:
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer({"bootstrap.servers": bootstrap_servers, **PRODUCER_CONFIG})
        self._producer = producer
        self._topic = topic
        self.delivered = 0
        self.errors: list[str] = []

    def _on_delivery(self, error: Any, _message: Any) -> None:
        if error is None:
            self.delivered += 1
        else:
            self.errors.append(str(error))

    def send(self, key: str, value: bytes) -> None:
        """Queue a message. Wait when the local queue is full."""
        while True:
            try:
                self._producer.produce(
                    self._topic,
                    key=key.encode("utf-8"),
                    value=value,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self._producer.poll(0.5)
        self._producer.poll(0)

    def close(self, timeout: float = 60.0) -> None:
        """Wait for Kafka to confirm every message, or raise :class:`DeliveryError`."""
        waiting = self._producer.flush(timeout)
        if waiting or self.errors:
            first = f" First error: {self.errors[0]}" if self.errors else ""
            raise DeliveryError(
                f"{waiting} messages were not confirmed and {len(self.errors)} failed.{first}"
            )


def malformed_message(rng: random.Random, good: dict[str, Any]) -> bytes:
    """Return a broken version of a claim, to test the dead-letter topic."""
    kind = rng.choice(("not_json", "wrong_type", "missing_field", "bad_version", "bad_charge"))
    if kind == "not_json":
        return encode(good)[:-15]
    broken = json.loads(encode(good))
    if kind == "wrong_type":
        broken["service_lines"] = "none"
    elif kind == "missing_field":
        del broken["payer_id"]
    elif kind == "bad_version":
        broken["schema_version"] = "99.0"
    else:
        broken["service_lines"][0]["charge"] = -1.0
    return encode(broken)
