"""Connects the payer simulator to Kafka.

Reads ``claims.submitted`` in its own consumer group, sends invalid claims to
``claims.submitted.dlq``, and sends each answer to ``payer.responses`` when the
simulated clock reaches its release time. The truth record is saved before the
answer is sent, as the claim generator does.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import contracts
from simulators.claim_generator.producer import ClaimProducer, encode
from simulators.claim_generator.truth_store import TruthStore
from simulators.payer_simulator.simulator import PayerSimulator, dead_letter

log = logging.getLogger(__name__)

CLAIMS_TOPIC = "claims.submitted"
RESPONSES_TOPIC = "payer.responses"
DLQ_SUFFIX = contracts.topics()["dead_letter"]["suffix"]


def read_scenarios(path: Path) -> list[str]:
    """Active scenario IDs, one per line, in the order they were switched on."""
    if not path.exists():
        return []
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def release(sim: PayerSimulator, responses: ClaimProducer, truth: TruthStore | None) -> int:
    """Send every answer that is due. Return how many were sent.

    An answer that breaks the contract is not sent and stays in the queue, where
    ``status`` shows it: it is never dropped.
    """
    due = sim.due_answers()
    good = []
    for claim_id, response, record in due:
        errors = contracts.validation_errors("response", response)
        if errors:
            log.error("answer to %s breaks the contract, kept in the queue: %s", claim_id, errors)
            continue
        good.append((claim_id, response, record))
    if not good:
        return 0
    if truth is not None:
        truth.add([record for _, _, record in good])  # truth first, then the answer
    for claim_id, response, _ in good:
        responses.send(claim_id, encode(response))
    responses.close()  # waits until Kafka confirmed every answer, or raises
    sim.queue.mark_sent([claim_id for claim_id, _, _ in good], sim.clock.now())
    return len(good)


def run(
    sim: PayerSimulator,
    consumer: Any,
    responses: ClaimProducer,
    dead_letters: ClaimProducer,
    truth: TruthStore | None,
    scenarios_file: Path,
    release_interval: float,
    should_stop: Callable[[], bool] = lambda: False,
) -> None:
    """Main loop: consume claims, and release due answers every ``release_interval`` s."""
    consumer.subscribe([CLAIMS_TOPIC])
    next_release = 0.0
    while not should_stop():
        message = consumer.poll(0.5)
        if message is not None:
            if message.error() is not None:
                log.warning("Kafka: %s", message.error())
            else:
                _handle(sim, message, dead_letters)
                # Only after the answer (or the dead letter) is safely stored.
                consumer.commit(message=message, asynchronous=False)
        if time.monotonic() >= next_release:
            sim.set_scenarios(read_scenarios(scenarios_file))
            sent = release(sim, responses, truth)
            if sent:
                log.info("released %d answers (%s)", sent, sim.queue.counts())
            if truth is not None:
                truth.flush_due()  # the last group of truth rows must reach Delta too
            next_release = time.monotonic() + release_interval


def _handle(sim: PayerSimulator, message: Any, dead_letters: ClaimProducer) -> None:
    raw = message.value() or b""
    claim, reasons = sim.validate(raw)
    if claim is None:
        key = message.key().decode("utf-8", errors="replace") if message.key() else None
        letter = dead_letter(
            reasons, message.topic(), message.partition(), message.offset(), key, raw
        )
        dead_letters.send(key or "", encode(letter))
        dead_letters.close()
        log.info("claim at offset %d sent to the dead letters: %s", message.offset(), reasons)
        return
    sim.receive(claim)
