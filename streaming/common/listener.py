"""Sends the health of each query to the Prometheus Pushgateway."""

from __future__ import annotations

import json
import logging

from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
from pyspark.sql.streaming import StreamingQueryListener

from streaming.common.health import METRICS, PREFIX, QueryHealth

log = logging.getLogger(__name__)

_PUSH_TIMEOUT_SECONDS = 2


class HealthListener(StreamingQueryListener):
    """Sends metrics after each micro-batch. A failure here never stops a query."""

    def __init__(self, job: str, gateway: str, trigger_interval_seconds: float) -> None:
        super().__init__()
        self._job = job
        self._gateway = gateway
        self._trigger_interval_seconds = trigger_interval_seconds
        self._queries: dict[str, tuple[QueryHealth, CollectorRegistry, dict[str, Gauge]]] = {}

    def _query(self, name: str) -> tuple[QueryHealth, CollectorRegistry, dict[str, Gauge]]:
        if name not in self._queries:
            registry = CollectorRegistry()
            gauges = {
                metric: Gauge(PREFIX + metric, text, registry=registry)
                for metric, text in METRICS.items()
            }
            health = QueryHealth(self._trigger_interval_seconds)
            self._queries[name] = (health, registry, gauges)
        return self._queries[name]

    def onQueryStarted(self, event) -> None:  # noqa: N802 (name set by Spark)
        """Record that a query started."""
        log.info("query %s started, ID %s", event.name, event.id)

    def onQueryProgress(self, event) -> None:  # noqa: N802
        """Send the metrics of the micro-batch that just ended."""
        try:
            progress = json.loads(event.progress.json)
            name = progress.get("name") or progress["id"]
            health, registry, gauges = self._query(name)
            for metric, value in health.update(progress).items():
                gauges[metric].set(value)
            push_to_gateway(
                self._gateway,
                job=self._job,
                grouping_key={"query": name},
                registry=registry,
                timeout=_PUSH_TIMEOUT_SECONDS,
            )
        except Exception:  # monitoring must never stop the data
            log.warning("could not send the metrics", exc_info=True)

    def onQueryIdle(self, event) -> None:  # noqa: N802
        """Do nothing: an idle query has no new metrics."""

    def onQueryTerminated(self, event) -> None:  # noqa: N802
        """Record that a query stopped, and why."""
        log.info("query %s stopped, error: %s", event.id, event.exception)
