"""Starts Person B's retraining flow through the Prefect API."""

from __future__ import annotations

from typing import Any

import httpx

FLOW, DEPLOYMENT = "retrain", "default"


class PrefectClient:
    """Calls the Prefect API, for example at http://prefect:4200/api."""

    def __init__(self, api_url: str, transport: httpx.BaseTransport | None = None) -> None:
        self._client = httpx.Client(
            base_url=api_url.rstrip("/"), timeout=10.0, transport=transport
        )

    def start_retraining(self, key: str, parameters: dict[str, Any]) -> str:
        """Start the flow and return the ID of its run.

        Prefect returns the existing run when ``key`` was already used, so this
        is safe to call again after a lost answer.
        """
        found = self._client.get(f"/deployments/name/{FLOW}/{DEPLOYMENT}")
        found.raise_for_status()
        created = self._client.post(
            f"/deployments/{found.json()['id']}/create_flow_run",
            json={"parameters": parameters, "idempotency_key": key},
        )
        created.raise_for_status()
        return str(created.json()["id"])

    def close(self) -> None:
        """Close the connections."""
        self._client.close()
