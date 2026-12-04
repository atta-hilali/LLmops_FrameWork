"""Calls the LLM service for the risky claims of one micro-batch.

Every claim gets a result. Any problem becomes an abstention, so a slow or
broken LLM never stops scoring and never leads to an invented answer.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from typing import Any

import httpx

log = logging.getLogger(__name__)

_ISSUE_FIELDS = ("line_ids", "category", "reason", "evidence", "suggested_fix")


@dataclass(frozen=True)
class RiskyClaim:
    """A claim to explain."""

    claim_id: str
    claim_json: str
    risk_score: float
    facts: dict[str, float]


@dataclass(frozen=True)
class LlmSettings:
    """How to call the service."""

    url: str
    max_parallel: int
    timeout_seconds: float
    batch_budget_seconds: float


def abstention(claim_id: str, reason: str, latency_ms: int | None = None) -> dict[str, Any]:
    """Return the result for a claim without an explanation."""
    return {
        "claim_id": claim_id,
        "issues": [],
        "evidence_status": "incomplete",
        "abstained": True,
        "abstain_reason": reason,
        "explained_by": "none",
        "llm_version": None,
        "prompt_version": None,
        "llm_latency_ms": latency_ms,
        "llm_tokens": None,
    }


def read_answer(claim_id: str, body: dict[str, Any], latency_ms: int) -> dict[str, Any]:
    """Convert the service's answer to a row. A wrong format raises an error."""
    if body["claim_id"] != claim_id:
        raise ValueError("the answer is for another claim")
    issues = [{name: issue[name] for name in _ISSUE_FIELDS} for issue in body["issues"]]
    abstained = body["abstained"]
    if not isinstance(abstained, bool) or abstained == bool(issues):
        raise ValueError("an answer needs either issues or an abstention")
    return {
        "claim_id": claim_id,
        "issues": issues,
        "evidence_status": body["evidence_status"],
        "abstained": abstained,
        "abstain_reason": body["abstain_reason"],
        "explained_by": body["explained_by"],
        "llm_version": body["versions"]["llm"],
        "prompt_version": body["versions"]["prompt"],
        "llm_latency_ms": latency_ms,
        "llm_tokens": body["tokens"]["prompt"] + body["tokens"]["completion"],
    }


async def _explain(
    client: httpx.AsyncClient,
    slots: asyncio.Semaphore,
    claim: RiskyClaim,
    settings: LlmSettings,
    deadline: float,
) -> dict[str, Any]:
    async with slots:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return abstention(claim.claim_id, "llm_budget_exhausted")
        started = time.monotonic()

        def elapsed() -> int:
            return int((time.monotonic() - started) * 1000)

        try:
            # asyncio.timeout limits the whole call. An httpx timeout would only
            # limit each step, such as connecting or reading.
            async with asyncio.timeout(min(settings.timeout_seconds, remaining)):
                response = await client.post(
                    "/explain",
                    json={
                        "claim": json.loads(claim.claim_json),
                        "features": claim.facts,
                        "risk_score": claim.risk_score,
                    },
                )
            response.raise_for_status()
            return read_answer(claim.claim_id, response.json(), elapsed())
        except TimeoutError:
            return abstention(claim.claim_id, "timeout", elapsed())
        except httpx.HTTPError as error:
            log.warning("claim %s: LLM call failed: %s", claim.claim_id, type(error).__name__)
            # A 4xx answer means the service works but refuses this claim.
            refused = isinstance(error, httpx.HTTPStatusError) and error.response.is_client_error
            reason = "claim_refused" if refused else "llm_unavailable"
            return abstention(claim.claim_id, reason, elapsed())
        except (ValueError, KeyError, TypeError) as error:
            log.warning("claim %s: invalid data: %s", claim.claim_id, type(error).__name__)
            return abstention(claim.claim_id, "invalid_answer", elapsed())


async def explain_all(
    claims: list[RiskyClaim],
    settings: LlmSettings,
    transport: httpx.AsyncBaseTransport | None = None,
) -> list[dict[str, Any]]:
    """Explain the claims, riskiest first, until the time for this batch is up."""
    deadline = time.monotonic() + settings.batch_budget_seconds
    slots = asyncio.Semaphore(settings.max_parallel)
    ordered = sorted(claims, key=lambda claim: (-claim.risk_score, claim.claim_id))
    async with httpx.AsyncClient(
        base_url=settings.url, timeout=None, transport=transport
    ) as client:
        return await asyncio.gather(
            *(_explain(client, slots, claim, settings, deadline) for claim in ordered)
        )
