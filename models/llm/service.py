"""HTTP service that explains risky claims.

POST /explain   explain one claim
GET  /health    200 when the model is ready, otherwise 503
GET  /metrics   Prometheus metrics
"""

from __future__ import annotations

import json
import logging
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field, FiniteFloat

from contracts import validation_errors
from models.llm.backends import Backend, create_backend
from models.llm.explainer import Explainer
from models.llm.prompting import Prompt

log = logging.getLogger("llm_service")

REQUESTS = Counter(
    "shield_llm_requests_total",
    "Explained claims and abstentions",
    ["outcome", "reason"],
)
LATENCY = Histogram(
    "shield_llm_latency_seconds",
    "Time to explain one claim, including waiting and the retry",
    buckets=(0.25, 0.5, 1, 2, 3, 5, 8, 12, 15, 18, 20, 30, 60, 120, 300),
)
TOKENS = Counter("shield_llm_tokens_total", "Tokens used by the model", ["kind"])
RETRIES = Counter("shield_llm_retries_total", "Answers refused by the validator and retried")
IN_PROGRESS = Gauge("shield_llm_in_progress", "Claims being explained or waiting")


@dataclass(frozen=True)
class Settings:
    """Settings read from environment variables."""

    backend: str = "ollama"
    base_url: str = "http://ollama:11434"
    model: str = "qwen2.5:1.5b-instruct"
    prompt_version: str = "v1"
    timeout_s: float = 18.0
    max_parallel: int = 8

    @classmethod
    def from_env(cls) -> Settings:
        """Read the settings. A missing variable keeps its default."""
        env = os.environ
        return cls(
            backend=env.get("LLM_BACKEND", cls.backend),
            base_url=env.get("OLLAMA_URL", cls.base_url),
            model=env.get("LLM_MODEL", cls.model),
            prompt_version=env.get("PROMPT_VERSION", cls.prompt_version),
            timeout_s=float(env.get("LLM_TIMEOUT_S", cls.timeout_s)),
            max_parallel=int(env.get("LLM_MAX_PARALLEL", cls.max_parallel)),
        )


class ExplainRequest(BaseModel):
    """A claim, the facts calculated by the scoring job and the claim's risk score."""

    claim: dict[str, Any]
    features: dict[str, FiniteFloat] = Field(default_factory=dict)
    risk_score: FiniteFloat = Field(ge=0, le=1)


def create_app(settings: Settings | None = None, backend: Backend | None = None) -> FastAPI:
    """Create the service. Tests can pass their own backend."""
    settings = settings or Settings.from_env()
    prompt = Prompt.load(settings.prompt_version)  # a wrong version stops the service at once

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.backend = backend or create_backend(
            settings.backend, settings.base_url, settings.model, settings.timeout_s
        )
        app.state.explainer = Explainer(
            app.state.backend, prompt, settings.timeout_s, settings.max_parallel
        )
        yield
        await app.state.backend.close()

    app = FastAPI(title="Denial Shield LLM service", lifespan=lifespan)

    @app.post("/explain")
    async def explain(request: ExplainRequest) -> dict[str, Any]:
        """Explain one claim, or abstain."""
        errors = validation_errors("claim", request.claim)
        if errors:
            raise HTTPException(status_code=422, detail=errors[:10])
        with IN_PROGRESS.track_inprogress():
            result = await app.state.explainer.explain(request.claim, request.features)

        outcome = "abstained" if result.abstained else "explained"
        REQUESTS.labels(outcome, result.abstain_reason or "none").inc()
        LATENCY.observe(result.latency_ms / 1000)
        TOKENS.labels("prompt").inc(result.prompt_tokens)
        TOKENS.labels("completion").inc(result.completion_tokens)
        RETRIES.inc(max(0, result.attempts - 1))
        log.info(
            json.dumps(
                {
                    "event": "explained_claim",
                    "claim_id": result.claim_id,
                    "outcome": outcome,
                    "reason": result.abstain_reason,
                    "risk_score": request.risk_score,
                    "latency_ms": result.latency_ms,
                    "attempts": result.attempts,
                    "versions": result.versions,
                }
            )
        )
        return result.as_dict()

    @app.get("/health")
    async def health(response: Response) -> dict[str, Any]:
        """Say whether the model is ready, and which versions are in use."""
        ready = await app.state.backend.is_ready()
        if not ready:
            response.status_code = 503
        return {
            "status": "ok" if ready else "model not ready",
            "llm": await app.state.backend.version(),
            "prompt": prompt.version,
        }

    @app.get("/metrics")
    async def metrics() -> Response:
        """Return the metrics for Prometheus."""
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    """Start the service."""
    import uvicorn

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    log.addHandler(handler)
    log.setLevel(logging.INFO)
    log.propagate = False
    uvicorn.run(
        create_app(),
        host=os.environ.get("LLM_SERVICE_HOST", "127.0.0.1"),
        port=int(os.environ.get("LLM_SERVICE_PORT", "8000")),
        access_log=False,
    )


if __name__ == "__main__":
    main()
