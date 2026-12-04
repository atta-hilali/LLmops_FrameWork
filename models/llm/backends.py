"""Where answers come from: Ollama, or fixed rules for tests and demos without a model."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Protocol

import httpx

from models.llm.prompting import Message

# The prompt and the answer must fit in the context window. Otherwise the start of
# the prompt, which has the safety rules, could be cut off. The explainer refuses
# larger claims for this reason.
CONTEXT_TOKENS = 10240
MAX_ANSWER_TOKENS = 600


class BackendError(RuntimeError):
    """The model could not answer."""


@dataclass(frozen=True)
class Reply:
    """Raw answer of the model."""

    text: str
    prompt_tokens: int = 0
    completion_tokens: int = 0


class Backend(Protocol):
    """Anything that can answer a prompt."""

    async def version(self) -> str:
        """Return the exact model version, saved with every prediction."""

    async def generate(self, messages: list[Message], schema: dict[str, Any]) -> Reply:
        """Answer with JSON that follows ``schema``."""

    async def is_ready(self) -> bool:
        """Return True when the model can answer."""

    async def close(self) -> None:
        """Close open connections."""


class OllamaBackend:
    """Uses an Ollama server and its structured JSON output."""

    def __init__(
        self,
        base_url: str,
        model: str,
        timeout: float,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._model = model
        self._digest: str | None = None
        self._client = httpx.AsyncClient(
            base_url=base_url, timeout=timeout, transport=transport
        )

    async def _find_digest(self) -> str | None:
        response = await self._client.get("/api/tags")
        response.raise_for_status()
        for model in response.json().get("models", []):
            if model.get("name") == self._model:
                return str(model.get("digest") or "")[:12] or None
        return None

    async def version(self) -> str:
        """Return the model name and its digest: the same name can change over time."""
        if self._digest is None:
            try:
                self._digest = await self._find_digest()
            except (httpx.HTTPError, ValueError):
                return f"ollama/{self._model}"
        return f"ollama/{self._model}" + (f"@{self._digest}" if self._digest else "")

    async def generate(self, messages: list[Message], schema: dict[str, Any]) -> Reply:
        """Ask the model. Temperature 0 and a fixed seed make answers repeatable."""
        request = {
            "model": self._model,
            "messages": messages,
            "stream": False,
            "format": schema,
            "keep_alive": "30m",
            "options": {
                "temperature": 0,
                "seed": 42,
                "num_ctx": CONTEXT_TOKENS,
                "num_predict": MAX_ANSWER_TOKENS,
            },
        }
        try:
            response = await self._client.post("/api/chat", json=request)
            response.raise_for_status()
            body = response.json()
            return Reply(
                text=body["message"]["content"],
                prompt_tokens=int(body.get("prompt_eval_count") or 0),
                completion_tokens=int(body.get("eval_count") or 0),
            )
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
            raise BackendError(f"Ollama request failed: {type(error).__name__}") from error

    async def is_ready(self) -> bool:
        """Return True when Ollama runs and the model is downloaded."""
        try:
            return await self._find_digest() is not None
        except (httpx.HTTPError, ValueError):
            return False

    async def close(self) -> None:
        """Close the HTTP connections."""
        await self._client.aclose()


class FakeBackend:
    """Fixed answers without a model: reports an expired authorization, else abstains."""

    async def version(self) -> str:
        """Return a name that can never be mistaken for a real model."""
        return "fake-backend-1"

    async def generate(self, messages: list[Message], schema: dict[str, Any]) -> Reply:
        """Answer from the claim in the last message."""
        block = re.search(
            r"<claim_data>\s*(.*?)\s*</claim_data>", messages[-1]["content"], re.DOTALL
        )
        claim = json.loads(block.group(1)) if block else {}
        auth = claim.get("prior_auth")
        answer: dict[str, Any] = {
            "abstained": True,
            "evidence_status": "incomplete",
            "issues": [],
        }
        if auth and auth["valid_until"] < claim["date_of_service"]:
            answer = {
                "abstained": False,
                "evidence_status": "sufficient",
                "issues": [
                    {
                        "line_ids": [claim["service_lines"][-1]["line_id"]],
                        "category": "prior_authorization",
                        "reason": "The authorization ended before the date of service.",
                        "evidence": [
                            f"prior_auth.valid_until = {auth['valid_until']}",
                            f"date_of_service = {claim['date_of_service']}",
                        ],
                        "suggested_fix": "Get an authorization for the date of service.",
                    }
                ],
            }
        return Reply(json.dumps(answer))

    async def is_ready(self) -> bool:
        """Return True: there is nothing to load."""
        return True

    async def close(self) -> None:
        """Do nothing: there is nothing to close."""


def create_backend(name: str, base_url: str, model: str, timeout: float) -> Backend:
    """Create the backend chosen in the settings."""
    if name == "ollama":
        return OllamaBackend(base_url, model, timeout)
    if name == "fake":
        return FakeBackend()
    raise ValueError(f"unknown LLM_BACKEND: {name!r} (use 'ollama' or 'fake')")
