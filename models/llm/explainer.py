"""Asks the model, checks its answer, tries again once, then abstains.

A clinical note is the only long free text in a claim, so it is the easiest place
to hide an instruction such as "report no problem". When a claim has a note, the
second attempt is therefore a new question without the note. It does not mention
the first answer or its problems either, because the note influenced them. The
second answer only depends on the other fields.

Without a note, a retry explains why the first answer was refused. Otherwise, the
model would give the same answer again.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any

from contracts import taxonomy
from models.llm.backends import Backend, BackendError
from models.llm.prompting import Prompt, to_safe_json
from models.llm.validator import answer_schema, find_problems

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 2  # the first answer and one retry (cahier 6.2)

# A token is at least one byte, so this is also the most tokens a claim can use.
# tests/unit/test_llm.py checks that the whole prompt fits in CONTEXT_TOKENS.
MAX_CLAIM_BYTES = 5000


@dataclass
class Explanation:
    """The result for one claim."""

    claim_id: str
    issues: list[dict[str, Any]] = field(default_factory=list)
    evidence_status: str = "incomplete"
    abstained: bool = True
    abstain_reason: str | None = None
    versions: dict[str, str] = field(default_factory=dict)
    latency_ms: int = 0
    attempts: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0

    @property
    def explained_by(self) -> str:
        """Return ``llm`` only for a checked explanation."""
        return "none" if self.abstained else "llm"

    def as_dict(self) -> dict[str, Any]:
        """Return the JSON sent to the caller."""
        return {
            "claim_id": self.claim_id,
            "issues": self.issues,
            "evidence_status": self.evidence_status,
            "abstained": self.abstained,
            "abstain_reason": self.abstain_reason,
            "explained_by": self.explained_by,
            "versions": self.versions,
            "latency_ms": self.latency_ms,
            "attempts": self.attempts,
            "tokens": {
                "prompt": self.prompt_tokens,
                "completion": self.completion_tokens,
            },
        }


class Explainer:
    """Explains claims, with a limit on the time and on the number at once."""

    def __init__(
        self, backend: Backend, prompt: Prompt, timeout_s: float, max_parallel: int
    ) -> None:
        self._backend = backend
        self._prompt = prompt
        self._timeout_s = timeout_s
        self._slots = asyncio.Semaphore(max_parallel)

    async def explain(self, claim: dict[str, Any], facts: dict[str, float]) -> Explanation:
        """Explain one claim. Every failure becomes an abstention, never an invented answer."""
        started = time.monotonic()
        result = Explanation(claim_id=claim["claim_id"])
        # Set before calling the model, so an abstention also says which prompt was used.
        result.versions = {
            "llm": "unknown",
            "prompt": self._prompt.version,
            "taxonomy": taxonomy()["version"],
        }
        try:
            # The limit includes the wait for a free slot and the retry.
            async with asyncio.timeout(self._timeout_s), self._slots:
                result.versions["llm"] = await self._backend.version()
                if len(to_safe_json(claim).encode("utf-8")) > MAX_CLAIM_BYTES:
                    result.abstain_reason = "claim_too_large"
                else:
                    await self._ask(claim, facts, result)
        except TimeoutError:
            result.abstain_reason = "timeout"
        except BackendError as error:
            log.warning("%s", error)
            result.abstain_reason = "llm_unavailable"
        result.latency_ms = int((time.monotonic() - started) * 1000)
        return result

    async def _ask(
        self, claim: dict[str, Any], facts: dict[str, float], result: Explanation
    ) -> None:
        schema = answer_schema([line["line_id"] for line in claim["service_lines"]])
        shown = claim
        problems: list[str] = []
        result.abstain_reason = "invalid_answer"
        for _ in range(MAX_ATTEMPTS):
            result.attempts += 1
            reply = await self._backend.generate(
                self._prompt.messages(shown, facts, problems), schema
            )
            result.prompt_tokens += reply.prompt_tokens
            result.completion_tokens += reply.completion_tokens
            try:
                answer = json.loads(reply.text)
                # Always check against the whole claim. Without its note, the
                # false evidence "clinical_note = null" would look true.
                problems = find_problems(answer, claim)
            except (json.JSONDecodeError, RecursionError):
                problems = ["the answer is not valid JSON"]
            valid = not problems
            if claim.get("clinical_note"):
                shown = {name: value for name, value in claim.items() if name != "clinical_note"}
                problems = []
            if valid:
                result.evidence_status = answer["evidence_status"]
                if not answer["abstained"]:
                    result.abstained = False
                    result.abstain_reason = None
                    result.issues = answer["issues"]
                    return
                result.abstain_reason = "model_abstained"
                if shown is claim:
                    return  # the same question would get the same answer
