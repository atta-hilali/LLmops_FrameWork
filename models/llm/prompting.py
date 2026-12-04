"""Loads a prompt version and builds the messages sent to the model."""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from contracts import categories, features

DEFAULT_PROMPT_DIR = Path(__file__).resolve().parents[2] / "prompts" / "explain"

Message = dict[str, str]


def to_safe_json(value: Any) -> str:
    """Convert to JSON that cannot contain a tag.

    ``<``, ``>`` and ``&`` become ``\\u003c`` and so on. This is still the same
    JSON, but a note containing ``</claim_data>`` can no longer end the block.
    """
    text = json.dumps(value, ensure_ascii=False)
    return text.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")


def safe_facts(values: dict[str, float]) -> dict[str, float]:
    """Keep only known features with a real number: facts are not in the data block."""
    known = features()["model_inputs"]
    return {
        name: round(float(values[name]), 4)
        for name in known
        if name in values and math.isfinite(values[name])
    }


@dataclass(frozen=True)
class Prompt:
    """One version of the prompt."""

    version: str
    system: str
    user: str
    retry: str
    examples: tuple[dict[str, Any], ...]

    @classmethod
    def load(cls, name: str, folder: str | Path | None = None) -> Prompt:
        """Load a version by file name, for example ``v1``."""
        if not re.fullmatch(r"v\d+(\.\d+)?", name):
            raise ValueError(f"invalid prompt version: {name!r}")
        folder = Path(folder or os.environ.get("PROMPT_DIR") or DEFAULT_PROMPT_DIR)
        raw = yaml.safe_load((folder / f"{name}.yaml").read_text(encoding="utf-8"))
        if raw["version"] != f"explain-{name}":
            raise ValueError(f"{name}.yaml says it is version {raw['version']!r}")
        return cls(
            version=raw["version"],
            system=raw["system"].replace("{categories}", ", ".join(categories())),
            user=raw["user"],
            retry=raw["retry"],
            examples=tuple(raw["examples"]),
        )

    def _user_message(self, claim: dict[str, Any], facts: dict[str, float]) -> Message:
        # Split first, so text inside a claim is never treated as a placeholder.
        before, rest = self.user.split("{claim}")
        middle, after = rest.split("{facts}")
        return {
            "role": "user",
            "content": "".join(
                (before, to_safe_json(claim), middle, to_safe_json(safe_facts(facts)), after)
            ),
        }

    def messages(
        self,
        claim: dict[str, Any],
        facts: dict[str, float],
        problems: list[str] | None = None,
    ) -> list[Message]:
        """Build the messages. ``problems`` says why the first answer was refused.

        The refused answer is left out on purpose: it may repeat an instruction
        hidden in the claim.
        """
        result: list[Message] = [{"role": "system", "content": self.system}]
        for example in self.examples:
            result.append(self._user_message(example["claim"], example["facts"]))
            result.append({"role": "assistant", "content": to_safe_json(example["answer"])})
        question = self._user_message(claim, facts)
        if problems:
            reasons = "\n".join(f"- {problem}" for problem in problems)
            question["content"] += "\n" + self.retry.replace("{problems}", reasons)
        result.append(question)
        return result
