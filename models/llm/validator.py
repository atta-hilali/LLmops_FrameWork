"""Checks an LLM answer against the claim. Anything that cannot be proven is refused.

An evidence item has one of two forms:
    field.path = exact value      prior_auth.valid_until = 2026-02-25
    note: "exact quote"           note: "low back pain for 6 weeks"

The problems returned here are sent back to the model when it tries again. They
never contain text from the model or the claim, so an instruction hidden in a
note cannot use them to reach the trusted part of the prompt.
"""

from __future__ import annotations

import json
import re
from decimal import Decimal, InvalidOperation
from typing import Any

from jsonschema import Draft202012Validator

from contracts import categories

MIN_QUOTE_LENGTH = 8
MAX_ISSUES = 3
MAX_EVIDENCE = 5

# Optional fields: a claim without one is the same as a claim where it is null.
_OPTIONAL_FIELDS = frozenset({"prior_auth", "attachments", "clinical_note"})
_STEP = re.compile(r"([a-z_]+)((?:\[[A-Za-z0-9_-]+\])*)")
_QUOTE = re.compile(r'note:\s*"(.+)"', re.DOTALL)
_MISSING = object()


def answer_schema(line_ids: list[str]) -> dict[str, Any]:
    """Return the JSON schema of an answer. It only allows the claim's own line IDs."""
    text = {"type": "string", "minLength": 1, "maxLength": 400}
    return {
        "type": "object",
        "additionalProperties": False,
        "required": ["abstained", "evidence_status", "issues"],
        "properties": {
            "abstained": {"type": "boolean"},
            "evidence_status": {"enum": ["sufficient", "incomplete", "conflicting"]},
            "issues": {
                "type": "array",
                "maxItems": MAX_ISSUES,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": [
                        "line_ids", "category", "reason", "evidence", "suggested_fix",
                    ],
                    "properties": {
                        "line_ids": {
                            "type": "array",
                            "items": {"enum": line_ids},
                            "maxItems": len(line_ids),
                        },
                        "category": {"enum": categories()},
                        "reason": text,
                        "evidence": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": MAX_EVIDENCE,
                            "items": text,
                        },
                        "suggested_fix": text,
                    },
                },
            },
        },
    }  # fmt: skip


def _resolve(claim: dict[str, Any], path: str) -> Any:
    """Return the value at ``path``, or ``_MISSING``.

    A list item is chosen by position, such as ``diagnosis_codes[0]``, or by line
    ID for service lines, such as ``service_lines[L2].charge``.
    """
    current: Any = claim
    for position, step in enumerate(path.split(".")):
        match = _STEP.fullmatch(step)
        if match is None or not isinstance(current, dict):
            return _MISSING
        name, selectors = match.groups()
        if name in current:
            current = current[name]
        elif position == 0 and name in _OPTIONAL_FIELDS:
            current = None
        else:
            return _MISSING
        for selector in re.findall(r"\[([^\]]+)\]", selectors):
            if not isinstance(current, list):
                return _MISSING
            by_line_id = [
                item
                for item in current
                if isinstance(item, dict) and item.get("line_id") == selector
            ]
            if by_line_id:
                current = by_line_id[0]
            elif selector.isascii() and selector.isdigit() and int(selector) < len(current):
                current = current[int(selector)]
            else:
                return _MISSING
    return current


def _same_value(actual: Any, text: str) -> bool:
    """Return True when ``text`` is exactly ``actual``. Only 900 and 900.0 may differ."""
    if isinstance(actual, str):
        return text in (actual, json.dumps(actual), json.dumps(actual, ensure_ascii=False))
    if actual is None or isinstance(actual, bool):
        return text == json.dumps(actual)
    if isinstance(actual, int | float):
        try:
            return Decimal(text) == Decimal(str(actual))
        except InvalidOperation:
            return False
    try:
        return json.loads(text) == actual
    except (json.JSONDecodeError, RecursionError):
        return False


def evidence_is_valid(evidence: str, claim: dict[str, Any]) -> bool:
    """Return True when the evidence really is in the claim."""
    evidence = evidence.strip()
    quote = _QUOTE.fullmatch(evidence)
    if quote:
        words = quote.group(1).strip()
        return len(words) >= MIN_QUOTE_LENGTH and words in (claim.get("clinical_note") or "")
    path, separator, value = evidence.partition("=")
    if not separator:
        return False
    actual = _resolve(claim, path.strip())
    return actual is not _MISSING and _same_value(actual, value.strip())


def _location(path: Any) -> str:
    return ".".join(str(part) for part in path) or "answer"


def find_problems(answer: Any, claim: dict[str, Any]) -> list[str]:
    """Return every reason to refuse the answer. An empty list means it is valid."""
    line_ids = [line["line_id"] for line in claim["service_lines"]]
    errors = list(Draft202012Validator(answer_schema(line_ids)).iter_errors(answer))
    if errors:
        # Property names in an answer also come from the model, so only known
        # names and positions are safe to repeat.
        return sorted(
            {f"{_location(e.absolute_path)}: breaks rule '{e.validator}'" for e in errors}
        )

    issues = answer["issues"]
    if answer["abstained"]:
        return ["issues must be [] when abstained is true"] if issues else []
    if not issues:
        return ["there is no issue, so abstained must be true"]
    return [
        f"issues.{i}.evidence.{j}: is not an exact copy from claim_data"
        for i, issue in enumerate(issues)
        for j, evidence in enumerate(issue["evidence"])
        if not evidence_is_valid(evidence, claim)
    ]
