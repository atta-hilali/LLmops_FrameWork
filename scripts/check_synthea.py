"""Shows the Synthea mapping coverage, then checks claims built from real Synthea data.

Usage: python -m scripts.check_synthea SYNTHEA_CSV_FOLDER [CLAIMS]
"""

from __future__ import annotations

import random
import sys
from collections import Counter
from datetime import UTC, datetime, timedelta

from contracts import validation_errors
from simulators.claim_generator.errors import ERROR_TYPES, find_errors
from simulators.claim_generator.generator import ClaimGenerator, GeneratorSettings
from simulators.claim_generator.synthea.loader import SyntheaVisits, load_visits

CHECKED_CODES = ("77067", "12001")  # mammography and wound repair


def main() -> None:
    """Print the report. Stop with an error if a claim or its truth is wrong."""
    folder = sys.argv[1]
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
    loaded = load_visits(folder)
    print(loaded.coverage.report(top=15))

    settings = GeneratorSettings.load()
    rng = random.Random("synthea-check")
    visits = SyntheaVisits(loaded.visits, rng, "check")
    generator = ClaimGenerator(settings, visits.next, rng, "check")
    start = datetime(2026, 3, 1, tzinfo=UTC)
    codes: Counter[str] = Counter()
    errors: Counter[str] = Counter()
    for i in range(count):
        item = generator.next(start + timedelta(seconds=36 * i))
        claim = item.claim
        problems = validation_errors("claim", claim)
        if problems:
            raise SystemExit(f"{claim['claim_id']} breaks the contract: {problems}")
        injected = {error["error_type"] for error in item.truth["payload"]["errors"]}
        found = find_errors(
            claim,
            datetime.fromisoformat(claim["event_time"]).date(),
            settings.auth_exempt[claim["payer_id"]],
        )
        if found != injected - {"duplicate"}:
            raise SystemExit(f"{claim['claim_id']}: the truth says {injected}, found {found}")
        codes.update(line["procedure_code"] for line in claim["service_lines"])
        errors.update(injected)

    print(f"\n{count} claims from Synthea visits: all valid, and every truth is exact")
    print(f"  injected errors: {dict(errors.most_common())}")
    print(f"  most common procedures: {dict(codes.most_common(8))}")
    for code in CHECKED_CODES:
        print(f"  lines with {code}: {codes[code]}")
    missing = sorted(set(ERROR_TYPES) - set(errors))
    if missing:
        raise SystemExit(f"these errors never happen: {missing}")


if __name__ == "__main__":
    main()
