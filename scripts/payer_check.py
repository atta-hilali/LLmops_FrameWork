"""Checks the loop with the payer simulator: claims, answers, SS1 and the truth.

It runs in the generator's image, with the accounts of the lake and of the truth.
scripts/e2e.py compares the result with what was sent.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from typing import Any

from deltalake import DeltaTable
from stack_report import check_dead_letters, read_topic

from contracts import validation_errors
from monitoring.drift.__main__ import read_table
from monitoring.drift.__main__ import storage_options as lake_options
from simulators.claim_generator.truth_store import storage_options as truth_options


def kafka_answers() -> dict[str, Any]:
    """Count the answers in payer.responses, and those that break the contract."""
    messages = [json.loads(value) for _, value, _ in read_topic("payer.responses")]
    return {
        "messages": len(messages),
        "claims": len({message["claim_id"] for message in messages}),
        "responses": len({message["response_id"] for message in messages}),
        "invalid": sum(bool(validation_errors("response", m)) for m in messages),
    }


def lake_settings(env: dict[str, str]) -> dict[str, str]:
    """Return the MinIO settings of the lake.

    The generator's container only has the truth's endpoint. It is the same
    MinIO, so it is used for the lake too. Without an endpoint, ``deltalake``
    would look for AWS credentials and fail with an unclear error.
    """
    endpoint = env.get("LAKE_S3_ENDPOINT") or env.get("TRUTH_S3_ENDPOINT", "")
    options = lake_options({**env, "LAKE_S3_ENDPOINT": endpoint})
    if options is None:
        raise SystemExit("payer_check: set LAKE_S3_ENDPOINT or TRUTH_S3_ENDPOINT")
    return options


def main() -> None:
    """Print the result as JSON."""
    env = dict(os.environ)
    lake = lake_settings(env)
    claims = read_table("silver.claims", ["claim_id", "line_count"], lake)
    lines = read_table(
        "silver.responses", ["response_id", "claim_id", "claim_status", "line_id"], lake
    )
    truth = (
        DeltaTable(env["TRUTH_TABLE_URI"], storage_options=truth_options())
        .to_pyarrow_table(columns=["record_type", "claim_id", "payload_json"], engine="datafusion")
        .to_pandas()
    )

    answers = lines.drop_duplicates("response_id")
    per_claim = answers["claim_id"].value_counts()
    answered = claims[claims["claim_id"].isin(answers["claim_id"])]
    injected = truth[truth["record_type"] == "injected_errors"]
    has_error = {
        row.claim_id: json.loads(row.payload_json)["has_error"] for row in injected.itertuples()
    }
    status = dict(zip(answers["claim_id"], answers["claim_status"], strict=True))
    judged = [claim for claim in status if claim in has_error]
    agree = sum(has_error[c] == (status[c] != "PAID") for c in judged)
    payer_outcomes = truth[truth["record_type"] == "payer_outcome"]

    result = {
        "kafka": kafka_answers(),
        "claims": len(claims),
        "answered_claims": int(per_claim.size),
        "claims_answered_more_than_once": int((per_claim > 1).sum()),
        "answers_for_unknown_claims": int((~answers["claim_id"].isin(claims["claim_id"])).sum()),
        "response_line_rows": len(lines),
        "response_line_keys": len(lines.drop_duplicates(["response_id", "line_id"])),
        "lines_of_answered_claims": int(answered["line_count"].sum()),
        "dead_letters": check_dead_letters("payer.responses")["different"],
        "claim_status": dict(Counter(status.values())),
        "truth_records": dict(Counter(truth["record_type"])),
        "truth_payer_claims": int(payer_outcomes["claim_id"].nunique()),
        "agreement": round(agree / len(judged), 4) if judged else None,
        "judged": len(judged),
    }
    print("PAYER " + json.dumps(result))


if __name__ == "__main__":
    main()
