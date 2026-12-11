"""The Prefect flow that retrains the risk model (deployment ``retrain/default``).

    python -m pipelines.retrain_flow serve      # register the deployment and wait for runs
    python -m pipelines.retrain_flow run --reason "manual"   # one run, without a server

The drift monitor starts it through the Prefect API with ``reason``, ``alert_ids``
and ``requested_at`` (monitoring/drift/prefect.py). Set RETRAIN_CRON, for example
``0 3 * * 1``, to also retrain every week (cahier 8.3).
"""

from __future__ import annotations

import argparse
import logging
import os
from typing import Any

from prefect import flow

from models.risk_b1 import release


@flow(name="retrain", log_prints=True)
def retrain(
    reason: str = "manual", alert_ids: list[str] | None = None, requested_at: str = ""
) -> dict[str, Any]:
    """Build the datasets, train, evaluate, run the gates and register the candidate."""
    outcome = release.run(reason, alert_ids or [], requested_at).as_dict()
    print(f"retraining finished: {outcome}")
    return outcome


def main(argv: list[str] | None = None) -> None:
    """Serve the deployment, or run the flow once."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(prog="retrain_flow")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("serve", help="register retrain/default and run what Prefect asks")
    once = sub.add_parser("run", help="run the flow once")
    once.add_argument("--reason", default="manual")
    args = parser.parse_args(argv)
    if args.command == "serve":
        retrain.serve(name="default", cron=os.environ.get("RETRAIN_CRON") or None)
    else:
        retrain(reason=args.reason)


if __name__ == "__main__":
    main()
