"""Command line of the risk model.

python -m models.risk_b1 release --reason "first model"   # one full retraining
python -m models.risk_b1 datasets                         # build and count the sets
"""

from __future__ import annotations

import argparse
import json
import logging
import sys


def main(argv: list[str] | None = None) -> int:
    """Run the command."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(prog="risk_b1")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("release", help="datasets, training, evaluation, gates")
    run.add_argument("--reason", default="manual")
    sub.add_parser("datasets", help="build the datasets and print their sizes")
    args = parser.parse_args(argv)

    from models.risk_b1 import release

    if args.command == "release":
        outcome = release.run(args.reason)
        print(json.dumps(outcome.as_dict()))
        return 0 if outcome.decision != "refused" else 1

    from models.risk_b1.datasets import make_datasets
    from streaming.common.spark import build_session

    config = release.settings()
    spark = build_session("datasets", {"spark.master": "local[2]"})
    data = make_datasets(spark, {**config["datasets"], "seed": config["seed"]})
    sizes = {"version": data.version, "train": len(data.train), "recent": len(data.recent),
             "golden": len(data.golden)}  # fmt: skip
    print(json.dumps(sizes))
    return 0


if __name__ == "__main__":
    sys.exit(main())
