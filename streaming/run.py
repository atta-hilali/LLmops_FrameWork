"""Starts one or more streaming jobs in a single Spark application.

    spark-submit --py-files dist/shield.zip streaming/run.py ss1

Normally there is one job per application. SS4 (Person B) and SS5 both write
gold.labeled_predictions, so once SS4 exists they must run together:

    spark-submit --py-files dist/shield.zip streaming/run.py ss4 ss5
"""

from __future__ import annotations

import argparse
import importlib
import logging
import os

from streaming.common.config import load_config
from streaming.common.runtime import replay_mode
from streaming.common.spark import build_session
from streaming.common.tables import require_tables

log = logging.getLogger("streaming")

# Each package has config.yaml and job.py. job.py defines TABLES and
# start(spark, config), which returns its queries.
JOBS = {
    "ss1": "streaming.ss1_ingest",
    "ss2": "streaming.ss2_features",
    "ss3": "streaming.ss3_scoring",
    "ss4": "streaming.ss4_outcome_join",
    "ss5": "streaming.ss5_feedback",
    "ss6": "streaming.ss6_metrics",
}


def main() -> None:
    """Start the jobs, then wait. Stop everything if one query fails."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    parser = argparse.ArgumentParser(description="Run streaming jobs")
    parser.add_argument("jobs", nargs="+", choices=sorted(JOBS))
    names = list(dict.fromkeys(parser.parse_args().jobs))

    modules = {name: importlib.import_module(f"{JOBS[name]}.job") for name in names}
    configs = {name: load_config(JOBS[name]) for name in names}
    spark = build_session("-".join(names))
    require_tables(spark, sorted({t for module in modules.values() for t in module.TABLES}))

    gateway = os.environ.get("PUSHGATEWAY_URL")
    if gateway:
        from streaming.common.listener import HealthListener

        # Jobs sharing an application must also share a trigger interval, because
        # the listener compares every batch duration with it.
        intervals = {config["trigger_seconds"] for config in configs.values()}
        if len(intervals) > 1:
            raise ValueError("jobs in one application must have the same trigger_seconds")
        spark.streams.addListener(HealthListener("-".join(names), gateway, intervals.pop()))

    queries = [
        query for name in names for query in modules[name].start(spark, configs[name])
    ]
    log.info("running %s", ", ".join(query.name for query in queries))
    try:
        if replay_mode():
            for query in queries:
                query.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
            raise RuntimeError("a query stopped; stopping the job so that it can restart")
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
