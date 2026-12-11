"""Stores the hidden truth in a JSONL file and in the Delta table truth.claim_labels.

Every record goes to the JSONL file first, before its claim is sent to Kafka.
Delta gets the same records in larger groups, because each write is a commit.
If the process stops between the two, the JSONL file still has everything:

    python -m simulators.claim_generator.truth_store --jsonl FILE --table URI

adds only the records missing from Delta, so it is safe to run more than once.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

log = logging.getLogger(__name__)

Record = dict[str, Any]

SCHEMA = pa.schema(
    [
        ("record_type", pa.string()),
        ("claim_id", pa.string()),
        ("event_time", pa.timestamp("us", tz="UTC")),
        ("payload_json", pa.string()),
        ("recorded_at", pa.timestamp("us", tz="UTC")),
    ]
)


def storage_options() -> dict[str, str] | None:
    """Return the settings for S3 or MinIO, or ``None`` for local files.

    ``conditional_put`` makes a commit fail instead of overwriting another one,
    so the two simulators can safely write to the same table.
    """
    endpoint = os.environ.get("TRUTH_S3_ENDPOINT")
    if not endpoint:
        return None
    return {
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_ACCESS_KEY_ID": os.environ["TRUTH_S3_ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": os.environ["TRUTH_S3_SECRET_KEY"],
        "AWS_REGION": os.environ.get("TRUTH_S3_REGION", "us-east-1"),
        "AWS_ALLOW_HTTP": "true" if endpoint.startswith("http://") else "false",
        "conditional_put": "etag",
    }


def to_arrow(records: Iterable[Record]) -> pa.Table:
    """Convert truth records to the columns of truth.claim_labels."""
    return pa.Table.from_pylist(
        [
            {
                "record_type": record["record_type"],
                "claim_id": record["claim_id"],
                "event_time": datetime.fromisoformat(record["event_time"]),
                "payload_json": json.dumps(record["payload"], sort_keys=True),
                "recorded_at": datetime.fromisoformat(record["recorded_at"]),
            }
            for record in records
        ],
        schema=SCHEMA,
    )


def append_missing(records: list[Record], table_uri: str, options: dict[str, str] | None) -> int:
    """Add only the records that are not in the table yet. Return how many were added."""
    unique = {(record["record_type"], record["claim_id"]): record for record in records}
    if not unique:
        return 0
    rows = to_arrow(unique.values())
    if not DeltaTable.is_deltatable(table_uri, storage_options=options):
        write_deltalake(table_uri, rows, mode="append", storage_options=options)
        return rows.num_rows
    result = (
        DeltaTable(table_uri, storage_options=options)
        .merge(
            rows,
            predicate="t.record_type = s.record_type AND t.claim_id = s.claim_id",
            source_alias="s",
            target_alias="t",
        )
        .when_not_matched_insert_all()
        .execute()
    )
    return int(result["num_target_rows_inserted"])


class TruthStore:
    """Writes truth records to JSONL at once, and to Delta in groups."""

    def __init__(
        self,
        jsonl_path: str | Path,
        table_uri: str | None = None,
        options: dict[str, str] | None = None,
        max_rows: int = 500,
        max_seconds: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        path = Path(jsonl_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self._path = path
        self._file = path.open("a", encoding="utf-8", newline="\n")
        self._table_uri = table_uri
        self._options = options
        self._max_rows = max_rows
        self._max_seconds = max_seconds
        self._clock = clock
        self._pending: list[Record] = []
        self._last_write = clock()
        # After a failed write we cannot know whether Delta saved it, so the next
        # write only adds what is missing.
        self._check_before_write = False

    def add(self, records: list[Record]) -> None:
        """Save records. They are on disk when this returns, so claims can be sent."""
        if not records:
            return
        recorded_at = datetime.now(UTC).isoformat()
        stamped = [{**record, "recorded_at": recorded_at} for record in records]
        self._file.writelines(json.dumps(record, sort_keys=True) + "\n" for record in stamped)
        self._file.flush()
        os.fsync(self._file.fileno())
        if self._table_uri is not None:
            self._pending.extend(stamped)
            waited = self._clock() - self._last_write
            if len(self._pending) >= self._max_rows or waited >= self._max_seconds:
                self._write_delta()

    def flush_due(self) -> bool:
        """Write the records waiting for Delta once their time is up, even without new ones.

        A long-running writer (the payer simulator) calls this in its loop, so the
        last group is not kept back when no new record comes. Return False on failure.
        """
        if self._pending and self._clock() - self._last_write >= self._max_seconds:
            return self._write_delta()
        return True

    def _write_delta(self) -> bool:
        self._last_write = self._clock()
        if not self._pending or self._table_uri is None:
            return True
        try:
            if self._check_before_write:
                append_missing(self._pending, self._table_uri, self._options)
            else:
                write_deltalake(
                    self._table_uri,
                    to_arrow(self._pending),
                    mode="append",
                    storage_options=self._options,
                )
        except Exception:  # any storage problem: keep the records and try again later
            self._check_before_write = True
            log.exception("could not write %d truth records to Delta", len(self._pending))
            return False
        self._pending.clear()
        self._check_before_write = False
        return True

    def close(self) -> None:
        """Write what is left. Raise an error if Delta is still missing records."""
        saved = self._write_delta()
        self._file.close()
        if not saved:
            raise RuntimeError(
                f"{len(self._pending)} truth records are in {self._path} but not in Delta. "
                "To add them, run: python -m simulators.claim_generator.truth_store "
                f"--jsonl {self._path} --table {self._table_uri}"
            )


def read_jsonl(path: str | Path) -> list[Record]:
    """Read a truth file, ignoring a last line cut short by a crash."""
    records: list[Record] = []
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    for number, line in enumerate(lines, start=1):
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            if number != len(lines):
                raise ValueError(f"{path}, line {number} is not valid JSON") from None
            log.warning("%s: ignored an incomplete last line", path)
    return records


def main() -> None:
    """Add the records missing from Delta."""
    parser = argparse.ArgumentParser(description="Copy missing truth records to Delta")
    parser.add_argument("--jsonl", required=True)
    parser.add_argument("--table", default=os.environ.get("TRUTH_TABLE_URI"))
    args = parser.parse_args()
    if not args.table:
        parser.error("--table or TRUTH_TABLE_URI is required")
    added = append_missing(read_jsonl(args.jsonl), args.table, storage_options())
    print(f"added {added} missing records to {args.table}")


if __name__ == "__main__":
    main()
