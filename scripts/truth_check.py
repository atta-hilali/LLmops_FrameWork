"""Checks the truth table, and that the streaming account cannot read it (FR02).

It needs the passwords of both accounts, so only run it in tests.
"""

from __future__ import annotations

import json
import os
from typing import Any

from deltalake import DeltaTable
from minio import Minio
from minio.error import S3Error

from simulators.claim_generator.truth_store import storage_options


def access(user: str, password: str, bucket: str) -> str:
    """Try to list a bucket. Return ``allowed`` or the error code of MinIO."""
    endpoint = os.environ["TRUTH_S3_ENDPOINT"].removeprefix("http://")
    client = Minio(endpoint=endpoint, access_key=user, secret_key=password, secure=False)
    try:
        next(iter(client.list_objects(bucket_name=bucket)), None)
    except S3Error as error:
        return str(error.code)
    return "allowed"


def main() -> None:
    """Print the result as JSON."""
    env = os.environ
    table = DeltaTable(env["TRUTH_TABLE_URI"], storage_options=storage_options())
    rows = table.to_pyarrow_table(
        columns=["record_type", "claim_id"], engine="datafusion"
    ).to_pandas()
    lake = (env["LAKE_S3_ACCESS_KEY"], env["LAKE_S3_SECRET_KEY"])
    result: dict[str, Any] = {
        "rows": len(rows),
        "keys": len(rows.drop_duplicates()),
        # The same account must work on its own bucket. Otherwise, a wrong
        # password would also look like refused access.
        "streaming_account_on_silver": access(*lake, "silver"),
        "streaming_account_on_truth": access(*lake, "truth"),
    }
    print("TRUTH " + json.dumps(result))


if __name__ == "__main__":
    main()
