"""Creates the MinIO buckets, and one account for each role. Safe to run again.

The accounts enforce a rule of the project: scoring must never see the truth.
The account of the Spark jobs cannot read the truth bucket, so even a mistake
in their code could not use the hidden answers (FR02).
"""

from __future__ import annotations

import json
import os
from typing import Any

from minio import Minio, MinioAdmin
from minio.credentials import StaticProvider

LAKE_BUCKETS = ("bronze", "silver", "gold")
TRUTH_BUCKET = "truth"
MLFLOW_BUCKET = "mlflow"


def policy(write: tuple[str, ...], read: tuple[str, ...] = ()) -> dict[str, Any]:
    """Return a policy that gives access to these buckets and nothing else."""
    list_actions = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"]
    write_actions = [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts",
    ]

    def allow(actions: list[str], buckets: tuple[str, ...], suffix: str) -> dict[str, Any]:
        return {
            "Effect": "Allow",
            "Action": actions,
            "Resource": [f"arn:aws:s3:::{bucket}{suffix}" for bucket in buckets],
        }

    statements = [allow(list_actions, write + read, ""), allow(write_actions, write, "/*")]
    if read:
        statements.append(allow(["s3:GetObject"], read, "/*"))
    return {"Version": "2012-10-17", "Statement": statements}


def accounts(env: dict[str, str]) -> list[tuple[str, str, str, dict[str, Any]]]:
    """Return the name of the policy, the user, the password and the policy of each role."""
    return [
        (
            "shield-lake",
            env["LAKE_S3_ACCESS_KEY"],
            env["LAKE_S3_SECRET_KEY"],
            policy(LAKE_BUCKETS),
        ),
        # The simulators write the truth. Evaluation compares it with the predictions.
        (
            "shield-truth",
            env["TRUTH_S3_ACCESS_KEY"],
            env["TRUTH_S3_SECRET_KEY"],
            policy((TRUTH_BUCKET,), read=LAKE_BUCKETS),
        ),
        (
            "shield-mlflow",
            env["MLFLOW_S3_ACCESS_KEY"],
            env["MLFLOW_S3_SECRET_KEY"],
            policy((MLFLOW_BUCKET,)),
        ),
    ]


def main() -> None:
    """Create everything that is missing, and update the policies."""
    env = dict(os.environ)
    endpoint = env.get("MINIO_ENDPOINT", "minio:9000")
    user, password = env["MINIO_ROOT_USER"], env["MINIO_ROOT_PASSWORD"]

    client = Minio(endpoint=endpoint, access_key=user, secret_key=password, secure=False)
    for bucket in (*LAKE_BUCKETS, TRUTH_BUCKET, MLFLOW_BUCKET):
        if not client.bucket_exists(bucket_name=bucket):
            client.make_bucket(bucket_name=bucket)
        print(f"bucket ready: {bucket}")

    admin = MinioAdmin(
        endpoint=endpoint, credentials=StaticProvider(user, password), secure=False
    )
    for name, account, secret, document in accounts(env):
        admin.policy_add(name, policy=document)
        admin.user_add(account, secret)
        admin.policy_set(name, user=account)
        print(f"account ready: {account}, policy {name}: {json.dumps(document['Statement'])}")


if __name__ == "__main__":
    main()
