"""Tests for the scripts that check the running stack (scripts/*_check.py)."""

from __future__ import annotations

import importlib
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


@pytest.fixture
def payer_check(monkeypatch: pytest.MonkeyPatch):
    """Import scripts/payer_check.py the way it runs: from the scripts folder."""
    monkeypatch.syspath_prepend(str(SCRIPTS))
    return importlib.import_module("payer_check")


KEYS = {"LAKE_S3_ACCESS_KEY": "lake-user", "LAKE_S3_SECRET_KEY": "lake-secret"}


def test_payer_check_uses_the_truth_endpoint_when_the_lake_has_none(payer_check) -> None:
    # Bug found in CI: the generator's container has no LAKE_S3_ENDPOINT, so
    # deltalake looked for AWS credentials and failed.
    options = payer_check.lake_settings({**KEYS, "TRUTH_S3_ENDPOINT": "http://minio:9000"})
    assert options["AWS_ENDPOINT_URL"] == "http://minio:9000"
    assert options["AWS_ACCESS_KEY_ID"] == "lake-user"
    assert options["AWS_ALLOW_HTTP"] == "true"


def test_payer_check_prefers_the_lake_endpoint(payer_check) -> None:
    env = {**KEYS, "LAKE_S3_ENDPOINT": "http://lake:9000", "TRUTH_S3_ENDPOINT": "http://minio:9000"}
    assert payer_check.lake_settings(env)["AWS_ENDPOINT_URL"] == "http://lake:9000"


def test_payer_check_stops_clearly_without_an_endpoint(payer_check) -> None:
    with pytest.raises(SystemExit, match="LAKE_S3_ENDPOINT or TRUTH_S3_ENDPOINT"):
        payer_check.lake_settings(KEYS)
