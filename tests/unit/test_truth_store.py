"""The truth is never lost and never stored twice."""

import json

import pytest
from deltalake import DeltaTable

import contracts
from simulators.claim_generator import truth_store
from simulators.claim_generator.truth_store import (
    SCHEMA,
    TruthStore,
    append_missing,
    read_jsonl,
)


def record(number):
    return {
        "record_type": "injected_errors",
        "claim_id": f"C-{number}",
        "event_time": "2026-03-02T10:15:00Z",
        "payload": {"has_error": False, "errors": []},
    }


def claim_ids(table):
    rows = DeltaTable(str(table)).to_pyarrow_table(engine="datafusion")
    return sorted(rows["claim_id"].to_pylist())


def test_columns_match_the_contract():
    assert SCHEMA.names == list(contracts.tables()["truth.claim_labels"]["columns"])


def test_jsonl_is_written_at_once_and_delta_in_groups(tmp_path):
    jsonl, table = tmp_path / "truth.jsonl", tmp_path / "claim_labels"
    store = TruthStore(jsonl, str(table), max_rows=3, max_seconds=999)
    store.add([record(1), record(2)])
    assert len(read_jsonl(jsonl)) == 2
    assert not table.exists()
    store.add([record(3)])
    assert claim_ids(table) == ["C-1", "C-2", "C-3"]
    store.add([record(4)])
    store.close()
    assert claim_ids(table) == ["C-1", "C-2", "C-3", "C-4"]


def test_delta_is_written_after_the_time_limit(tmp_path):
    time = [0.0]
    table = tmp_path / "t"
    store = TruthStore(
        tmp_path / "t.jsonl", str(table), max_rows=999, max_seconds=10, clock=lambda: time[0]
    )
    store.add([record(1)])
    assert not table.exists()
    time[0] = 10.0
    store.add([record(2)])
    assert claim_ids(table) == ["C-1", "C-2"]
    store.close()


def test_the_last_group_is_written_when_its_time_is_up_without_new_records(tmp_path):
    time = [0.0]
    table = tmp_path / "t"
    store = TruthStore(
        tmp_path / "t.jsonl", str(table), max_rows=999, max_seconds=10, clock=lambda: time[0]
    )
    store.add([record(1)])
    assert store.flush_due() and not table.exists()
    time[0] = 10.0
    assert store.flush_due()
    assert claim_ids(table) == ["C-1"]
    store.close()


def test_write_that_fails_after_saving_does_not_create_duplicates(tmp_path, monkeypatch):
    table = tmp_path / "t"
    real_write = truth_store.write_deltalake

    def save_then_fail(*args, **kwargs):
        real_write(*args, **kwargs)
        raise OSError("connection lost after the commit")

    store = TruthStore(tmp_path / "t.jsonl", str(table), max_rows=1)
    monkeypatch.setattr(truth_store, "write_deltalake", save_then_fail)
    store.add([record(1)])
    monkeypatch.setattr(truth_store, "write_deltalake", real_write)
    store.add([record(2)])
    store.close()
    assert claim_ids(table) == ["C-1", "C-2"]


def test_close_fails_clearly_and_the_truth_can_be_recovered(tmp_path, monkeypatch):
    jsonl, table = tmp_path / "t.jsonl", tmp_path / "t"

    def fail(*args, **kwargs):
        raise OSError("storage is down")

    store = TruthStore(jsonl, str(table), max_rows=999)
    store.add([record(1), record(2)])
    with monkeypatch.context() as patch:
        patch.setattr(truth_store, "write_deltalake", fail)
        with pytest.raises(RuntimeError, match="truth_store"):
            store.close()
    assert append_missing(read_jsonl(jsonl), str(table), None) == 2
    assert append_missing(read_jsonl(jsonl), str(table), None) == 0
    assert claim_ids(table) == ["C-1", "C-2"]


def test_only_a_cut_last_line_is_ignored(tmp_path):
    path = tmp_path / "t.jsonl"
    path.write_text(json.dumps({"a": 1}) + '\n{"b": ', encoding="utf-8")
    assert read_jsonl(path) == [{"a": 1}]
    path.write_text('{"b": \n' + json.dumps({"a": 1}) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="line 1"):
        read_jsonl(path)


def test_storage_options_use_safe_commits(monkeypatch):
    monkeypatch.delenv("TRUTH_S3_ENDPOINT", raising=False)
    assert truth_store.storage_options() is None
    monkeypatch.setenv("TRUTH_S3_ENDPOINT", "http://minio:9000")
    monkeypatch.setenv("TRUTH_S3_ACCESS_KEY", "user")
    monkeypatch.setenv("TRUTH_S3_SECRET_KEY", "password")
    options = truth_store.storage_options()
    assert options["conditional_put"] == "etag"
    assert options["AWS_ALLOW_HTTP"] == "true"
