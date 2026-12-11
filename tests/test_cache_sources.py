"""Tests for the check of the BigQuery tables a cached index was generated from."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from scripts.python.idc_index_data_manager import IDCIndexDataManager

STARTED = datetime(2026, 12, 1, tzinfo=timezone.utc)
BEFORE = datetime(2026, 11, 1, tzinfo=timezone.utc)
AFTER = datetime(2026, 12, 10, tzinfo=timezone.utc)


class NotFoundError(Exception):
    """Stands in for google.api_core.exceptions.NotFound."""

    code = 404


def _table_ref(table_id: str) -> SimpleNamespace:
    project, dataset_id, table = table_id.split(".")
    return SimpleNamespace(project=project, dataset_id=dataset_id, table_id=table)


def _job(tables: list[str], num_child_jobs: int = 0) -> SimpleNamespace:
    return SimpleNamespace(
        referenced_tables=[_table_ref(t) for t in tables],
        num_child_jobs=num_child_jobs,
        started=STARTED,
    )


def _manager(
    modified: dict[str, datetime], client: MagicMock | None = None
) -> IDCIndexDataManager:
    """A manager whose BigQuery tables were last modified at the given times."""
    client = client or MagicMock()

    def get_table(table_id: str) -> SimpleNamespace:
        if table_id not in modified:
            raise NotFoundError(table_id)
        return SimpleNamespace(modified=modified[table_id])

    # Skip __init__, which would create a real BigQuery client.
    manager = IDCIndexDataManager.__new__(IDCIndexDataManager)
    client.get_table.side_effect = get_table
    manager.client = client
    return manager


class FakeBucket:
    """An in-memory GCS bucket."""

    def __init__(self) -> None:
        self.objects: dict[str, str] = {}

    def blob(self, name: str) -> MagicMock:
        blob = MagicMock()
        blob.exists.side_effect = lambda: name in self.objects
        blob.download_as_text.side_effect = lambda: self.objects[name]
        blob.download_to_filename.side_effect = lambda path: Path(path).write_text(
            self.objects[name]
        )
        blob.upload_from_filename.side_effect = lambda path: self.objects.__setitem__(
            name, Path(path).read_text()
        )
        blob.upload_from_string.side_effect = lambda data, **_: (
            self.objects.__setitem__(name, data)
        )
        return blob


def _cache(bucket: FakeBucket, sources: dict[str, str], tmp_path: Path) -> None:
    """Upload a cache entry for some_index, generated from the given tables."""
    generated = tmp_path / "generated"
    generated.mkdir()
    for suffix in [".parquet", "_schema.json", ".sql"]:
        (generated / f"some_index{suffix}").write_text(suffix)
    storage = MagicMock(bucket=MagicMock(return_value=bucket))
    _manager({})._upload_to_cache(
        storage, "bucket", "key", "some_index", generated, sources
    )


def _restore(bucket: FakeBucket, modified: dict[str, datetime], tmp_path: Path) -> bool:
    restored = tmp_path / "restored"
    restored.mkdir()
    storage = MagicMock(bucket=MagicMock(return_value=bucket))
    hit = _manager(modified)._try_restore_from_cache(
        storage, "bucket", "key", "some_index", restored
    )
    assert hit == (restored / "some_index.parquet").exists()
    return hit


class TestSourceTables:
    def test_query_reads_referenced_tables(self):
        client = MagicMock()
        job = _job(["p.d.b", "p.d.a"])
        assert _manager({}, client)._source_tables(job) == ["p.d.a", "p.d.b"]
        client.list_jobs.assert_not_called()

    def test_script_reads_tables_in_child_jobs(self):
        """A script job lists no tables itself; its child jobs do."""
        client = MagicMock()
        manager = _manager({}, client)
        client.list_jobs.return_value = [
            _job(["p.idc_v1.dicom_all", "p.idc_v2.dicom_all"]),
            _job(["p.idc_v2.dicom_all", "p._script0123.release_totals"]),
            SimpleNamespace(),  # a child job that is not a query
        ]
        job = _job([], num_child_jobs=3)
        assert manager._source_tables(job) == [
            "p.idc_v1.dicom_all",
            "p.idc_v2.dicom_all",
        ]
        client.list_jobs.assert_called_once_with(parent_job=job)


class TestSourceVersions:
    def test_records_when_each_table_was_modified(self):
        manager = _manager({"p.d.a": BEFORE})
        assert manager._source_versions(_job(["p.d.a"]), "some_index") == {
            "p.d.a": BEFORE.isoformat()
        }

    def test_unknown_if_a_table_changed_during_the_query(self):
        """The query may have read the data from before the change."""
        manager = _manager({"p.d.a": BEFORE, "p.d.b": AFTER})
        assert manager._source_versions(_job(["p.d.a", "p.d.b"]), "x") is None

    def test_unknown_if_no_table_was_found(self):
        """An empty list would make the entry valid for ever."""
        assert _manager({})._source_versions(_job([]), "x") is None

    def test_other_lookup_errors_are_raised(self):
        client = MagicMock()
        manager = _manager({}, client)
        client.get_table.side_effect = RuntimeError("quota")
        with pytest.raises(RuntimeError):
            manager._source_versions(_job(["p.d.a"]), "x")


class TestRestore:
    def test_hit_when_tables_are_unchanged(self, tmp_path):
        bucket = FakeBucket()
        _cache(bucket, {"p.d.a": BEFORE.isoformat()}, tmp_path)
        assert _restore(bucket, {"p.d.a": BEFORE}, tmp_path)
        restored = tmp_path / "restored"
        assert (restored / "some_index_schema.json").read_text() == "_schema.json"
        # The sources file is not an artifact of the index.
        assert not (restored / "some_index_sources.json").exists()

    def test_miss_when_a_table_was_rebuilt(self, tmp_path):
        bucket = FakeBucket()
        sources = {"p.d.a": BEFORE.isoformat(), "p.d.b": BEFORE.isoformat()}
        _cache(bucket, sources, tmp_path)
        assert not _restore(bucket, {"p.d.a": BEFORE, "p.d.b": AFTER}, tmp_path)

    def test_miss_when_a_table_was_deleted(self, tmp_path):
        bucket = FakeBucket()
        _cache(bucket, {"p.d.a": BEFORE.isoformat()}, tmp_path)
        assert not _restore(bucket, {}, tmp_path)

    def test_miss_without_sources_file(self, tmp_path):
        """Entries cached before source tables were recorded are not trusted."""
        bucket = FakeBucket()
        _cache(bucket, {"p.d.a": BEFORE.isoformat()}, tmp_path)
        del bucket.objects["cache/key/some_index_sources.json"]
        assert not _restore(bucket, {"p.d.a": BEFORE}, tmp_path)

    def test_sources_file_lists_tables(self, tmp_path):
        bucket = FakeBucket()
        _cache(bucket, {"p.d.a": BEFORE.isoformat()}, tmp_path)
        recorded = json.loads(bucket.objects["cache/key/some_index_sources.json"])
        assert recorded == {"p.d.a": BEFORE.isoformat()}
