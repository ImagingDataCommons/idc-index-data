from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
from scripts.python.idc_index_data_manager import IDCIndexDataManager


def _generate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    refresh_cache: bool,
    **overrides: MagicMock,
) -> dict[str, MagicMock]:
    """Generate every index with BigQuery and GCS replaced by mocks, which are returned."""
    # generate_index_data_files imports google.cloud.storage to create its client
    storage = MagicMock()
    monkeypatch.setitem(sys.modules, "google", MagicMock())
    monkeypatch.setitem(sys.modules, "google.cloud", MagicMock(storage=storage))
    monkeypatch.setitem(sys.modules, "google.cloud.storage", storage)

    mocks = {
        "execute_sql_query": MagicMock(
            side_effect=lambda path: (
                pd.DataFrame({"x": [1]}),
                Path(path).stem,
                [],
                "SELECT 1",
                MagicMock(),
            )
        ),
        "_source_versions": MagicMock(
            return_value={"p.d.t": "2026-01-01T00:00:00+00:00"}
        ),
        "save_schema_to_json": MagicMock(),
        "save_sql_query": MagicMock(),
        "_try_restore_from_cache": MagicMock(return_value=True),
        "_upload_to_cache": MagicMock(),
        "_delete_superseded_cache_entries": MagicMock(),
        **overrides,
    }
    # Skip __init__, which would create a real BigQuery client.
    manager = IDCIndexDataManager.__new__(IDCIndexDataManager)
    manager.project_id = "some-project"
    for name, mock in mocks.items():
        monkeypatch.setattr(manager, name, mock)

    manager.generate_index_data_files(
        generate_compressed_csv=False,
        generate_parquet=True,
        output_dir=tmp_path,
        gcs_cache_bucket="some-bucket",
        refresh_cache=refresh_cache,
    )
    return mocks


def test_cache_hit_skips_query(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    mocks = _generate(monkeypatch, tmp_path, refresh_cache=False)
    assert mocks["_try_restore_from_cache"].called
    mocks["execute_sql_query"].assert_not_called()
    mocks["_upload_to_cache"].assert_not_called()
    mocks["_delete_superseded_cache_entries"].assert_not_called()


def test_refresh_runs_every_query_and_replaces_cache(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A refresh must not restore cached artifacts, which can predate an in-place
    rebuild of a BigQuery dataset, and must replace them with the new ones."""
    mocks = _generate(monkeypatch, tmp_path, refresh_cache=True)
    mocks["_try_restore_from_cache"].assert_not_called()
    queries = mocks["execute_sql_query"].call_count
    assert queries > 0
    assert mocks["_upload_to_cache"].call_count == queries
    assert sorted(tmp_path.glob("*.parquet"))


def test_superseded_entries_are_deleted_after_each_upload(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    mocks = _generate(monkeypatch, tmp_path, refresh_cache=True)
    uploads = [c.args[:4] for c in mocks["_upload_to_cache"].call_args_list]
    deletions = [
        c.args for c in mocks["_delete_superseded_cache_entries"].call_args_list
    ]
    # same storage client, bucket, cache key and index for each
    assert deletions == uploads


def test_failed_upload_keeps_superseded_entries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Without the new entry, an older one is all that is left to restore."""
    mocks = _generate(
        monkeypatch,
        tmp_path,
        refresh_cache=True,
        _upload_to_cache=MagicMock(side_effect=OSError("upload failed")),
    )
    assert mocks["_upload_to_cache"].called
    mocks["_delete_superseded_cache_entries"].assert_not_called()


def test_failed_cleanup_does_not_stop_generation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    mocks = _generate(
        monkeypatch,
        tmp_path,
        refresh_cache=True,
        _delete_superseded_cache_entries=MagicMock(side_effect=OSError("denied")),
    )
    queries = mocks["execute_sql_query"].call_count
    assert mocks["_delete_superseded_cache_entries"].call_count == queries


def test_unknown_sources_keep_superseded_entries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An entry is not cached if the versions of its source tables are unknown,
    and an older one is then all that is left to restore."""
    mocks = _generate(
        monkeypatch,
        tmp_path,
        refresh_cache=True,
        _source_versions=MagicMock(return_value=None),
    )
    assert mocks["_source_versions"].called
    mocks["_upload_to_cache"].assert_not_called()
    mocks["_delete_superseded_cache_entries"].assert_not_called()
    assert sorted(tmp_path.glob("*.parquet"))
