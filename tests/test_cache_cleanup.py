from __future__ import annotations

from pathlib import Path

from scripts.python.idc_index_data_manager import IDCIndexDataManager

SUFFIXES = (".parquet", "_schema.json", ".sql")


class _FakeBlob:
    def __init__(self, objects: dict[str, bytes], name: str) -> None:
        self._objects = objects
        self.name = name

    def exists(self) -> bool:
        return self.name in self._objects

    def upload_from_filename(self, filename: str) -> None:
        self._objects[self.name] = Path(filename).read_bytes()

    def download_to_filename(self, filename: str) -> None:
        Path(filename).write_bytes(self._objects[self.name])

    def delete(self) -> None:
        del self._objects[self.name]


class _FakeBucket:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def blob(self, name: str) -> _FakeBlob:
        return _FakeBlob(self.objects, name)

    def list_blobs(self, prefix: str = "") -> list[_FakeBlob]:
        return [
            _FakeBlob(self.objects, name)
            for name in sorted(self.objects)
            if name.startswith(prefix)
        ]


class _FakeStorageClient:
    def __init__(self) -> None:
        self.buckets: dict[str, _FakeBucket] = {}

    def bucket(self, name: str) -> _FakeBucket:
        return self.buckets.setdefault(name, _FakeBucket())


def _manager() -> IDCIndexDataManager:
    # Skip __init__, which would create a real BigQuery client.
    return IDCIndexDataManager.__new__(IDCIndexDataManager)


def test_caching_a_new_entry_deletes_superseded_entries_of_that_index(
    tmp_path: Path,
) -> None:
    client = _FakeStorageClient()
    objects = client.bucket("cache-bucket").objects
    kept = {
        # other indexes, including one whose name starts like sm_index
        **{f"cache/old1/sm_instance_index{s}": b"old" for s in SUFFIXES},
        "cache/old1/idc_index.parquet": b"old",
    }
    objects.update(kept)
    # sm_index under two older keys, one of them incomplete
    objects.update({f"cache/old1/sm_index{s}": b"old" for s in SUFFIXES})
    objects["cache/old2/sm_index.parquet"] = b"older"

    for suffix in SUFFIXES:
        (tmp_path / f"sm_index{suffix}").write_bytes(b"new")
    manager = _manager()
    manager._upload_to_cache(client, "cache-bucket", "new", "sm_index", tmp_path)
    manager._delete_superseded_cache_entries(client, "cache-bucket", "new", "sm_index")

    assert objects == {**kept, **{f"cache/new/sm_index{s}": b"new" for s in SUFFIXES}}


def test_entry_under_current_key_is_restored_after_cleanup(tmp_path: Path) -> None:
    client = _FakeStorageClient()
    objects = client.bucket("cache-bucket").objects
    objects.update({f"cache/current/sm_index{s}": b"cached" for s in SUFFIXES})
    objects.update({f"cache/old/sm_index{s}": b"old" for s in SUFFIXES})

    manager = _manager()
    manager._delete_superseded_cache_entries(
        client, "cache-bucket", "current", "sm_index"
    )

    assert manager._try_restore_from_cache(
        client, "cache-bucket", "current", "sm_index", tmp_path
    )
    assert (tmp_path / "sm_index.parquet").read_bytes() == b"cached"
    assert sorted(objects) == [f"cache/current/sm_index{s}" for s in sorted(SUFFIXES)]
