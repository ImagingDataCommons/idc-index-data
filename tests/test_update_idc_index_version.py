from __future__ import annotations

import re
import shutil
from pathlib import Path

import pytest
from scripts.python import update_idc_index_version as bump

ROOT = Path(__file__).parent.parent
SQL = ROOT / "assets" / "release_history_index.sql"


@pytest.fixture
def root(tmp_path, monkeypatch):
    """A copy of the SQL folders that the bump script edits."""
    for folder in ("assets", "scripts/sql", "scripts/gdc"):
        shutil.copytree(ROOT / folder, tmp_path / folder)
    monkeypatch.setattr(bump, "ROOT_DIR", tmp_path)
    return tmp_path


def release_months(path: Path) -> list[tuple[int, str]]:
    text = path.read_text()
    block = text[text.index("DECLARE release_months") : text.index("];")]
    return [(int(v), m) for v, m in re.findall(r"\((\d+), '(\d{4}-\d{2})'\)", block)]


def test_release_months_cover_every_release() -> None:
    """The list starts at v1 and has one month per release up to the latest one."""
    declared = re.search(
        r"DECLARE latest_idc_version INT64 DEFAULT (\d+);", SQL.read_text()
    )
    assert declared
    latest = int(declared[1])
    assert [v for v, _ in release_months(SQL)] == list(range(1, latest + 1))


def test_add_release_month_appends_once(root: Path) -> None:
    sql = root / "assets" / "release_history_index.sql"
    latest = release_months(sql)[-1][0]

    bump.add_release_month(latest + 1, "2099-01")
    bump.add_release_month(latest + 1, "2099-02")  # already listed: no change

    months = release_months(sql)
    assert months[-1] == (latest + 1, "2099-01")
    assert [v for v, _ in months] == list(range(1, latest + 2))


def test_update_sql_scripts_sets_latest_version(root: Path) -> None:
    bump.update_sql_scripts(99)
    for name in (
        "scripts/sql/prior_versions_index.sql",
        "assets/release_history_index.sql",
    ):
        assert (
            "DECLARE latest_idc_version INT64 DEFAULT 99;" in (root / name).read_text()
        )
