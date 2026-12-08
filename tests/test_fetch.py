"""Tests for fetch_index and the hash-checked download behind it."""

from __future__ import annotations

import base64
import hashlib
import os
import ssl
import stat
import sys
import threading
import urllib.error
from collections import Counter
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import idc_index_data as m
from idc_index_data import _fetch

BODY = b"PAR1" + bytes(range(256)) * 64 + b"PAR1"
BODY_MD5 = base64.b64encode(hashlib.md5(BODY).digest()).decode("ascii")
OTHER_MD5 = base64.b64encode(hashlib.md5(b"something else").digest()).decode("ascii")

# path -> (status, headers, body, Content-Length to declare)
ROUTES = {
    # GCS sends one x-goog-hash header per hash type
    "/ok": (
        200,
        [("x-goog-hash", "crc32c=AAAAAA=="), ("x-goog-hash", f"md5={BODY_MD5}")],
        BODY,
        len(BODY),
    ),
    "/wrong-md5": (
        200,
        [("x-goog-hash", "crc32c=AAAAAA=="), ("x-goog-hash", f"md5={OTHER_MD5}")],
        BODY,
        len(BODY),
    ),
    # composite objects report only CRC32C
    "/crc32c-only": (200, [("x-goog-hash", "crc32c=AAAAAA==")], BODY, len(BODY)),
    "/no-hash": (200, [], BODY, len(BODY)),
    # objects uploaded with gzip encoding report the hash of the compressed bytes
    "/stored-gzip": (
        200,
        [
            ("x-goog-hash", f"md5={BODY_MD5}"),
            ("x-goog-stored-content-encoding", "gzip"),
        ],
        BODY,
        len(BODY),
    ),
    # connection closes before the declared length is sent
    "/truncated": (
        200,
        [("x-goog-hash", f"md5={BODY_MD5}")],
        BODY[:1000],
        len(BODY),
    ),
    "/missing": (404, [], b"", 0),
}

# fetch_index requests <bucket>/<version>/release_artifacts/<name>.parquet
ROUTES[f"/bucket/{m.__version__}/release_artifacts/sm_index.parquet"] = ROUTES["/ok"]
ROUTES[f"/bucket/{m.__version__}/release_artifacts/seg_index.parquet"] = ROUTES[
    "/wrong-md5"
]

REQUESTS: Counter[str] = Counter()


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        REQUESTS[self.path] += 1
        status, headers, body, length = ROUTES.get(self.path, ROUTES["/missing"])
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(length))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture(scope="module")
def server_url() -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()
    thread.join()


@pytest.fixture
def bucket(server_url: str, monkeypatch: pytest.MonkeyPatch) -> str:
    """Point index URLs at the test server and treat sm_index and seg_index as not bundled."""
    monkeypatch.setattr(_fetch, "INDEX_BUCKET_URL", f"{server_url}/bucket")
    for name in ("sm_index", "seg_index"):
        monkeypatch.setitem(m.INDEX_METADATA[name], "parquet_filepath", None)
    REQUESTS.clear()
    return f"/bucket/{m.__version__}/release_artifacts"


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        (["crc32c=AAAAAA==", f"md5={BODY_MD5}"], BODY_MD5),
        ([f"crc32c=AAAAAA==, md5={BODY_MD5}"], BODY_MD5),
        ([f"md5={BODY_MD5},crc32c=AAAAAA=="], BODY_MD5),
        (["crc32c=AAAAAA=="], None),
        ([""], None),
        ([], None),
    ],
)
def test_md5_from_goog_hash(headers: list[str], expected: str | None) -> None:
    assert _fetch._md5_from_goog_hash(headers) == expected


def test_download_matching_md5(server_url: str, tmp_path: Path) -> None:
    dest = tmp_path / "sub" / "index.parquet"
    _fetch.download_verified(f"{server_url}/ok", dest)
    assert dest.read_bytes() == BODY
    assert list(dest.parent.iterdir()) == [dest]


@pytest.mark.skipif(
    sys.platform == "win32", reason="Windows has no POSIX permission bits"
)
def test_download_honors_umask(server_url: str, tmp_path: Path) -> None:
    dest = tmp_path / "index.parquet"
    old_umask = os.umask(0o022)
    try:
        _fetch.download_verified(f"{server_url}/ok", dest)
    finally:
        os.umask(old_umask)
    assert stat.S_IMODE(dest.stat().st_mode) == 0o644


@pytest.mark.parametrize(
    "route", ["/wrong-md5", "/crc32c-only", "/no-hash", "/stored-gzip"]
)
def test_download_unverified_is_rejected(
    server_url: str, tmp_path: Path, route: str
) -> None:
    dest = tmp_path / "index.parquet"
    with pytest.raises(m.IndexVerificationError):
        _fetch.download_verified(f"{server_url}{route}", dest)
    assert list(tmp_path.iterdir()) == []


def test_failed_download_keeps_existing_file(server_url: str, tmp_path: Path) -> None:
    dest = tmp_path / "index.parquet"
    dest.write_bytes(b"previous")
    with pytest.raises(m.IndexVerificationError):
        _fetch.download_verified(f"{server_url}/wrong-md5", dest)
    assert dest.read_bytes() == b"previous"
    assert list(tmp_path.iterdir()) == [dest]


def test_truncated_download_leaves_no_file(server_url: str, tmp_path: Path) -> None:
    dest = tmp_path / "index.parquet"
    with pytest.raises(urllib.error.ContentTooShortError):
        _fetch.download_verified(f"{server_url}/truncated", dest)
    assert list(tmp_path.iterdir()) == []


def test_http_error_is_raised(server_url: str, tmp_path: Path) -> None:
    dest = tmp_path / "index.parquet"
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        _fetch.download_verified(f"{server_url}/missing", dest)
    excinfo.value.close()
    assert excinfo.value.code == 404
    assert list(tmp_path.iterdir()) == []


def test_fetch_index_downloads_once(bucket: str, tmp_path: Path) -> None:
    path = m.fetch_index("sm_index", data_dir=tmp_path)
    assert path == tmp_path / "sm_index.parquet"
    assert path.read_bytes() == BODY
    assert m.fetch_index("sm_index", data_dir=str(tmp_path)) == path
    assert REQUESTS[f"{bucket}/sm_index.parquet"] == 1


def test_fetch_index_uses_default_data_dir(
    bucket: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(m, "default_data_dir", lambda: tmp_path / "default")
    assert m.fetch_index("sm_index") == tmp_path / "default" / "sm_index.parquet"
    assert REQUESTS[f"{bucket}/sm_index.parquet"] == 1


@pytest.mark.usefixtures("bucket")
def test_fetch_index_rejected_download_leaves_no_file(tmp_path: Path) -> None:
    with pytest.raises(m.IndexVerificationError):
        m.fetch_index("seg_index", data_dir=tmp_path)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.usefixtures("bucket")
def test_fetch_index_returns_bundled_file_without_download(tmp_path: Path) -> None:
    bundled = m.INDEX_METADATA["idc_index"]["parquet_filepath"]
    assert isinstance(bundled, Path)
    assert m.fetch_index("idc_index", data_dir=tmp_path) == bundled
    assert not REQUESTS
    assert list(tmp_path.iterdir()) == []


def test_fetch_index_unknown_name(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="no_such_index"):
        m.fetch_index("no_such_index", data_dir=tmp_path)


def test_index_metadata_url() -> None:
    assert m.INDEX_METADATA["sm_index"]["url"] == (
        "https://storage.googleapis.com/idc-index-data-artifacts/"
        f"{m.__version__}/release_artifacts/sm_index.parquet"
    )


def test_default_data_dir_matches_platformdirs() -> None:
    # idc-index stores downloaded indexes in this platformdirs directory
    platformdirs = pytest.importorskip("platformdirs")
    expected = platformdirs.user_data_dir(
        "idc_index_data", "IDC", version=m.__version__
    )
    assert _fetch.default_data_dir() == Path(expected)


def test_ssl_context_trusts_certifi() -> None:
    certifi = pytest.importorskip("certifi")
    context = _fetch._ssl_context()
    assert context.verify_mode == ssl.CERT_REQUIRED
    # every CA in certifi's bundle is loaded, whatever the system store holds
    certifi_only = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    certifi_only.load_verify_locations(cafile=certifi.where())
    assert (
        context.cert_store_stats()["x509_ca"]
        >= certifi_only.cert_store_stats()["x509_ca"]
    )
