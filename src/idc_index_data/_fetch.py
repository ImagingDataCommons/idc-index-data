"""Download index files and check them against the MD5 that the bucket reports.

Only the standard library is used, so that idc-index-data has no dependencies.
Nothing here runs when idc_index_data is imported.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import importlib
import logging
import os
import secrets
import ssl
import sys
import urllib.error
import urllib.request
from pathlib import Path

from ._version import version as __version__

logger = logging.getLogger(__name__)

# Bucket that releases upload their index files to, under <version>/release_artifacts/
INDEX_BUCKET_URL = "https://storage.googleapis.com/idc-index-data-artifacts"

_CHUNK_SIZE = 1024 * 1024
_USER_AGENT = f"idc-index-data/{__version__} Python-urllib/{sys.version_info[0]}.{sys.version_info[1]}"


class IndexVerificationError(Exception):
    """A downloaded index could not be checked against the hash the server reports."""


def index_url(name: str) -> str:
    """Return the bucket URL of index ``name`` for this idc-index-data version."""
    return f"{INDEX_BUCKET_URL}/{__version__}/release_artifacts/{name}.parquet"


def default_data_dir() -> Path:
    """Return the directory that downloaded indexes are stored in by default.

    This is the directory that ``platformdirs.user_data_dir("idc_index_data",
    "IDC", version=<idc-index-data version>)`` returns, which idc-index has
    used for downloaded indexes, so files it downloaded are found again.
    """
    # A variable, so that mypy checks every branch rather than only this platform's
    platform = sys.platform
    if platform == "win32":
        local_app_data = os.environ.get("LOCALAPPDATA", "")
        if not local_app_data.strip():
            local_app_data = str(Path("~/AppData/Local").expanduser())
        return Path(local_app_data, "IDC", "idc_index_data", __version__)
    if platform == "darwin":
        return Path(
            "~/Library/Application Support", "idc_index_data", __version__
        ).expanduser()
    data_home = os.environ.get("XDG_DATA_HOME", "")
    if not data_home.strip():
        data_home = str(Path("~/.local/share").expanduser())
    return Path(data_home, "idc_index_data", __version__)


def _ssl_context() -> ssl.SSLContext:
    """Return a context that trusts the system's CA certificates and certifi's.

    Python from python.org on macOS has no system CA certificates until its
    "Install Certificates" script is run. idc-index used to download with
    requests, which trusts certifi's certificates and the bundle named by
    REQUESTS_CA_BUNDLE or CURL_CA_BUNDLE, so those are trusted here as well.
    """
    context = ssl.create_default_context()
    try:
        certifi = importlib.import_module("certifi")
    except ImportError:
        pass
    else:
        context.load_verify_locations(cafile=certifi.where())
    for variable in ("REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"):
        bundle = os.environ.get(variable)
        if bundle:
            if Path(bundle).is_dir():
                context.load_verify_locations(capath=bundle)
            else:
                context.load_verify_locations(cafile=bundle)
    return context


def _md5_from_goog_hash(headers: list[str]) -> str | None:
    """Return the base64-encoded MD5 from ``x-goog-hash`` headers, or None.

    GCS sends one ``x-goog-hash`` header per hash type, e.g.
    ``crc32c=KnHoBA==`` and ``md5=lrIsHSsj96Kt05YNQqW3qA==``. A header that
    joins several with commas is accepted too.
    """
    for header in headers:
        for part in header.split(","):
            name, _, value = part.strip().partition("=")
            if name == "md5":
                return value
    return None


def download_verified(url: str, dest: Path, timeout: float = 30) -> None:
    """Download ``url`` to ``dest`` and check it against the MD5 that GCS reports.

    The response is written to a temporary file in the destination directory,
    which is moved into place only after its MD5 matches. ``dest`` therefore
    never holds a partial or unverified file.

    Raises:
        urllib.error.HTTPError: if the server returns an error status.
        urllib.error.ContentTooShortError: if the connection closes before the
            whole file is received.
        IndexVerificationError: if the object is stored compressed, the server
            reports no MD5, or the downloaded bytes do not match it.
        OSError: if the server cannot be reached or the file cannot be written.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    with urllib.request.urlopen(
        request, timeout=timeout, context=_ssl_context()
    ) as response:
        headers = response.headers
        stored_encoding = headers.get("x-goog-stored-content-encoding", "identity")
        if stored_encoding != "identity":
            msg = (
                f"{url} is stored with {stored_encoding} encoding, so the MD5 "
                "that the server reports is not the MD5 of the file."
            )
            raise IndexVerificationError(msg)
        expected_md5 = _md5_from_goog_hash(headers.get_all("x-goog-hash") or [])
        if expected_md5 is None:
            msg = f"Server reported no MD5 hash for {url}, so the download cannot be verified."
            raise IndexVerificationError(msg)
        content_length = headers.get("Content-Length")
        # usedforsecurity=False lets this run where OpenSSL is in FIPS mode
        md5 = hashlib.md5(usedforsecurity=False)
        # Not tempfile.mkstemp: it creates files with mode 0600 regardless of umask
        tmp_path = dest.with_name(f".{dest.name}.{secrets.token_hex(8)}.part")
        try:
            received = 0
            with tmp_path.open("xb") as tmp_file:
                while chunk := response.read(_CHUNK_SIZE):
                    md5.update(chunk)
                    tmp_file.write(chunk)
                    received += len(chunk)
            # http.client returns a short body without an error when the
            # connection closes early, so check the length here
            if content_length is not None and received != int(content_length):
                msg = (
                    f"Download of {url} ended after {received} of "
                    f"{content_length} bytes."
                )
                raise urllib.error.ContentTooShortError(msg, (str(dest), headers))
            actual_md5 = base64.b64encode(md5.digest()).decode("ascii")
            if actual_md5 != expected_md5:
                msg = (
                    f"MD5 of the file downloaded from {url} is {actual_md5}, "
                    f"but the server reported {expected_md5}."
                )
                raise IndexVerificationError(msg)
            tmp_path.replace(dest)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                tmp_path.unlink()
            raise
