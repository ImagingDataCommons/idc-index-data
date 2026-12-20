"""
Copyright (c) 2024 Andrey Fedorov. All rights reserved.

idc-index-data: ImagingDataCommons index to query and download data.
"""

from __future__ import annotations

import json
import logging
import os
from importlib.metadata import distribution
from pathlib import Path

from ._fetch import (
    IndexVerificationError,
    default_data_dir,
    download_verified,
    index_url,
)
from ._version import version as __version__

logger = logging.getLogger(__name__)

__all__ = [
    "IDC_INDEX_CSV_ARCHIVE_FILEPATH",
    "IDC_INDEX_PARQUET_FILEPATH",
    "INDEX_METADATA",
    "PRIOR_VERSIONS_INDEX_PARQUET_FILEPATH",
    "IndexVerificationError",
    "__version__",
    "fetch_index",
]


def _lookup(path: str, optional: bool = False) -> Path | None:
    """Support editable installation by looking up path using distribution API."""
    files = distribution("idc_index_data").files
    if files is not None:
        for _file in files:
            if str(_file) == path:
                return Path(str(_file.locate())).resolve(strict=True)
    if optional:
        return None

    msg = f"Failed to lookup '{path}`."
    raise FileNotFoundError(msg)


def _load_json(path: Path | None) -> dict[str, object] | None:
    """Load JSON file and return as dictionary."""
    if path is None:
        return None
    try:
        with path.open() as f:
            return json.load(f)  # type: ignore[no-any-return]
    except FileNotFoundError:
        # File doesn't exist - expected for optional schema files
        return None
    except json.JSONDecodeError as e:
        # File exists but contains invalid JSON - log error for debugging
        logger.warning(
            "Failed to parse JSON schema file %s: %s at line %d column %d",
            path,
            e.msg,
            e.lineno,
            e.colno,
        )
        return None


def _load_text(path: Path | None) -> str | None:
    """Load text file and return as string."""
    if path is None:
        return None
    try:
        with path.open() as f:
            return f.read()
    except FileNotFoundError:
        return None


IDC_INDEX_CSV_ARCHIVE_FILEPATH: Path | None = _lookup(
    "idc_index_data/idc_index.csv.zip", optional=True
)
IDC_INDEX_PARQUET_FILEPATH: Path | None = _lookup("idc_index_data/idc_index.parquet")
PRIOR_VERSIONS_INDEX_PARQUET_FILEPATH: Path | None = _lookup(
    "idc_index_data/prior_versions_index.parquet"
)

# Build unified metadata dictionary for all indices
_ALL_INDICES = [
    "idc_index",
    "prior_versions_index",
    "collections_index",
    "analysis_results_index",
    "clinical_index",
    "sm_index",
    "sm_instance_index",
    "seg_index",
    "ann_index",
    "ann_group_index",
    "contrast_index",
    "volume_geometry_index",
    "rtstruct_index",
    "version_metadata_index",
    "ct_index",
    "mr_index",
    "pt_index",
    "release_history_index",
]

INDEX_METADATA: dict[str, dict[str, Path | dict[str, object] | str | None]] = {}

for index_name in _ALL_INDICES:
    # Lookup file paths
    parquet_path = _lookup(f"idc_index_data/{index_name}.parquet", optional=True)
    schema_path = _lookup(f"idc_index_data/{index_name}_schema.json", optional=True)
    sql_path = _lookup(f"idc_index_data/{index_name}.sql", optional=True)

    # Load file contents
    schema_dict = _load_json(schema_path)
    sql_text = _load_text(sql_path)

    # Store in unified structure
    INDEX_METADATA[index_name] = {
        "parquet_filepath": parquet_path,
        "schema_path": schema_path,
        "schema": schema_dict,
        "sql_path": sql_path,
        "sql": sql_text,
        "url": index_url(index_name),
    }


def fetch_index(name: str, data_dir: str | os.PathLike[str] | None = None) -> Path:
    """Return the path of a local copy of index ``name``, downloading it if needed.

    An index bundled in this package is returned from the package. Any other
    index is downloaded once from the ``url`` in its ``INDEX_METADATA`` entry
    and checked against the MD5 that the bucket reports. Later calls return
    the downloaded copy without network access.

    Args:
        name: A key of ``INDEX_METADATA``, such as ``"sm_index"``.
        data_dir: Directory for downloaded indexes. Defaults to a per-user
            data directory for this idc-index-data version.

    Raises:
        ValueError: if ``name`` is not a key of ``INDEX_METADATA``.
        urllib.error.HTTPError: if the bucket returns an error status.
        IndexVerificationError: if the download does not match the MD5 that
            the bucket reports, or the bucket reports none.
        OSError: if the bucket cannot be reached or the file cannot be written.
    """
    if name not in INDEX_METADATA:
        msg = f"Unknown index {name!r}. Known indexes: {', '.join(INDEX_METADATA)}."
        raise ValueError(msg)
    bundled_path = INDEX_METADATA[name]["parquet_filepath"]
    if isinstance(bundled_path, Path):
        return bundled_path
    dest = Path(
        data_dir if data_dir is not None else default_data_dir(), f"{name}.parquet"
    )
    if not dest.is_file():
        url = index_url(name)
        logger.info("Downloading %s from %s to %s", name, url, dest)
        download_verified(url, dest)
    return dest
