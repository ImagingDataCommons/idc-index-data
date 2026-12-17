"""Check which IDC PatientIDs from GDC-related collections exist in the Genomic Data Commons.

PatientID is only unique within a collection/project, so the GDC lookup is
scoped by project.  The mapping from IDC collection_id to GDC project_id is
explicit in IDC_TO_GDC_PROJECTS; add new collections there when they are added
to the SQL query.

Before building the mapping, every other collection in the IDC release is
checked against GDC (see find_unmapped_gdc_collections), so a new IDC release
that adds a GDC collection fails this script instead of silently leaving the
collection out.
"""

from __future__ import annotations

import os
import time
from collections import defaultdict
from pathlib import Path

import duckdb
import pandas as pd
import requests
from google.cloud import bigquery
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# NOTE: Requires Python 3.10+ (tested on Python 3.10+).

GDC_BASE = "https://api.gdc.cancer.gov/cases"
BATCH_SIZE = 500
SLEEP_BETWEEN_REQUESTS = 0.12
REQUEST_TIMEOUT = 30  # seconds
SQL_FILE = Path(__file__).parent / "idc_gdc_selection.sql"
ALL_PATIENTS_SQL_FILE = Path(__file__).parent / "idc_all_patients.sql"
OUTPUT_PARQUET = "gdc_idc_mapping.parquet"

# Explicit mapping from IDC collection_id to GDC project_id(s).
# CPTAC sub-collections in IDC all map to the GDC umbrella projects CPTAC-2 and CPTAC-3.
# CDDP_EAGLE-1 uses an underscore in the GDC project name (not a hyphen like most programs).
IDC_TO_GDC_PROJECTS: dict[str, list[str]] = {
    # TCGA
    "tcga_acc": ["TCGA-ACC"],
    "tcga_blca": ["TCGA-BLCA"],
    "tcga_brca": ["TCGA-BRCA"],
    "tcga_cesc": ["TCGA-CESC"],
    "tcga_chol": ["TCGA-CHOL"],
    "tcga_coad": ["TCGA-COAD"],
    "tcga_dlbc": ["TCGA-DLBC"],
    "tcga_esca": ["TCGA-ESCA"],
    "tcga_gbm": ["TCGA-GBM"],
    "tcga_hnsc": ["TCGA-HNSC"],
    "tcga_kich": ["TCGA-KICH"],
    "tcga_kirc": ["TCGA-KIRC"],
    "tcga_kirp": ["TCGA-KIRP"],
    "tcga_lgg": ["TCGA-LGG"],
    "tcga_lihc": ["TCGA-LIHC"],
    "tcga_luad": ["TCGA-LUAD"],
    "tcga_lusc": ["TCGA-LUSC"],
    "tcga_meso": ["TCGA-MESO"],
    "tcga_ov": ["TCGA-OV"],
    "tcga_paad": ["TCGA-PAAD"],
    "tcga_pcpg": ["TCGA-PCPG"],
    "tcga_prad": ["TCGA-PRAD"],
    "tcga_read": ["TCGA-READ"],
    "tcga_sarc": ["TCGA-SARC"],
    "tcga_skcm": ["TCGA-SKCM"],
    "tcga_stad": ["TCGA-STAD"],
    "tcga_tgct": ["TCGA-TGCT"],
    "tcga_thca": ["TCGA-THCA"],
    "tcga_thym": ["TCGA-THYM"],
    "tcga_ucec": ["TCGA-UCEC"],
    "tcga_ucs": ["TCGA-UCS"],
    "tcga_uvm": ["TCGA-UVM"],
    # CPTAC (IDC per-cancer sub-collections map to GDC umbrella projects)
    "cptac_aml": ["CPTAC-2", "CPTAC-3"],
    "cptac_brca": ["CPTAC-2", "CPTAC-3"],
    "cptac_ccrcc": ["CPTAC-2", "CPTAC-3"],
    "cptac_cm": ["CPTAC-2", "CPTAC-3"],
    "cptac_coad": ["CPTAC-2", "CPTAC-3"],
    "cptac_gbm": ["CPTAC-2", "CPTAC-3"],
    "cptac_hnscc": ["CPTAC-2", "CPTAC-3"],
    "cptac_lscc": ["CPTAC-2", "CPTAC-3"],
    "cptac_luad": ["CPTAC-2", "CPTAC-3"],
    "cptac_ov": ["CPTAC-2", "CPTAC-3"],
    "cptac_pda": ["CPTAC-2", "CPTAC-3"],
    "cptac_sar": ["CPTAC-2", "CPTAC-3"],
    "cptac_stad": ["CPTAC-2", "CPTAC-3"],
    "cptac_ucec": ["CPTAC-2", "CPTAC-3"],
    # Other GDC programs
    "ccdi_mci": ["CCDI-MCI"],
    "varepop_apollo": ["VAREPOP-APOLLO"],
    # v24 new GDC collections
    "cddp_eagle_1": ["CDDP_EAGLE-1"],
    "cgci_blgsp": ["CGCI-BLGSP"],
    "cgci_htmcp_cc": ["CGCI-HTMCP-CC"],
    "cgci_htmcp_dlbcl": ["CGCI-HTMCP-DLBCL"],
    "cgci_htmcp_lc": ["CGCI-HTMCP-LC"],
    "hcmi_cmdc": ["HCMI-CMDC"],
    # v26 new GDC collections
    "alchemist_alch": ["ALCHEMIST-ALCH"],
    "ccg_cupp": ["CCG-CUPP"],
}

# Collections confirmed to have no cases in GDC (imaging-only, never registered).
# These are excluded from the zero-match check in validate_gdc_matches(), which
# warns when one of them gains matches so that this list can be updated.
# (cptac_cm was removed in v26: GDC now has 81 of its patients in CPTAC-3.)
GDC_ABSENT_COLLECTIONS: frozenset[str] = frozenset({"cptac_sar"})


def _create_session() -> requests.Session:
    """Create a requests session with retry logic for transient errors."""
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


_session = _create_session()


def idc_collection_to_gdc_projects(collection_id: str) -> list[str]:
    """Return the GDC project_id(s) for the given IDC collection_id.

    Raises ValueError for unknown collections so missing mappings are caught
    immediately rather than silently querying the wrong GDC project.
    """
    projects = IDC_TO_GDC_PROJECTS.get(collection_id)
    if projects is None:
        msg = f"No GDC project mapping for IDC collection {collection_id!r} — add it to IDC_TO_GDC_PROJECTS"
        raise ValueError(msg)
    return projects


def run_bigquery(project_id: str | None = None) -> pd.DataFrame:
    """Execute the BigQuery SQL from idc_gdc_selection.sql and return a DataFrame.

    Returns a DataFrame with columns:
        collection_id, PatientID, StudyInstanceUID, StudyDate,
        StudyDescription, study_type
    """
    sql = SQL_FILE.read_text()
    print(f"Running BigQuery query from {SQL_FILE} ...")
    client = bigquery.Client(project=project_id)
    df = client.query(sql).result().to_dataframe()
    print(
        f"BigQuery returned {len(df)} study rows, "
        f"{df['PatientID'].nunique()} unique patients."
    )
    return df


def _gdc_post(filters: dict, fields: str, size: int, offset: int = 0) -> dict:
    """Send a POST request to the GDC cases endpoint and return the JSON data."""
    body = {
        "filters": filters,
        "fields": fields,
        "size": size,
        "from": offset,
    }
    resp = _session.post(
        GDC_BASE,
        json=body,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        timeout=REQUEST_TIMEOUT,
    )
    resp.raise_for_status()
    return resp.json().get("data", {})


def find_unmapped_gdc_collections(
    project_id: str | None = None,
) -> dict[str, dict[str, int]]:
    """Find IDC collections outside IDC_TO_GDC_PROJECTS whose patients are in GDC.

    Looks up the PatientIDs of every other collection in the release
    (idc_all_patients.sql) as GDC submitter_ids, in any GDC project.

    Returns a dict mapping collection_id -> {GDC project_id: number of patients}.
    """
    sql = ALL_PATIENTS_SQL_FILE.read_text()
    print(f"Running BigQuery query from {ALL_PATIENTS_SQL_FILE} ...")
    client = bigquery.Client(project=project_id)
    df = client.query(sql).result().to_dataframe()
    df = df[~df["collection_id"].isin(IDC_TO_GDC_PROJECTS)]
    patient_ids = sorted(df["PatientID"].unique())
    print(
        f"Checking {len(patient_ids)} PatientIDs from "
        f"{df['collection_id'].nunique()} unmapped collections against all of GDC ..."
    )

    # submitter_id -> GDC projects that have a case with it. Errors are not
    # caught: an incomplete check must not pass.
    sid_projects: dict[str, set[str]] = defaultdict(set)
    for start in range(0, len(patient_ids), BATCH_SIZE):
        filters = {
            "op": "in",
            "content": {
                "field": "submitter_id",
                "value": patient_ids[start : start + BATCH_SIZE],
            },
        }
        offset = 0
        while True:
            data = _gdc_post(
                filters, "submitter_id,project.project_id", BATCH_SIZE, offset
            )
            hits = data.get("hits", [])
            for hit in hits:
                sid_projects[hit["submitter_id"]].add(hit["project"]["project_id"])
            offset += len(hits)
            time.sleep(SLEEP_BETWEEN_REQUESTS)
            if not hits or offset >= data.get("pagination", {}).get("total", 0):
                break

    found: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for cid, pid in df[["collection_id", "PatientID"]].itertuples(index=False):
        for gdc_project in sid_projects.get(pid, ()):
            found[cid][gdc_project] += 1
    return {cid: dict(projects) for cid, projects in found.items()}


def _extract_sid_to_uuid(hits: list[dict]) -> dict[str, str]:
    """Extract submitter_id -> case UUID mapping from GDC API hits."""
    mapping: dict[str, str] = {}
    for hit in hits:
        sid = hit.get("submitter_id")
        case_uuid = hit.get("id") or hit.get("case_id")
        if sid and case_uuid:
            mapping[sid] = case_uuid
    return mapping


def _fetch_remaining_pages(
    filters: dict, already_fetched: int, total: int
) -> dict[str, str]:
    """Page through remaining GDC results for a single batch filter.

    Returns submitter_id -> case UUID mapping.
    """
    found: dict[str, str] = {}
    page_size = 500
    offset = already_fetched

    while offset < total:
        try:
            data = _gdc_post(filters, "submitter_id,case_id", page_size, offset)
            hits = data.get("hits", [])
            if not hits:
                break
            found.update(_extract_sid_to_uuid(hits))
            offset += len(hits)
        except requests.RequestException as exc:
            print(f"    WARNING: GDC pagination error at offset {offset}: {exc}")
            break
        time.sleep(SLEEP_BETWEEN_REQUESTS)

    return found


def check_patients_in_gdc_by_project(
    project_ids: list[str],
    patient_ids: list[str],
    batch_size: int = BATCH_SIZE,
) -> dict[str, str]:
    """Query the GDC API for patients within specific project(s).

    Uses POST requests to avoid URL length limits with large batches.

    Args:
        project_ids: GDC project_id(s) to scope the search (e.g. ["TCGA-BRCA"]
                     or ["CPTAC-2", "CPTAC-3"]).
        patient_ids: PatientIDs (submitter_ids) to look up.
        batch_size:  Number of IDs per API request.

    Returns:
        Dict mapping submitter_id -> GDC case UUID for patients found in GDC.
    """
    found: dict[str, str] = {}
    total = len(patient_ids)
    num_batches = (total + batch_size - 1) // batch_size

    for i in range(num_batches):
        start = i * batch_size
        end = min(start + batch_size, total)
        batch = patient_ids[start:end]

        filters = {
            "op": "and",
            "content": [
                {
                    "op": "in",
                    "content": {
                        "field": "project.project_id",
                        "value": project_ids,
                    },
                },
                {
                    "op": "in",
                    "content": {
                        "field": "submitter_id",
                        "value": batch,
                    },
                },
            ],
        }

        print(f"    batch {i + 1}/{num_batches} (IDs {start + 1}-{end} of {total}) ...")

        try:
            data = _gdc_post(filters, "submitter_id,case_id", len(batch))
            hits = data.get("hits", [])
            found.update(_extract_sid_to_uuid(hits))

            pagination = data.get("pagination", {})
            api_total = pagination.get("total", 0)
            if api_total > len(hits):
                found.update(
                    _fetch_remaining_pages(
                        filters, already_fetched=len(hits), total=api_total
                    )
                )
        except requests.RequestException as exc:
            print(f"    WARNING: GDC API error for batch {i + 1}: {exc}")

        time.sleep(SLEEP_BETWEEN_REQUESTS)

    return found


def check_all_patients(
    studies_df: pd.DataFrame,
) -> dict[tuple[str, str], str]:
    """Check all patients against GDC, grouped by project.

    Returns a dict mapping (collection_id, PatientID) -> GDC case UUID.
    """
    # Group unique patients by the GDC project(s) they map to.
    # Key: tuple of GDC project IDs -> dict of collection_id -> list of PatientIDs.
    project_to_patients: dict[tuple[str, ...], dict[str, list[str]]] = defaultdict(
        lambda: defaultdict(list)
    )

    pairs = studies_df[["collection_id", "PatientID"]].dropna().drop_duplicates()
    for _, row in pairs.iterrows():
        cid = row["collection_id"]
        pid = row["PatientID"]
        gdc_projects = tuple(idc_collection_to_gdc_projects(cid))
        project_to_patients[gdc_projects][cid].append(pid)

    found_map: dict[tuple[str, str], str] = {}

    for gdc_projects, collections in sorted(project_to_patients.items()):
        # Collect all unique PatientIDs across sub-collections that share
        # the same GDC project(s) (relevant for CPTAC).
        all_pids: list[str] = sorted(
            {pid for pids in collections.values() for pid in pids}
        )
        print(
            f"  GDC project(s) {', '.join(gdc_projects)}: "
            f"{len(all_pids)} unique patients ..."
        )

        sid_to_uuid = check_patients_in_gdc_by_project(list(gdc_projects), all_pids)

        # Map found submitter_ids back to their (collection_id, PatientID) pairs.
        for cid, pids in collections.items():
            for pid in pids:
                if pid in sid_to_uuid:
                    found_map[(cid, pid)] = sid_to_uuid[pid]

    return found_map


def save_results(df: pd.DataFrame, output_path: str = OUTPUT_PARQUET) -> None:
    """Save the results DataFrame to Parquet using duckdb."""
    # Convert BigQuery db_dtypes (e.g. dbdate) to strings so duckdb can handle them.
    for col in df.columns:
        if df[col].dtype.name not in ("object", "bool", "int64", "float64"):
            df[col] = df[col].astype(str)
    con = duckdb.connect()
    try:
        con.register("result_df", df)
        con.execute(
            f"COPY (SELECT * FROM result_df) TO '{output_path}' "
            f"(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        print(f"Saved {len(df)} rows to {output_path}")
    finally:
        con.close()


def validate_gdc_matches(studies_df: pd.DataFrame) -> None:
    """Raise an error if any mapped collection has zero GDC case ID matches.

    Collections in GDC_ABSENT_COLLECTIONS are exempt (confirmed not in GDC).
    A zero-match result for any other collection most likely indicates a wrong
    GDC project ID in IDC_TO_GDC_PROJECTS.
    """
    errors: list[str] = []
    for cid, group in studies_df.groupby("collection_id"):
        if cid in GDC_ABSENT_COLLECTIONS:
            n_matched = group["gdc_case_id"].notna().sum()
            if n_matched:
                print(
                    f"  WARNING: {cid} is in GDC_ABSENT_COLLECTIONS but "
                    f"{n_matched}/{len(group)} rows matched GDC; remove it from "
                    "the list and update IDC_GDC_MAPPING.md"
                )
            continue
        if group["gdc_case_id"].notna().sum() == 0:
            errors.append(
                f"  {cid}: 0/{len(group)} rows matched — check IDC_TO_GDC_PROJECTS"
            )
    if errors:
        msg = "Collections with no GDC matches (expected at least one):\n" + "\n".join(
            errors
        )
        raise RuntimeError(msg)


def main() -> None:
    """Main entry point."""
    project_id = os.environ.get("GCP_PROJECT")

    unmapped = find_unmapped_gdc_collections(project_id)
    if unmapped:
        lines = [
            f"  {cid}: "
            + ", ".join(f"{n} patients in {p}" for p, n in sorted(projects.items()))
            for cid, projects in sorted(unmapped.items())
        ]
        msg = (
            "IDC collections missing from IDC_TO_GDC_PROJECTS have patients in "
            "GDC.\nAdd them to IDC_TO_GDC_PROJECTS and idc_gdc_selection.sql "
            "(see IDC_GDC_MAPPING.md):\n" + "\n".join(lines)
        )
        raise RuntimeError(msg)

    studies_df = run_bigquery(project_id)

    if studies_df.empty:
        print("No studies returned from BigQuery. Exiting.")
        return

    n_patients = studies_df["PatientID"].nunique()
    print(
        f"Checking {n_patients} unique PatientIDs against GDC API "
        f"(scoped by project) ..."
    )

    found_map = check_all_patients(studies_df)

    # Add gdc_case_id column (UUID); presence of a value implies the patient is in GDC.
    studies_df["gdc_case_id"] = studies_df.apply(
        lambda row: found_map.get((row["collection_id"], row["PatientID"])), axis=1
    )

    n_found = studies_df["gdc_case_id"].notna().sum()
    n_total = len(studies_df)
    n_patients_found = len(found_map)
    print("\nSummary:")
    print(f"  Studies: {n_found}/{n_total} rows have PatientID in GDC")
    print(
        f"  Patients: {n_patients_found}/{n_patients} unique (collection, PatientID) pairs in GDC"
    )

    validate_gdc_matches(studies_df)

    studies_df = studies_df[studies_df["gdc_case_id"].notna()].reset_index(drop=True)
    print(f"  Rows after dropping NULL gdc_case_id: {len(studies_df)}")
    save_results(studies_df)


if __name__ == "__main__":
    main()
