# IDC-GDC Patient Mapping

## Approach

### gdc_parquet_generator.py

Checks which IDC patients from GDC-related collections exist as cases in GDC.

1. Checks that no IDC collection missing from `IDC_TO_GDC_PROJECTS` has patients
   in GDC (see [Review on each IDC release](#review-on-each-idc-release)).

2. Runs the BigQuery query in `idc_gdc_selection.sql` against
   `bigquery-public-data.idc_current.dicom_all` to get all imaging studies from
   GDC-related collections (tcga, cptac, apollo, ccdi, cgci, cddp_eagle, hcmi,
   alchemist, ccg).

3. Groups the unique PatientIDs by their corresponding GDC project and
   batch-queries the GDC API (`https://api.gdc.cancer.gov/cases`) using POST
   requests with `(project.project_id, submitter_id)` filters.

4. Saves the results to `gdc_idc_mapping.parquet` (ZSTD compressed). Only
   studies whose patient was found in GDC are kept.

### IDC collection to GDC project mapping

PatientIDs are only unique within a project/collection, so the GDC lookup is
scoped by project. The mapping is defined explicitly in `IDC_TO_GDC_PROJECTS` in
`gdc_parquet_generator.py`. Notable cases:

- **TCGA**: 1:1 mapping (e.g. `tcga_brca` → `TCGA-BRCA`)
- **CCDI**: `ccdi_mci` → `CCDI-MCI`
- **VAREPOP-APOLLO**: `varepop_apollo` → `VAREPOP-APOLLO`
- **CPTAC**: IDC has per-cancer sub-collections (`cptac_brca`, `cptac_luad`,
  ...) but GDC groups all CPTAC cases under umbrella projects `CPTAC-2` and
  `CPTAC-3`, so all CPTAC patients are queried against both.
- **CGCI**: `cgci_blgsp` → `CGCI-BLGSP`, `cgci_htmcp_cc` → `CGCI-HTMCP-CC`, etc.
- **HCMI**: `hcmi_cmdc` → `HCMI-CMDC`
- **ALCHEMIST**: `alchemist_alch` → `ALCHEMIST-ALCH`
- **CCG**: `ccg_cupp` → `CCG-CUPP`
- **CDDP-EAGLE-1**: `cddp_eagle_1` → `CDDP_EAGLE-1` — GDC uses an underscore
  between `CDDP` and `EAGLE` in the project name (not a hyphen).

When adding a new GDC collection to `idc_gdc_selection.sql`, also add its entry
to `IDC_TO_GDC_PROJECTS`. The function raises `ValueError` for any collection
not in the map, so missing entries are caught immediately.

### Output schema

| Column             | Type   | Description                            |
| ------------------ | ------ | -------------------------------------- |
| `collection_id`    | string | IDC collection (e.g. `tcga_brca`)      |
| `PatientID`        | string | Patient identifier                     |
| `StudyInstanceUID` | string | DICOM study UID                        |
| `StudyDate`        | string | DICOM study date                       |
| `StudyDescription` | string | DICOM study description                |
| `study_type`       | string | `M` (microscopy/SM) or `R` (radiology) |
| `gdc_case_id`      | string | GDC case UUID, or null if not found    |

## Results (IDC v26, December 2026)

Overall: **18,245 / 20,219** unique (collection, PatientID) pairs found in GDC,
covering **20,746 / 23,029** study rows. `alchemist_alch` (1,175 patients) and
`ccg_cupp` (272 patients) are new in v26 and match GDC completely.

### Collections with unmatched patients

| Collection       | Total patients | Not in GDC | In GDC | Notes                                 |
| ---------------- | -------------- | ---------- | ------ | ------------------------------------- |
| `ccdi_mci`       | 4,407          | 1,369      | 3,038  | ~31% not registered in GDC            |
| `cptac_lscc`     | 212            | 104        | 108    | Partial coverage in CPTAC-3           |
| `cgci_blgsp`     | 388            | 96         | 292    | Partial coverage                      |
| `cptac_sar`      | 88             | 88         | 0      | Not in GDC at all                     |
| `cptac_brca`     | 198            | 75         | 123    | Matched ones are in CPTAC-2           |
| `cptac_coad`     | 178            | 72         | 106    | Matched ones are in CPTAC-2           |
| `cptac_pda`      | 195            | 42         | 153    | Partial coverage                      |
| `varepop_apollo` | 41             | 34         | 7      | Most not in GDC                       |
| `cptac_gbm`      | 178            | 20         | 158    | Partial coverage                      |
| `cptac_cm`       | 98             | 17         | 81     | Added to GDC CPTAC-3 (see below)      |
| `cptac_ucec`     | 254            | 16         | 238    | Partial coverage                      |
| `cptac_luad`     | 244            | 15         | 229    | Partial coverage                      |
| `cptac_ov`       | 73             | 10         | 63     | Partial coverage                      |
| `cptac_aml`      | 91             | 8          | 83     | Partial coverage                      |
| `tcga_coad`      | 464            | 4          | 460    | PatientID suffix mismatch (see below) |
| `cptac_hnscc`    | 112            | 2          | 110    | Partial coverage                      |
| `cptac_ccrcc`    | 233            | 1          | 232    | Partial coverage                      |
| `tcga_ov`        | 591            | 1          | 590    | `TCGA-24-1932` not in GDC             |

All other collections have 100% match rate.

### Findings on unmatched patients

**Patients not in GDC at all.** Confirmed by querying the GDC API without any
project filter. These patients have imaging data in IDC but no corresponding
case record in GDC:

- **CPTAC-SAR** (sarcoma) is entirely absent from GDC; it is listed in
  `GDC_ABSENT_COLLECTIONS`. **CPTAC-CM** (cutaneous melanoma) was absent too
  until GDC added 81 of its patients to `CPTAC-3` (disease type "Nevi and
  Melanomas"), first seen with v26.
- **CCDI-MCI**: ~31% of patients not in GDC. Between the v25 and v26 runs GDC
  dropped 6 cases that had matched before (`PARGFV`, `PBCAKI`, `PBBNZF`,
  `PBBVRU`, `PBCNNN`, `PBCFPR`); they are no longer in any GDC project.
- **VAREPOP-APOLLO**: Most patients (34/41) are not in GDC.
- **Partial CPTAC coverage**: Several CPTAC sub-collections have patients in IDC
  that are not in GDC. The matched patients are typically in `CPTAC-2`; the
  unmatched ones are simply not registered in GDC.

**PatientID suffix mismatch (TCGA-COAD).** Four TCGA-COAD patients have a
trailing `A` in their IDC PatientID that GDC does not have:

| IDC PatientID   | GDC submitter_id |
| --------------- | ---------------- |
| `TCGA-AY-4070A` | `TCGA-AY-4070`   |
| `TCGA-AY-5543A` | `TCGA-AY-5543`   |
| `TCGA-AY-6197A` | `TCGA-AY-6197`   |
| `TCGA-AY-6386A` | `TCGA-AY-6386`   |

These patients exist in GDC but are not matched due to the ID discrepancy.

## Review on each IDC release

CD runs `gdc_parquet_generator.py` on every pull request and release, and
`nox -s bump` moves both SQL files in this directory to the new `idc_vNN`
dataset. So the pull request that bumps the IDC version regenerates the mapping
against the new release.

Before building the mapping, the script runs `idc_all_patients.sql` and looks up
the PatientIDs of every collection missing from `IDC_TO_GDC_PROJECTS` in GDC, in
any project. If any is found, it fails and lists each such collection with the
GDC projects and number of patients, for example:

```
IDC collections missing from IDC_TO_GDC_PROJECTS have patients in GDC.
  ccg_cupp: 272 patients in CCG-CUPP
```

To fix it, add the collection to `IDC_TO_GDC_PROJECTS`, add a matching `LIKE`
pattern to `idc_gdc_selection.sql`, and list it under
[IDC collection to GDC project mapping](#idc-collection-to-gdc-project-mapping).
If the match turns out to be a coincidental PatientID collision with an
unrelated GDC project, the check needs an exception list (none exists yet).

After a successful run, also check the log for:

- a warning that a collection in `GDC_ABSENT_COLLECTIONS` now matches GDC; if
  so, remove it from the list;
- changes in the match counts compared with the previous release; update the
  [Results](#results-idc-v26-december-2026) section.

## Collection coverage analysis

The SQL in `idc_gdc_selection.sql` selects all IDC collections whose
`collection_id` matches one of the GDC-related LIKE patterns. When a new GDC
collection is added, both the SQL pattern and `IDC_TO_GDC_PROJECTS` must be
updated in tandem.

As of v26, the patients of no other IDC collection (126 collections, 67,943
PatientIDs) are found in GDC.

The remaining IDC collections (e.g. `acrin_*`, `cmb_*`, `htan_*`, `nlst`,
`rider_*`, `qin_*`, etc.) do not correspond to any GDC project and are not
included in this mapping.
