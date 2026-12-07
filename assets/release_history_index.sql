# table-description:
# One row per IDC data release, from the first release to the current one, describing what that
# release contained: its totals, and the collections and analysis results it included. Each row is
# computed from that release's own BigQuery dataset. The version columns of the main index and
# prior_versions_index record only the first and last release that served a series, so they show
# data that one release removed and a later release restored as served throughout; this table
# does not. Only data available to the public is counted: releases v6 to v11 still list the
# collections that had become limited access, marked as such, and these are left out. Compare
# consecutive rows to find the collections and analysis results that a release added or removed:
# identifiers are given in the format of the current release in every row. Each row reflects that
# release's dataset as it is when this index is generated.

-- For details on the syntax, see
-- https://cloud.google.com/bigquery/docs/reference/standard-sql/procedural-language
--
-- EXECUTE IMMEDIATE collects the totals of every release into a temporary table, since the list
-- of releases to read is only known at run time. The final SELECT is static, so its column
-- descriptions are parsed like those of any other index.

DECLARE latest_idc_version INT64 DEFAULT 25;
DECLARE union_all_query STRING;

-- Month in which each release was published, as given in the headings of the IDC data release
-- notes (https://learn.canceridc.dev/data/data-release-notes). The version_metadata timestamps in
-- BigQuery record when a version was created, which can be months earlier. `nox -s bump` adds a
-- line for a new release with the month the bump is run; correct it if the release is published
-- in a different month.
DECLARE release_months ARRAY<STRUCT<idc_version INT64, release_month STRING>> DEFAULT [
  (1, '2020-10'),
  (2, '2021-06'),
  (3, '2021-08'),
  (4, '2021-09'),
  (5, '2021-12'),
  (6, '2022-01'),
  (7, '2022-02'),
  (8, '2022-04'),
  (9, '2022-05'),
  (10, '2022-08'),
  (11, '2022-09'),
  (12, '2022-11'),
  (13, '2023-03'),
  (14, '2023-05'),
  (15, '2023-07'),
  (16, '2023-09'),
  (17, '2023-12'),
  (18, '2024-04'),
  (19, '2024-09'),
  (20, '2024-11'),
  (21, '2025-05'),
  (22, '2025-09'),
  (23, '2025-11'),
  (24, '2026-05'),
  (25, '2026-10')
];

-- One SELECT per release, each reading every instance of that release that the public can access.
-- dicom_all has an access column from v5 on; releases v6 to v11 keep the series of collections
-- that became limited access, with access set to Limited.
--
-- Identifiers changed format over the releases (TCGA-BRCA, then tcga_brca), so every identifier is
-- lowercased and has each character other than a letter or digit replaced by an underscore, which
-- leaves identifiers in the current format unchanged.
--
-- A series belongs to the analysis result whose DOI, in that release's analysis_results_metadata,
-- is the series' Source_DOI. DOIs are compared from their "10." prefix on, ignoring case. Before v4,
-- analysis_results_metadata gives titles in place of identifiers, so the identifiers are taken from
-- the v4 table, by DOI. From v18 on, dicom_all also has an analysis_result_id column, which is used
-- where it is set: in v18 to v22 it is missing for the series of some analysis results.
SET union_all_query = (
  SELECT STRING_AGG(
    FORMAT("""
    SELECT
      %d AS idc_version,
      COUNT(DISTINCT collection_id) AS collections,
      COUNT(DISTINCT analysis_result_id) AS analysis_results,
      COUNT(DISTINCT PatientID) AS patients,
      COUNT(DISTINCT StudyInstanceUID) AS studies,
      COUNT(DISTINCT SeriesInstanceUID) AS series,
      COUNT(SOPInstanceUID) AS instances,
      SUM(SAFE_CAST(instance_size AS FLOAT64)) / 1000000. AS size_MB,
      ARRAY_AGG(DISTINCT collection_id IGNORE NULLS ORDER BY collection_id) AS collection_ids,
      ARRAY_AGG(DISTINCT analysis_result_id IGNORE NULLS ORDER BY analysis_result_id)
        AS analysis_result_ids
    FROM (
      SELECT
        LOWER(REGEXP_REPLACE(dicom_all.collection_id, r'[^A-Za-z0-9]', '_')) AS collection_id,
        LOWER(REGEXP_REPLACE(%s, r'[^A-Za-z0-9]', '_')) AS analysis_result_id,
        dicom_all.PatientID,
        dicom_all.StudyInstanceUID,
        dicom_all.SeriesInstanceUID,
        dicom_all.SOPInstanceUID,
        dicom_all.instance_size
      FROM `bigquery-public-data.idc_v%d.dicom_all` AS dicom_all
      LEFT JOIN (%s) AS analysis_results
        ON REGEXP_EXTRACT(LOWER(dicom_all.Source_DOI), r'10[.].+$') = analysis_results.doi
      %s
    )
    """,
      version,
      IF(
        version >= 18,
        'COALESCE(dicom_all.analysis_result_id, analysis_results.analysis_result_id)',
        'analysis_results.analysis_result_id'
      ),
      version,
      IF(
        version >= 4,
        FORMAT("""
        SELECT
          REGEXP_EXTRACT(LOWER(%s), r'10[.].+$') AS doi,
          ANY_VALUE(ID) AS analysis_result_id
        FROM `bigquery-public-data.idc_v%d.analysis_results_metadata`
        GROUP BY doi
        """, IF(version >= 18, 'source_doi', 'DOI'), version),
        FORMAT("""
        SELECT
          REGEXP_EXTRACT(LOWER(titled.DOI), r'10[.].+$') AS doi,
          ANY_VALUE(COALESCE(v4.ID, titled.Collection)) AS analysis_result_id
        FROM `bigquery-public-data.idc_v%d.analysis_results_metadata` AS titled
        LEFT JOIN `bigquery-public-data.idc_v4.analysis_results_metadata` AS v4
          ON LOWER(v4.DOI) = LOWER(titled.DOI)
        GROUP BY doi
        """, version)
      ),
      IF(version >= 5, "WHERE dicom_all.access = 'Public'", '')
    ),
    " UNION ALL "
    ORDER BY version
  )
  FROM UNNEST(GENERATE_ARRAY(1, latest_idc_version)) AS version
);

EXECUTE IMMEDIATE FORMAT("""
CREATE TEMP TABLE release_totals AS
%s
""",
  union_all_query
);

SELECT
  # description:
  # IDC data release number (integer, e.g., 25 for v25)
  totals.idc_version,
  # description:
  # month the release was published, as YYYY-MM, taken from the headings of the IDC data release
  # notes
  IF(
    months.release_month IS NULL,
    ERROR(FORMAT('No release month for IDC v%d: add it to release_months', totals.idc_version)),
    months.release_month
  ) AS release_month,
  # description:
  # number of collections with data available to the public in the release
  totals.collections,
  # description:
  # number of analysis results with data in the release
  totals.analysis_results,
  # description:
  # number of distinct patients in the release (DICOM attribute PatientID)
  totals.patients,
  # description:
  # number of studies in the release (distinct DICOM StudyInstanceUID)
  totals.studies,
  # description:
  # number of series in the release (distinct DICOM SeriesInstanceUID)
  totals.series,
  # description:
  # number of DICOM instances (files) in the release
  totals.instances,
  # description:
  # total size of the release in megabytes
  totals.size_MB,
  # description:
  # sorted list of the identifiers of the collections in the release, in the format of the current
  # release; compare with the previous release to find the collections it added or removed
  totals.collection_ids,
  # description:
  # sorted list of the identifiers of the analysis results with data in the release, in the format
  # of the current release; compare with the previous release to find the analysis results it added
  # or removed
  totals.analysis_result_ids
FROM release_totals AS totals
LEFT JOIN UNNEST(release_months) AS months
  ON months.idc_version = totals.idc_version
ORDER BY totals.idc_version
