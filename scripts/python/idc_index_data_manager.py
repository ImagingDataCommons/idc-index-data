# mypy: ignore-errors
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd

if TYPE_CHECKING:
    from google.cloud import bigquery

logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger(__name__)

# Part of every cache key: see IDCIndexDataManager._compute_cache_key
_GENERATOR_HASH = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()

# Files cached for each index, as suffixes of its name: cache/<key>/<name><suffix>
_CACHE_SUFFIXES = (".parquet", "_schema.json", ".sql")
# Also in each cache entry: the version of every BigQuery table the files came from
_SOURCES_SUFFIX = "_sources.json"


class IDCIndexDataManager:
    def __init__(self, project_id: str):
        """
        Initializes the IDCIndexDataManager using the Google Cloud Platform project ID.
        """
        from google.cloud import bigquery  # noqa: PLC0415

        self.project_id = project_id
        self.client = bigquery.Client(project=project_id)
        logger.debug("IDCIndexDataManager initialized with project ID: %s", project_id)

    @staticmethod
    def parse_table_description(sql_query: str) -> str:
        """
        Parses the table description from SQL query comments.

        The method looks for comments following the pattern:
        # table-description:
        # description text continues here
        # and can span multiple lines

        Args:
            sql_query: The SQL query string containing comments

        Returns:
            The table description as a string
        """
        description_lines = []
        logger.debug("Parsing table description from SQL query comments")
        logger.debug(sql_query)
        lines = sql_query.split("\n")

        for i, line in enumerate(lines):
            stripped = line.strip()
            if stripped == "# table-description:":
                # Collect description lines until we hit a non-comment line
                j = i + 1
                while j < len(lines):
                    next_line = lines[j]
                    next_stripped = next_line.strip()
                    if next_stripped.startswith("#") and next_stripped != "#":
                        # Remove the leading # and whitespace
                        desc_text = next_stripped[1:].strip()
                        if desc_text:
                            description_lines.append(desc_text)
                        j += 1
                    else:
                        # Empty comment line or non-comment line, stop collecting
                        break
                break

        return " ".join(description_lines)

    @staticmethod
    def parse_column_descriptions(sql_query: str) -> dict[str, str]:
        """
        Parses column descriptions from SQL query comments.

        The method looks for comments following the pattern:
        # description:
        # description text continues here
        # and can span multiple lines
        column_name or expression AS column_name,

        Args:
            sql_query: The SQL query string containing comments

        Returns:
            Dictionary mapping column names to their descriptions
        """
        descriptions: dict[str, str] = {}
        logger.debug("Parsing column descriptions from SQL query comments")
        logger.debug(sql_query)
        lines = sql_query.split("\n")

        i = 0
        while i < len(lines):
            line = lines[i]
            stripped = line.strip()

            # Check if this line starts a description comment
            if stripped == "# description:":
                # Collect description lines until we hit a non-comment line
                description_lines = []
                i += 1

                while i < len(lines):
                    next_line = lines[i]
                    next_stripped = next_line.strip()

                    # If it's a description comment line (starts with #)
                    if next_stripped.startswith("#") and next_stripped != "#":
                        # Remove the leading # and whitespace
                        desc_text = next_stripped[1:].strip()
                        if desc_text:
                            description_lines.append(desc_text)
                        i += 1
                    elif next_stripped == "#":
                        msg = (
                            "Empty comment line found inside a '# description:' block "
                            f"at line {i + 1}. Column descriptions must not contain "
                            "empty comment lines. Either remove the blank line or "
                            "end the description before it."
                        )
                        raise ValueError(msg)
                    else:
                        # Non-comment line - this should contain the column definition
                        break

                # Now parse the column definition
                if i < len(lines) and description_lines:
                    # Join the description lines
                    description = " ".join(description_lines)

                    # Find the column name by parsing the SELECT clause
                    # We need to handle multi-line column definitions with nested structures
                    column_def = ""
                    paren_depth = (
                        0  # Track parentheses depth to handle nested SELECT/FROM
                    )

                    while i < len(lines):
                        current_line = lines[i]
                        current_stripped = current_line.strip()

                        # Count parentheses to track nesting depth
                        paren_depth += current_line.count("(") - current_line.count(")")

                        # Only check for top-level SQL keywords when not inside nested structures
                        if paren_depth == 0 and any(
                            current_stripped.upper().startswith(keyword)
                            for keyword in [
                                "FROM",
                                "WHERE",
                                "GROUP BY",
                                "ORDER BY",
                                "JOIN",
                                "LEFT",
                                "RIGHT",
                                "INNER",
                                "OUTER",
                            ]
                        ):
                            # Don't include this line in column_def
                            # Don't increment i here - let outer loop handle it
                            break

                        column_def += " " + current_stripped
                        i += 1

                        # Check if we've found a complete column definition
                        # (has a comma at depth 0)
                        if paren_depth == 0 and "," in current_line:
                            break

                        # Safety check: if we've gone too deep, break
                        if paren_depth < 0:
                            break

                    # Extract column name from the definition
                    column_name = IDCIndexDataManager._extract_column_name(column_def)
                    if column_name:
                        descriptions[column_name] = description
                        logger.debug(
                            "Parsed description for column '%s': %s",
                            column_name,
                            description,
                        )
                        # throw exception if description is empty
                        if not description:
                            raise ValueError(
                                "Description for column '"
                                + column_name
                                + "' is empty, and empty descriptions are not allowed."
                            )

                else:
                    i += 1
            else:
                i += 1

        return descriptions

    @staticmethod
    def _extract_column_name(column_def: str) -> str | None:
        """
        Extracts the column name from a column definition.

        Handles various formats:
        - column_name,
        - table.column_name,
        - expression AS column_name,
        - ANY_VALUE(column) AS column_name,
        - Complex expressions with nested parentheses

        Args:
            column_def: The column definition string

        Returns:
            The column name or None if not found
        """
        # Remove trailing comma and whitespace
        column_def = column_def.strip().rstrip(",").strip()

        # Look for the last AS clause (to handle nested AS in CAST expressions)
        # Use a regex that finds the rightmost AS followed by a word (optionally backtick-quoted)
        as_matches = list(re.finditer(r"\bAS\b\s+`?(\w+)`?", column_def, re.IGNORECASE))
        if as_matches:
            # Return the last match (rightmost AS clause)
            return as_matches[-1].group(1)

        # If no AS clause, try to get the column name
        # Remove function calls and get the last word before comma
        # Handle cases like: column_name, or `column_name` (backtick-quoted reserved words),
        # or table.column_name (a qualified column keeps its own name in the output)
        parts = column_def.split()
        if parts:
            # Get the last word that looks like an identifier
            for original_part in reversed(parts):
                # Remove trailing punctuation, the table qualifier and backtick quoting
                part = original_part.rstrip(",").strip()
                part = part.rsplit(".", 1)[-1].strip("`")
                # Check if it's a valid identifier (word characters only)
                if re.match(r"^\w+$", part):
                    return part

        return None

    @staticmethod
    def _compute_cache_key(sql_file_path: str) -> str:
        """Returns the GCS cache key for the artifacts generated from one SQL file.

        The artifacts depend on the SQL and on this script, which turns the query
        result into files (e.g., it parses the column descriptions written to
        _schema.json). Both go into the key, so a change to either regenerates the
        artifacts instead of restoring ones built by the previous code.
        """
        key = hashlib.sha256(Path(sql_file_path).read_bytes())
        key.update(_GENERATOR_HASH.encode())
        return key.hexdigest()

    def _table_modified(self, table_id: str):
        """Returns when a BigQuery table was last modified, or None if it is gone.

        Lookups are remembered for the rest of the run, since many queries read
        the same tables.
        """
        if not hasattr(self, "_table_modified_memo"):
            self._table_modified_memo = {}
        if table_id not in self._table_modified_memo:
            try:
                modified = self.client.get_table(table_id).modified
            except Exception as e:
                # google.api_core.exceptions.NotFound
                if getattr(e, "code", None) != 404:
                    raise
                modified = None
            self._table_modified_memo[table_id] = modified
        return self._table_modified_memo[table_id]

    def _source_tables(self, query_job) -> list[str]:
        """Returns the tables a finished query read, as project.dataset.table.

        BigQuery lists the base tables a query read: a view is replaced by the
        tables under it, so a change to a view's definition alone is not seen.
        A script (e.g., one using EXECUTE IMMEDIATE) reads its tables in child
        jobs. The temporary tables a script creates, in datasets whose names
        start with an underscore, are left out: they are gone once it ends.
        """
        jobs = [query_job]
        if query_job.num_child_jobs:
            jobs.extend(self.client.list_jobs(parent_job=query_job))
        return sorted(
            {
                f"{table.project}.{table.dataset_id}.{table.table_id}"
                for job in jobs
                for table in getattr(job, "referenced_tables", None) or []
                if not table.dataset_id.startswith("_")
            }
        )

    def _source_versions(self, query_job, output_basename: str) -> dict | None:
        """Returns when each table a finished query read was last modified.

        Returns None when the version of the data the query read is unknown: if
        no table was found, or if a table changed after the query started.
        """
        tables = self._source_tables(query_job)
        if not tables:
            logger.warning("No source tables found for %s", output_basename)
            return None
        versions = {}
        for table_id in tables:
            modified = self._table_modified(table_id)
            if modified is None or modified >= query_job.started:
                logger.warning(
                    "%s changed while the query for %s ran",
                    table_id,
                    output_basename,
                )
                return None
            versions[table_id] = modified.isoformat()
        return versions

    def _try_restore_from_cache(
        self,
        storage_client,
        cache_bucket: str,
        cache_key: str,
        output_basename: str,
        output_dir: Path,
    ) -> bool:
        """Download cached artifacts from GCS. Returns True on cache hit.

        A cache entry is used only if every BigQuery table it was generated from
        is unchanged since: IDC can rebuild the tables of a published release in
        place, which changes neither the SQL nor the cache key.
        """
        bucket = storage_client.bucket(cache_bucket)
        cache_prefix = f"cache/{cache_key}/{output_basename}"
        blobs = {s: bucket.blob(f"{cache_prefix}{s}") for s in _CACHE_SUFFIXES}
        sources_blob = bucket.blob(f"{cache_prefix}{_SOURCES_SUFFIX}")
        # Entries cached before source tables were recorded have no sources file.
        if not all(blob.exists() for blob in [*blobs.values(), sources_blob]):
            logger.info("Cache miss for %s (hash %.8s)", output_basename, cache_key)
            return False
        sources = json.loads(sources_blob.download_as_text())
        changed = []
        for table_id, modified in sorted(sources.items()):
            current = self._table_modified(table_id)
            if current is None or current.isoformat() != modified:
                changed.append(table_id)
        if changed:
            logger.info(
                "Cache entry for %s (hash %.8s) is out of date: %d of its %d "
                "source tables changed since it was created, including %s",
                output_basename,
                cache_key,
                len(changed),
                len(sources),
                ", ".join(changed[:3]),
            )
            return False
        logger.info(
            "Cache hit for %s (hash %.8s), restoring from GCS",
            output_basename,
            cache_key,
        )
        for suffix, blob in blobs.items():
            blob.download_to_filename(str(output_dir / f"{output_basename}{suffix}"))
        return True

    def _upload_to_cache(
        self,
        storage_client,
        cache_bucket: str,
        cache_key: str,
        output_basename: str,
        output_dir: Path,
        sources: dict,
    ) -> None:
        """Upload generated artifacts to GCS cache, with their source tables.

        The sources file is uploaded last, so an entry whose upload failed
        partway is not restored.
        """
        bucket = storage_client.bucket(cache_bucket)
        cache_prefix = f"cache/{cache_key}/{output_basename}"
        for suffix in _CACHE_SUFFIXES:
            local_path = output_dir / f"{output_basename}{suffix}"
            if local_path.exists():
                bucket.blob(f"{cache_prefix}{suffix}").upload_from_filename(
                    str(local_path)
                )
        bucket.blob(f"{cache_prefix}{_SOURCES_SUFFIX}").upload_from_string(
            json.dumps(sources, indent=2, sort_keys=True),
            content_type="application/json",
        )
        logger.info("Cached %s in GCS (hash %.8s)", output_basename, cache_key)

    def _delete_superseded_cache_entries(
        self,
        storage_client,
        cache_bucket: str,
        cache_key: str,
        output_basename: str,
    ) -> None:
        """Delete the cached artifacts of one index that are stored under other keys.

        Called after the artifacts are cached under ``cache_key``. A new key means
        that the SQL file or this script changed, so entries under older keys
        would be restored only by a build of an older commit, and they may
        predate an in-place rebuild of a BigQuery dataset. Deleting them keeps
        one entry per index instead of one per change.
        """
        bucket = storage_client.bucket(cache_bucket)
        file_names = {
            f"{output_basename}{suffix}"
            for suffix in (*_CACHE_SUFFIXES, _SOURCES_SUFFIX)
        }
        deleted = 0
        for blob in bucket.list_blobs(prefix="cache/"):
            parts = blob.name.split("/")  # cache/<key>/<file name>
            if len(parts) == 3 and parts[1] != cache_key and parts[2] in file_names:
                blob.delete()
                deleted += 1
        if deleted:
            logger.info(
                "Deleted %d superseded cache files of %s", deleted, output_basename
            )

    def execute_sql_query(
        self, file_path: str
    ) -> tuple[pd.DataFrame, str, list[bigquery.SchemaField], str, bigquery.QueryJob]:
        """
        Executes the SQL query in the specified file.

        Returns:
            A tuple containing the DataFrame with query results, the output
            basename, the BigQuery schema, the SQL query string, and the finished
            query job.
        """
        with Path(file_path).open("r") as file:
            sql_query = file.read()
        # add try/catch and print query if error occurs to help with debugging
        try:
            query_job = self.client.query(sql_query)
            query_job_result = query_job.result()
        except Exception as e:
            logger.error(
                "Error occurred while executing SQL query from file: %s", file_path
            )
            logger.error(e)
            raise
        schema = query_job_result.schema  # Get schema from BigQuery QueryJob
        index_df = query_job_result.to_dataframe()
        output_basename = Path(file_path).name.split(".")[0]
        logger.debug("Executed SQL query from file: %s", file_path)
        return index_df, output_basename, schema, sql_query, query_job

    def save_schema_to_json(
        self,
        schema: list[bigquery.SchemaField],
        output_basename: str,
        sql_query: str | None = None,
        output_dir: Path | None = None,
    ) -> None:
        """
        Saves the BigQuery schema to a JSON file, including column descriptions
        parsed from SQL query comments.

        Args:
            schema: List of BigQuery SchemaField objects from the query result
            output_basename: The base name for the output file
            sql_query: The SQL query string to parse for column descriptions
            output_dir: Optional directory path for the output file
        """
        # Check for unsupported types that pandas cannot handle properly
        unsupported_types = {"DATE", "TIME", "DATETIME", "GEOGRAPHY", "JSON"}
        for field in schema:
            if field.field_type in unsupported_types:
                error_msg = (
                    f"Unsupported type '{field.field_type}' found for column '{field.name}' "
                    f"in {output_basename}. Pandas does not properly support this BigQuery type. "
                    f"Please convert this column to a supported type (e.g., STRING or TIMESTAMP)."
                )
                logger.error(error_msg)
                raise ValueError(error_msg)

        # Parse column descriptions from SQL comments
        logger.debug("Parsing column descriptions from SQL query comments")
        logger.debug(sql_query)
        if sql_query is not None:
            table_description = self.parse_table_description(sql_query)
            logger.debug("Parsed table description: %s", table_description)
            descriptions = self.parse_column_descriptions(sql_query)

            # Convert BigQuery schema to JSON-serializable format
            schema_dict = {
                "table_description": table_description,
                "columns": [
                    {
                        "name": field.name,
                        "type": field.field_type,
                        "mode": field.mode,
                        "description": descriptions.get(field.name, ""),
                    }
                    for field in schema
                ],
            }
        else:
            # If no SQL query provided, save schema without descriptions
            schema_dict = {
                "columns": [
                    {
                        "name": field.name,
                        "type": field.field_type,
                        "mode": field.mode,
                        "description": "",
                    }
                    for field in schema
                ]
            }

        # Save to JSON file
        if output_dir:
            output_dir.mkdir(parents=True, exist_ok=True)
            json_file_path = output_dir / f"{output_basename}_schema.json"
        else:
            json_file_path = Path(f"{output_basename}_schema.json")

        with json_file_path.open("w") as f:
            json.dump(schema_dict, f, indent=2)
        logger.debug("Created schema JSON file: %s", json_file_path)

    def save_sql_query(
        self,
        sql_query: str,
        output_basename: str,
        output_dir: Path | None = None,
    ) -> None:
        """
        Saves the SQL query to a file.

        Args:
            sql_query: The SQL query string
            output_basename: The base name for the output file
            output_dir: Optional directory path for the output file
        """

        if output_dir:
            output_dir.mkdir(parents=True, exist_ok=True)
            query_file_path = output_dir / f"{output_basename}.sql"
        else:
            query_file_path = Path(f"{output_basename}.sql")

        with query_file_path.open("w") as f:
            f.write(sql_query)
        logger.debug("Created SQL query file: %s", query_file_path)

    def generate_index_data_files(
        self,
        generate_compressed_csv: bool = True,
        generate_parquet: bool = False,
        output_dir: Path | None = None,
        gcs_cache_bucket: str | None = None,
        refresh_cache: bool = False,
    ) -> None:
        """
        Generates index-data files locally by executing queries against
        the Google Cloud Platform IDC project tables.

        This method iterates over SQL files in the 'scripts/sql' and 'assets'
        directories, executing each query using :func:`execute_sql_query` and
        generating a DataFrame, 'index_df'. The DataFrame is then saved as
        compressed CSV and/or Parquet file, along with schema JSON and SQL files.

        Args:
            generate_compressed_csv: Whether to generate compressed CSV files
            generate_parquet: Whether to generate Parquet files
            output_dir: Optional directory path for the output files
            gcs_cache_bucket: GCS bucket name for caching generated parquet files.
                Cache key is the SHA256 of the SQL file content and of this script.
                A cached entry is used only if none of the BigQuery tables its
                query read has been modified since it was created.
            refresh_cache: Run every query instead of restoring its artifacts from
                the cache, and replace the cached artifacts with the new ones,
                e.g., after a change to the definition of a view, which the check
                of the source tables does not see.
        """

        scripts_dir = Path(__file__).parent.parent
        sql_dir = scripts_dir / "sql"
        assets_dir = scripts_dir.parent / "assets"

        if output_dir:
            output_dir.mkdir(parents=True, exist_ok=True)

        storage_client = None
        if gcs_cache_bucket and generate_parquet and output_dir:
            from google.cloud import storage  # noqa: PLC0415

            storage_client = storage.Client(project=self.project_id)

        # Process SQL files from both directories
        sql_directories = [sql_dir, assets_dir]

        for directory in sql_directories:
            if not directory.exists():
                logger.warning("Directory not found: %s", directory)
                continue

            for file_name in Path.iterdir(directory):
                if str(file_name).endswith(".sql"):
                    file_path = Path(directory) / file_name

                    cache_key = None
                    if storage_client and gcs_cache_bucket and output_dir:
                        cache_key = self._compute_cache_key(str(file_path))
                        output_basename = file_path.stem
                    if cache_key and not refresh_cache:
                        try:
                            if self._try_restore_from_cache(
                                storage_client,
                                gcs_cache_bucket,
                                cache_key,
                                output_basename,
                                output_dir,
                            ):
                                continue
                        except Exception:
                            logger.warning(
                                "Cache restore failed for %s, falling back to BigQuery",
                                output_basename,
                                exc_info=True,
                            )

                    index_df, output_basename, schema, sql_query, query_job = (
                        self.execute_sql_query(str(file_path))
                    )
                    logger.debug(
                        "Executed and processed SQL queries from file: %s", file_path
                    )
                    if generate_compressed_csv:
                        csv_file_path = (
                            output_dir / f"{output_basename}.csv.zip"
                            if output_dir
                            else Path(f"{output_basename}.csv.zip")
                        )
                        index_df.to_csv(
                            csv_file_path,
                            compression={"method": "zip"},
                            escapechar="\\",
                        )
                        logger.debug("Created CSV zip file: %s", csv_file_path)

                    if generate_parquet:
                        parquet_file_path = (
                            output_dir / f"{output_basename}.parquet"
                            if output_dir
                            else Path(f"{output_basename}.parquet")
                        )
                        index_df.to_parquet(parquet_file_path, compression="zstd")
                        logger.debug("Created Parquet file: %s", parquet_file_path)

                        # When generating parquet, also save schema and SQL files
                        self.save_schema_to_json(
                            schema, output_basename, sql_query, output_dir
                        )
                        # Save SQL query to file
                        self.save_sql_query(sql_query, output_basename, output_dir)

                        if (
                            storage_client
                            and gcs_cache_bucket
                            and cache_key
                            and output_dir
                        ):
                            # Older entries are deleted only once this one is
                            # cached, so that one always remains.
                            uploaded = False
                            try:
                                sources = self._source_versions(
                                    query_job, output_basename
                                )
                                if sources is None:
                                    logger.warning(
                                        "Not caching %s: its source tables are unknown",
                                        output_basename,
                                    )
                                else:
                                    self._upload_to_cache(
                                        storage_client,
                                        gcs_cache_bucket,
                                        cache_key,
                                        output_basename,
                                        output_dir,
                                        sources,
                                    )
                                    uploaded = True
                            except Exception:
                                logger.warning(
                                    "Cache upload failed for %s",
                                    output_basename,
                                    exc_info=True,
                                )
                            if uploaded:
                                try:
                                    self._delete_superseded_cache_entries(
                                        storage_client,
                                        gcs_cache_bucket,
                                        cache_key,
                                        output_basename,
                                    )
                                except Exception:
                                    logger.warning(
                                        "Could not delete superseded cache entries of %s",
                                        output_basename,
                                        exc_info=True,
                                    )

    def retrieve_latest_idc_release_version(self) -> int:
        """
        Retrieves the latest IDC release version.

        This function executes a SQL query on the `version_metadata` table in the
        `idc_current` dataset of the BigQuery client. It retrieves the maximum
        `idc_version` and returns it as an integer.
        """
        query = """
        SELECT
            MAX(idc_version) AS latest_idc_release_version
        FROM
            `bigquery-public-data.idc_current.version_metadata`
        """
        query_job = self.client.query(query)
        result = query_job.result()
        return int(next(result).latest_idc_release_version)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--project",
        default=os.environ.get("GCP_PROJECT", None),
        help="Google Cloud Platform Project ID (default from GCP_PROJECT env. variable)",
    )
    parser.add_argument(
        "--generate-csv-archive",
        action="store_true",
        help="Generate idc_index.csv.zip file",
    )
    parser.add_argument(
        "--generate-parquet",
        action="store_true",
        help="Generate idc_index.parquet file",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Output directory for generated files (default: current directory)",
    )
    parser.add_argument(
        "--cache-bucket",
        default=None,
        help="GCS bucket name for caching generated parquet files (cache key = SHA256 of the SQL file and of this script; an entry is used only if the BigQuery tables its query read are unchanged)",
    )
    parser.add_argument(
        "--refresh-cache",
        action="store_true",
        help="Run every query instead of restoring results from --cache-bucket, and replace the cached results (e.g., after a change to a view definition, which the check of the source tables does not see)",
    )
    parser.add_argument(
        "--retrieve-latest-idc-release-version",
        action="store_true",
        help="Retrieve and display the latest IDC release version",
    )

    args = parser.parse_args()

    if not args.project:
        parser.error(
            "Set GCP_PROJECT environment variable or specify --project argument"
        )

    if args.refresh_cache and not args.cache_bucket:
        parser.error("--refresh-cache requires --cache-bucket")

    if any([args.generate_csv_archive, args.generate_parquet]):
        IDCIndexDataManager(args.project).generate_index_data_files(
            generate_compressed_csv=args.generate_csv_archive,
            generate_parquet=args.generate_parquet,
            output_dir=args.output_dir,
            gcs_cache_bucket=args.cache_bucket,
            refresh_cache=args.refresh_cache,
        )
    elif args.retrieve_latest_idc_release_version:
        logging.basicConfig(level=logging.ERROR, force=True)
        logger.setLevel(logging.ERROR)
        version = IDCIndexDataManager(
            args.project
        ).retrieve_latest_idc_release_version()
        print(f"{version}")
    else:
        parser.print_help()
