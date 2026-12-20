from __future__ import annotations

from pathlib import Path

from scripts.python.idc_index_data_manager import IDCIndexDataManager

"""Test script to verify column description parsing with real SQL files."""


def test_real_sql_files() -> None:
    """Test parsing descriptions from actual SQL files in the repository."""
    scripts_dir = Path(__file__).parent.parent / "scripts"
    sql_dir = scripts_dir / "sql"

    # Test collections_index.sql
    collections_sql_path = sql_dir / "collections_index.sql"
    if collections_sql_path.exists():
        with collections_sql_path.open("r") as f:
            sql_query = f.read()

        descriptions = IDCIndexDataManager.parse_column_descriptions(sql_query)
        print("\n=== collections_index.sql ===")
        print(f"Found {len(descriptions)} column descriptions:")
        for col_name, desc in descriptions.items():
            print(f"  {col_name}: {desc[:60]}...")

        # Validate expected columns
        expected_columns = [
            "collection_name",
            "collection_id",
            "cancer_types",
            "tumor_locations",
            "subjects",
            "species",
            "sources",
            "supporting_data",
            "program_id",
            "status",
            "updated",
            "description",
        ]
        for col in expected_columns:
            assert col in descriptions, (
                f"Expected column '{col}' not found in descriptions"
            )
        print("✓ All expected columns found")

    # Test idc_index.sql
    idc_index_sql_path = sql_dir / "idc_index.sql"
    if idc_index_sql_path.exists():
        with idc_index_sql_path.open("r") as f:
            sql_query = f.read()

        descriptions = IDCIndexDataManager.parse_column_descriptions(sql_query)
        print("\n=== idc_index.sql ===")
        print(f"Found {len(descriptions)} column descriptions:")

        # Show first 10 descriptions
        for i, (col_name, desc) in enumerate(descriptions.items()):
            if i < 10:
                print(f"  {col_name}: {desc[:60]}...")
            else:
                break

        if len(descriptions) > 10:
            print(f"  ... and {len(descriptions) - 10} more")

        # Validate some expected columns
        expected_columns = [
            "collection_id",
            "analysis_result_id",
            "PatientID",
            "SeriesInstanceUID",
            "StudyInstanceUID",
            "source_DOI",
            "PatientAge",
            "PatientSex",
            "StudyDate",
            "series_size_MB",
        ]
        for col in expected_columns:
            if col in descriptions:
                print(f"✓ Found expected column: {col}")
            else:
                print(f"✗ Missing expected column: {col}")


def test_prior_versions_index_descriptions() -> None:
    """prior_versions_index.sql is procedural; its static final SELECT must still be
    documented like any other index, every output column included."""
    sql_path = (
        Path(__file__).parent.parent / "scripts" / "sql" / "prior_versions_index.sql"
    )
    sql_query = sql_path.read_text()

    assert IDCIndexDataManager.parse_table_description(sql_query)
    descriptions = IDCIndexDataManager.parse_column_descriptions(sql_query)
    assert set(descriptions) == {
        "collection_id",
        "PatientID",
        "SeriesInstanceUID",
        "StudyInstanceUID",
        "Modality",
        "gcs_bucket",
        "crdc_series_uuid",
        "series_size_MB",
        "series_aws_url",
        "aws_bucket",
        "min_idc_version",
        "max_idc_version",
    }


def test_release_history_index_descriptions() -> None:
    """release_history_index.sql is procedural; its static final SELECT must still be
    documented like any other index, every output column included."""
    sql_path = Path(__file__).parent.parent / "assets" / "release_history_index.sql"
    sql_query = sql_path.read_text()

    assert IDCIndexDataManager.parse_table_description(sql_query)
    descriptions = IDCIndexDataManager.parse_column_descriptions(sql_query)
    assert set(descriptions) == {
        "idc_version",
        "release_month",
        "collections",
        "analysis_results",
        "patients",
        "studies",
        "series",
        "instances",
        "size_MB",
        "collection_ids",
        "analysis_result_ids",
    }


if __name__ == "__main__":
    test_real_sql_files()
