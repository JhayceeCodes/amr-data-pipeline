import json
import shutil
from pathlib import Path
from unittest.mock import Mock

import pytest

from amr_pipeline.ingestion import bronze


# ---------------------------------------------------------------------------
# Fixtures and helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def source_csv(tmp_path: Path) -> Path:
    """Create a small source CSV."""
    path = tmp_path / "source" / "microbiology_cultures_cohort.csv"
    path.parent.mkdir(parents=True)

    path.write_text(
        "anon_id,encounter_id,organism\n"
        "A001,1001,Escherichia coli\n"
        "A002,1002,Klebsiella pneumoniae\n"
        "A003,1003,Staphylococcus aureus\n",
        encoding="utf-8",
    )

    return path


@pytest.fixture
def bronze_dir(tmp_path: Path) -> Path:
    return tmp_path / "data" / "bronze"


@pytest.fixture
def mock_parquet_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    """Mock Parquet writing while creating a fingerprintable directory."""

    def write(
        snapshot_path: Path,
        parquet_path: Path,
        expected_rows: int,
    ) -> int:
        parquet_path.mkdir(parents=True, exist_ok=False)

        (parquet_path / "part-00000.parquet").write_bytes(
            b"mock-parquet-data"
        )

        return expected_rows

    writer = Mock(side_effect=write)

    monkeypatch.setattr(
        bronze,
        "write_bronze_parquet",
        writer,
    )

    return writer


@pytest.fixture
def mock_parquet_counter(
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    """Mock reading an existing Parquet dataset."""

    counter = Mock(return_value=3)

    monkeypatch.setattr(
        bronze,
        "count_parquet_rows",
        counter,
    )

    return counter


def artifact_paths(
    source_csv: Path,
    bronze_dir: Path,
) -> dict[str, Path]:
    """Return the expected Bronze artifact paths."""
    return {
        "snapshot": bronze_dir / "raw" / source_csv.name,
        "parquet": bronze_dir / "parquet" / source_csv.stem,
        "manifest": (
            bronze_dir
            / "manifests"
            / f"{source_csv.stem}.manifest.json"
        ),
    }


def read_manifest(path: Path) -> dict:
    with path.open(encoding="utf-8") as source:
        return json.load(source)


def ingest(
    source_csv: Path,
    bronze_dir: Path,
) -> dict:
    return bronze.ingest_csv_to_bronze(
        source_path=source_csv,
        bronze_dir=bronze_dir,
    )


# ---------------------------------------------------------------------------
# Initial ingestion
# ---------------------------------------------------------------------------


def test_initial_ingestion_creates_all_bronze_artifacts(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
) -> None:
    manifest = ingest(source_csv, bronze_dir)

    paths = artifact_paths(source_csv, bronze_dir)

    assert paths["snapshot"].is_file()
    assert paths["parquet"].is_dir()
    assert paths["manifest"].is_file()

    assert manifest["manifest_version"] == bronze.MANIFEST_VERSION
    assert manifest["ingestion_status"] == "success"

    assert manifest["source_filename"] == source_csv.name
    assert manifest["source_row_count"] == 3
    assert manifest["snapshot_row_count"] == 3
    assert manifest["parquet_row_count"] == 3

    assert manifest["source_sha256"] == bronze.calculate_sha256(
        source_csv
    )

    assert manifest["snapshot_sha256"] == bronze.calculate_sha256(
        paths["snapshot"]
    )

    assert manifest["parquet_sha256"] == bronze.calculate_path_sha256(
        paths["parquet"]
    )

    assert (
        manifest["fingerprint_version"]
        == bronze.DIRECTORY_FINGERPRINT_VERSION
    )

    assert manifest["pipeline_run_id"]
    assert manifest["ingestion_timestamp_utc"]

    persisted_manifest = read_manifest(paths["manifest"])

    assert persisted_manifest == manifest

    mock_parquet_writer.assert_called_once()


def test_initial_ingestion_preserves_source_snapshot(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
) -> None:
    original_content = source_csv.read_bytes()

    ingest(source_csv, bronze_dir)

    snapshot_path = artifact_paths(
        source_csv,
        bronze_dir,
    )["snapshot"]

    assert snapshot_path.read_bytes() == original_content


# ---------------------------------------------------------------------------
# Idempotent reuse
# ---------------------------------------------------------------------------


def test_repeat_ingestion_reuses_verified_artifacts(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
    mock_parquet_counter: Mock,
) -> None:
    first_manifest = ingest(source_csv, bronze_dir)

    second_manifest = ingest(source_csv, bronze_dir)

    assert second_manifest == first_manifest

    mock_parquet_writer.assert_called_once()
    mock_parquet_counter.assert_called_once()

    paths = artifact_paths(source_csv, bronze_dir)

    assert paths["snapshot"].is_file()
    assert paths["parquet"].is_dir()
    assert paths["manifest"].is_file()


def test_repeat_ingestion_preserves_original_run_id(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
    mock_parquet_counter: Mock,
) -> None:
    first_manifest = ingest(source_csv, bronze_dir)

    second_manifest = ingest(source_csv, bronze_dir)

    assert (
        first_manifest["pipeline_run_id"]
        == second_manifest["pipeline_run_id"]
    )

    assert (
        first_manifest["ingestion_timestamp_utc"]
        == second_manifest["ingestion_timestamp_utc"]
    )


# ---------------------------------------------------------------------------
# Legacy manifest migration
# ---------------------------------------------------------------------------


def test_legacy_manifest_is_upgraded_without_reingestion(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
    mock_parquet_counter: Mock,
) -> None:
    original_manifest = ingest(source_csv, bronze_dir)

    manifest_path = artifact_paths(
        source_csv,
        bronze_dir,
    )["manifest"]

    legacy_manifest = dict(original_manifest)

    legacy_manifest.pop("manifest_version")
    legacy_manifest.pop("parquet_sha256")
    legacy_manifest.pop("fingerprint_version")

    manifest_path.write_text(
        json.dumps(legacy_manifest, indent=2),
        encoding="utf-8",
    )

    upgraded_manifest = ingest(source_csv, bronze_dir)

    assert upgraded_manifest["manifest_version"] == 2

    assert upgraded_manifest["parquet_sha256"] == (
        bronze.calculate_path_sha256(
            artifact_paths(source_csv, bronze_dir)["parquet"]
        )
    )

    assert (
        upgraded_manifest["fingerprint_version"]
        == bronze.DIRECTORY_FINGERPRINT_VERSION
    )

    assert (
        upgraded_manifest["pipeline_run_id"]
        == original_manifest["pipeline_run_id"]
    )

    # Existing Parquet was validated, not rewritten.
    mock_parquet_writer.assert_called_once()

    persisted_manifest = read_manifest(manifest_path)

    assert persisted_manifest == upgraded_manifest


# ---------------------------------------------------------------------------
# Source and snapshot integrity
# ---------------------------------------------------------------------------


def test_changed_source_is_rejected(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
) -> None:
    ingest(source_csv, bronze_dir)

    source_csv.write_text(
        "anon_id,encounter_id,organism\n"
        "A001,1001,Escherichia coli\n"
        "A002,1002,Klebsiella pneumoniae\n"
        "A003,1003,Enterococcus faecalis\n",
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="manifest checksum does not match source",
    ):
        ingest(source_csv, bronze_dir)

    mock_parquet_writer.assert_called_once()


def test_corrupted_snapshot_is_rejected(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
) -> None:
    ingest(source_csv, bronze_dir)

    snapshot_path = artifact_paths(
        source_csv,
        bronze_dir,
    )["snapshot"]

    snapshot_path.write_text(
        "corrupted snapshot",
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="snapshot differs from the source",
    ):
        ingest(source_csv, bronze_dir)

    mock_parquet_writer.assert_called_once()


# ---------------------------------------------------------------------------
# Parquet integrity
# ---------------------------------------------------------------------------


def test_corrupted_parquet_is_rejected(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
    mock_parquet_counter: Mock,
) -> None:
    ingest(source_csv, bronze_dir)

    parquet_path = artifact_paths(
        source_csv,
        bronze_dir,
    )["parquet"]

    part_file = parquet_path / "part-00000.parquet"

    part_file.write_bytes(b"modified-parquet-data")

    with pytest.raises(
        ValueError,
        match="Parquet fingerprint differs from manifest",
    ):
        ingest(source_csv, bronze_dir)

    mock_parquet_writer.assert_called_once()


def test_existing_parquet_row_count_mismatch_is_rejected(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ingest(source_csv, bronze_dir)

    monkeypatch.setattr(
        bronze,
        "count_parquet_rows",
        Mock(return_value=2),
    )

    with pytest.raises(
        ValueError,
        match="Parquet row count does not match source",
    ):
        ingest(source_csv, bronze_dir)

    mock_parquet_writer.assert_called_once()


# ---------------------------------------------------------------------------
# Incomplete artifact protection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "artifact_to_remove",
    ["snapshot", "parquet", "manifest"],
)
def test_incomplete_artifact_set_is_rejected(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
    artifact_to_remove: str,
) -> None:
    ingest(source_csv, bronze_dir)

    paths = artifact_paths(source_csv, bronze_dir)
    target = paths[artifact_to_remove]

    if target.is_dir():
        shutil.rmtree(target)
    else:
        target.unlink()

    with pytest.raises(
        FileExistsError,
        match="Incomplete Bronze artifact set",
    ):
        ingest(source_csv, bronze_dir)

    mock_parquet_writer.assert_called_once()


def test_existing_manifest_with_failed_status_is_rejected(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
) -> None:
    ingest(source_csv, bronze_dir)

    manifest_path = artifact_paths(
        source_csv,
        bronze_dir,
    )["manifest"]

    manifest = read_manifest(manifest_path)
    manifest["ingestion_status"] = "in_progress"

    manifest_path.write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="does not describe a successful ingestion",
    ):
        ingest(source_csv, bronze_dir)

    mock_parquet_writer.assert_called_once()


def test_corrupted_manifest_is_rejected(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
) -> None:
    ingest(source_csv, bronze_dir)

    manifest_path = artifact_paths(
        source_csv,
        bronze_dir,
    )["manifest"]

    manifest_path.write_text(
        "{invalid-json",
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="manifest is invalid",
    ):
        ingest(source_csv, bronze_dir)

    mock_parquet_writer.assert_called_once()


# ---------------------------------------------------------------------------
# Failure cleanup
# ---------------------------------------------------------------------------


def test_failed_parquet_creation_cleans_new_artifacts(
    source_csv: Path,
    bronze_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def failing_writer(
        snapshot_path: Path,
        parquet_path: Path,
        expected_rows: int,
    ) -> int:
        parquet_path.mkdir(parents=True)
        (parquet_path / "partial.parquet").write_bytes(b"partial")

        raise RuntimeError("Simulated Parquet write failure")

    monkeypatch.setattr(
        bronze,
        "write_bronze_parquet",
        failing_writer,
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated Parquet write failure",
    ):
        ingest(source_csv, bronze_dir)

    paths = artifact_paths(source_csv, bronze_dir)

    assert not paths["snapshot"].exists()
    assert not paths["parquet"].exists()
    assert not paths["manifest"].exists()


def test_failed_manifest_persistence_cleans_new_artifacts(
    source_csv: Path,
    bronze_dir: Path,
    mock_parquet_writer: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        bronze,
        "_write_manifest",
        Mock(side_effect=OSError("Simulated manifest write failure")),
    )

    with pytest.raises(
        OSError,
        match="Simulated manifest write failure",
    ):
        ingest(source_csv, bronze_dir)

    paths = artifact_paths(source_csv, bronze_dir)

    assert not paths["snapshot"].exists()
    assert not paths["parquet"].exists()
    assert not paths["manifest"].exists()

    mock_parquet_writer.assert_called_once()


# ---------------------------------------------------------------------------
# Input validation
# ---------------------------------------------------------------------------


def test_missing_source_file_is_rejected(
    tmp_path: Path,
    bronze_dir: Path,
) -> None:
    missing_source = tmp_path / "missing.csv"

    with pytest.raises(
        FileNotFoundError,
        match="Source CSV not found",
    ):
        ingest(missing_source, bronze_dir)


def test_non_csv_source_is_rejected(
    tmp_path: Path,
    bronze_dir: Path,
) -> None:
    source = tmp_path / "dataset.txt"
    source.write_text("some data", encoding="utf-8")

    with pytest.raises(
        ValueError,
        match="Expected a CSV source",
    ):
        ingest(source, bronze_dir)


def test_symbolic_link_source_is_rejected(
    tmp_path: Path,
    bronze_dir: Path,
) -> None:
    source = tmp_path / "actual.csv"
    source.write_text(
        "id\n1\n",
        encoding="utf-8",
    )

    symlink = tmp_path / "linked.csv"

    try:
        symlink.symlink_to(source)
    except OSError:
        pytest.skip("Symbolic links are unavailable in this environment.")

    with pytest.raises(
        ValueError,
        match="Symbolic links are not supported",
    ):
        ingest(symlink, bronze_dir)
