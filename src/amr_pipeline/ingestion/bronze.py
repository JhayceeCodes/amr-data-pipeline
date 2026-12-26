
"""Bronze ingestion for source CSV snapshots."""

import csv
import json
import logging
import shutil
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql.types import StringType, StructField, StructType

from amr_pipeline.config import PROJECT_ROOT
from amr_pipeline.spark import create_spark_session
from amr_pipeline.utils.checksums import (
    calculate_path_sha256,
    calculate_sha256,
)

logger = logging.getLogger(__name__)

MANIFEST_VERSION = 2
DIRECTORY_FINGERPRINT_VERSION = "amr-directory-sha256-v1"


def count_csv_rows(path: Path) -> int:
    """Count CSV data rows, excluding the header."""
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        next(reader, None)
        return sum(1 for _ in reader)


def relative_or_absolute_path(path: Path) -> str:
    """Return a project-relative path when possible."""
    try:
        return path.relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return str(path)


def count_parquet_rows(parquet_path: Path) -> int:
    """Count rows in an existing Parquet dataset."""
    spark = create_spark_session("AMR-Bronze-Validation")

    try:
        return spark.read.parquet(str(parquet_path)).count()
    finally:
        spark.stop()


def write_bronze_parquet(
    snapshot_path: Path,
    parquet_path: Path,
    expected_rows: int,
) -> int:
    """Write a string-typed Parquet representation of a CSV snapshot."""
    with snapshot_path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        columns = next(reader, None)

    if not columns:
        raise ValueError(f"CSV has no header: {snapshot_path}")

    if len(columns) != len(set(columns)):
        raise ValueError("CSV contains duplicate column names.")

    schema = StructType(
        [StructField(column, StringType(), nullable=True) for column in columns]
    )

    spark = create_spark_session("AMR-Bronze-Ingestion")

    try:
        dataframe = (
            spark.read.option("header", True)
            .option("inferSchema", False)
            .option("mode", "FAILFAST")
            .schema(schema)
            .csv(str(snapshot_path))
        )

        actual_rows = dataframe.count()

        if actual_rows != expected_rows:
            raise ValueError(
                "CSV row count differs between Python and Spark: "
                f"{expected_rows} != {actual_rows}"
            )

        dataframe.write.mode("errorifexists").parquet(str(parquet_path))

        parquet_rows = spark.read.parquet(str(parquet_path)).count()

        if parquet_rows != expected_rows:
            raise OSError(
                "Bronze Parquet row count mismatch: "
                f"expected {expected_rows}, got {parquet_rows}"
            )

        return parquet_rows
    finally:
        spark.stop()


def _write_manifest(
    manifest_path: Path,
    manifest: dict[str, Any],
) -> None:
    """Atomically persist a Bronze manifest."""
    temporary_manifest = manifest_path.with_name(
        f".{manifest_path.name}.tmp"
    )

    try:
        with temporary_manifest.open("w", encoding="utf-8") as output:
            json.dump(manifest, output, indent=2)
            output.write("\n")

        temporary_manifest.replace(manifest_path)
    finally:
        temporary_manifest.unlink(missing_ok=True)


def _read_manifest(manifest_path: Path) -> dict[str, Any]:
    """Read and validate the basic structure of an existing manifest."""
    try:
        with manifest_path.open(encoding="utf-8") as source:
            manifest = json.load(source)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(
            f"Existing Bronze manifest is invalid: {manifest_path}"
        ) from exc

    if not isinstance(manifest, dict):
        raise ValueError("Bronze manifest must contain a JSON object.")

    return manifest


def _validate_existing_artifacts(
    *,
    source_path: Path,
    snapshot_path: Path,
    parquet_path: Path,
    manifest_path: Path,
    source_checksum: str,
    source_size_bytes: int,
    source_row_count: int,
) -> dict[str, Any]:
    """Validate existing Bronze artifacts before reusing them."""
    manifest = _read_manifest(manifest_path)

    manifest_version = manifest.get("manifest_version", 1)

    if manifest_version not in (1, MANIFEST_VERSION):
        raise ValueError(
            f"Unsupported Bronze manifest version: {manifest_version}"
        )

    if manifest.get("ingestion_status") != "success":
        raise ValueError(
            "Existing Bronze manifest does not describe a successful ingestion."
        )

    if manifest.get("source_filename") != source_path.name:
        raise ValueError("Manifest source filename does not match.")

    if manifest.get("source_sha256") != source_checksum:
        raise ValueError("Existing manifest checksum does not match source.")

    if manifest.get("source_size_bytes") != source_size_bytes:
        raise ValueError("Manifest source size does not match source.")

    if manifest.get("source_row_count") != source_row_count:
        raise ValueError("Manifest source row count does not match source.")

    snapshot_checksum = calculate_sha256(snapshot_path)

    if snapshot_checksum != source_checksum:
        raise ValueError(
            "Existing Bronze snapshot differs from the source."
        )

    if manifest.get("snapshot_sha256") != snapshot_checksum:
        raise ValueError("Manifest snapshot checksum does not match snapshot.")

    if manifest.get("snapshot_row_count") != source_row_count:
        raise ValueError("Manifest snapshot row count does not match source.")

    if count_csv_rows(snapshot_path) != source_row_count:
        raise ValueError("Existing snapshot row count differs from source.")

    expected_snapshot_path = relative_or_absolute_path(snapshot_path)

    if manifest.get("snapshot_path") != expected_snapshot_path:
        raise ValueError("Manifest snapshot path does not match expected path.")

    expected_parquet_path = relative_or_absolute_path(parquet_path)

    if manifest.get("parquet_path") != expected_parquet_path:
        raise ValueError("Manifest Parquet path does not match expected path.")

    parquet_rows = count_parquet_rows(parquet_path)

    if parquet_rows != source_row_count:
        raise ValueError(
            "Existing Parquet row count does not match source: "
            f"{parquet_rows} != {source_row_count}"
        )

    parquet_checksum = calculate_path_sha256(parquet_path)

    if manifest_version == MANIFEST_VERSION:
        if manifest.get("parquet_sha256") != parquet_checksum:
            raise ValueError(
                "Existing Bronze Parquet fingerprint differs from manifest."
            )

        if (
            manifest.get("fingerprint_version")
            != DIRECTORY_FINGERPRINT_VERSION
        ):
            raise ValueError(
                "Unsupported Parquet fingerprint version in manifest."
            )

        return manifest

    # Upgrade a valid legacy manifest after verifying its existing artifacts.
    manifest.update(
        {
            "manifest_version": MANIFEST_VERSION,
            "parquet_sha256": parquet_checksum,
            "fingerprint_version": DIRECTORY_FINGERPRINT_VERSION,
            "parquet_path": expected_parquet_path,
            "parquet_row_count": parquet_rows,
            "ingestion_status": "success",
        }
    )

    _write_manifest(manifest_path, manifest)

    logger.info(
        "Upgraded legacy Bronze manifest: %s",
        manifest_path.name,
    )

    return manifest


def ingest_csv_to_bronze(
    source_path: Path,
    bronze_dir: Path | None = None,
) -> dict[str, Any]:
    """Preserve a CSV snapshot and create a Bronze Parquet representation.

    Existing artifacts are reused only when their manifest, source snapshot,
    Parquet row count and Parquet fingerprint are consistent.

    Incomplete artifact sets and mismatches are rejected rather than
    overwritten.
    """
    source_path = Path(source_path)

    if source_path.is_symlink():
        raise ValueError(
            f"Symbolic links are not supported: {source_path}"
        )

    source_path = source_path.resolve()

    if not source_path.is_file():
        raise FileNotFoundError(f"Source CSV not found: {source_path}")

    if source_path.suffix.lower() != ".csv":
        raise ValueError(f"Expected a CSV source, got: {source_path.name}")

    bronze_dir = (
        bronze_dir or PROJECT_ROOT / "data" / "bronze"
    ).resolve()

    raw_dir = bronze_dir / "raw"
    parquet_root = bronze_dir / "parquet"
    manifests_dir = bronze_dir / "manifests"

    raw_dir.mkdir(parents=True, exist_ok=True)
    parquet_root.mkdir(parents=True, exist_ok=True)
    manifests_dir.mkdir(parents=True, exist_ok=True)

    snapshot_path = raw_dir / source_path.name
    parquet_path = parquet_root / source_path.stem
    manifest_path = manifests_dir / f"{source_path.stem}.manifest.json"

    source_checksum = calculate_sha256(source_path)
    source_row_count = count_csv_rows(source_path)
    source_size_bytes = source_path.stat().st_size

    artifact_exists = {
        "snapshot": snapshot_path.exists(),
        "parquet": parquet_path.exists(),
        "manifest": manifest_path.exists(),
    }

    if any(artifact_exists.values()):
        if not all(artifact_exists.values()):
            existing = [
                name
                for name, exists in artifact_exists.items()
                if exists
            ]

            missing = [
                name
                for name, exists in artifact_exists.items()
                if not exists
            ]

            raise FileExistsError(
                "Incomplete Bronze artifact set. "
                f"Existing: {existing}; missing: {missing}. "
                "Inspect the artifacts before retrying."
            )

        manifest = _validate_existing_artifacts(
            source_path=source_path,
            snapshot_path=snapshot_path,
            parquet_path=parquet_path,
            manifest_path=manifest_path,
            source_checksum=source_checksum,
            source_size_bytes=source_size_bytes,
            source_row_count=source_row_count,
        )

        logger.info(
            "Existing Bronze dataset verified and reused: %s",
            source_path.name,
        )

        return manifest

    snapshot_created = False
    parquet_created = False

    try:
        shutil.copy2(source_path, snapshot_path)
        snapshot_created = True

        snapshot_checksum = calculate_sha256(snapshot_path)

        if snapshot_checksum != source_checksum:
            raise OSError(
                "Bronze snapshot checksum does not match source."
            )

        snapshot_row_count = count_csv_rows(snapshot_path)

        if snapshot_row_count != source_row_count:
            raise ValueError(
                "Bronze snapshot row count differs from source."
            )

        parquet_created = True

        parquet_rows = write_bronze_parquet(
            snapshot_path,
            parquet_path,
            source_row_count,
        )

        if parquet_rows != source_row_count:
            raise ValueError(
                "Bronze Parquet row count does not match source: "
                f"{parquet_rows} != {source_row_count}"
            )

        parquet_checksum = calculate_path_sha256(parquet_path)

        manifest: dict[str, Any] = {
            "manifest_version": MANIFEST_VERSION,
            "source_filename": source_path.name,
            "source_path": relative_or_absolute_path(source_path),
            "snapshot_filename": snapshot_path.name,
            "snapshot_path": relative_or_absolute_path(snapshot_path),
            "parquet_path": relative_or_absolute_path(parquet_path),
            "ingestion_timestamp_utc": datetime.now(UTC).isoformat(),
            "pipeline_run_id": str(uuid.uuid4()),
            "fingerprint_version": DIRECTORY_FINGERPRINT_VERSION,
            "source_sha256": source_checksum,
            "snapshot_sha256": snapshot_checksum,
            "parquet_sha256": parquet_checksum,
            "source_size_bytes": source_size_bytes,
            "source_row_count": source_row_count,
            "snapshot_row_count": snapshot_row_count,
            "parquet_row_count": parquet_rows,
            "ingestion_status": "success",
        }

        _write_manifest(manifest_path, manifest)

    except Exception:
        if parquet_created:
            shutil.rmtree(parquet_path, ignore_errors=True)

        if snapshot_created:
            snapshot_path.unlink(missing_ok=True)

        raise

    logger.info(
        "Bronze ingestion complete: source=%s rows=%d parquet_rows=%d",
        source_path.name,
        source_row_count,
        parquet_rows,
    )

    return manifest
