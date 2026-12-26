"""Tests for Silver transformation idempotency checks."""

import json
from pathlib import Path

import pytest

from amr_pipeline.runners.silver.idempotency import (
    check_silver_idempotency,
)
from amr_pipeline.utils.checksums import calculate_path_sha256


@pytest.fixture
def idempotency_paths(tmp_path: Path) -> dict[str, Path]:
    """Create source, output and report directories."""

    project_root = tmp_path / "project"

    source_path = project_root / "data/bronze/source"
    silver_path = project_root / "data/silver/silver_test"
    quarantine_path = project_root / "data/silver/quarantine/test"
    runs_dir = project_root / "data/silver/runs"

    source_path.mkdir(parents=True)
    silver_path.mkdir(parents=True)
    quarantine_path.mkdir(parents=True)
    runs_dir.mkdir(parents=True)

    (source_path / "part-00000.parquet").write_bytes(b"source-data")
    (silver_path / "part-00000.parquet").write_bytes(b"silver-data")
    (quarantine_path / "part-00000.parquet").write_bytes(
        b"quarantine-data"
    )

    return {
        "project_root": project_root,
        "source_path": source_path,
        "silver_path": silver_path,
        "quarantine_path": quarantine_path,
        "runs_dir": runs_dir,
    }


@pytest.fixture
def current_fingerprints(
    idempotency_paths: dict[str, Path],
) -> dict[str, str]:
    """Calculate fingerprints for the fixture datasets."""

    return {
        "source": calculate_path_sha256(
            idempotency_paths["source_path"]
        ),
        "silver_output": calculate_path_sha256(
            idempotency_paths["silver_path"]
        ),
        "quarantine_output": calculate_path_sha256(
            idempotency_paths["quarantine_path"]
        ),
    }


def write_successful_report(
    paths: dict[str, Path],
    fingerprints: dict[str, str],
    *,
    run_id: str = "run-001",
    transformation: str = "silver_test",
    transformation_version: str = "1.0.0",
    status: str = "success",
    completed_at_utc: str = "2026-12-26T10:00:00+00:00",
) -> Path:
    """Write a representative Silver run report."""

    project_root = paths["project_root"]

    report = {
        "run_id": run_id,
        "transformation": transformation,
        "transformation_version": transformation_version,
        "status": status,
        "completed_at_utc": completed_at_utc,
        "source_path": paths["source_path"].relative_to(
            project_root
        ).as_posix(),
        "silver_path": paths["silver_path"].relative_to(
            project_root
        ).as_posix(),
        "quarantine_path": paths["quarantine_path"].relative_to(
            project_root
        ).as_posix(),
        "fingerprints": fingerprints,
    }

    report_path = paths["runs_dir"] / f"{run_id}.json"
    report_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    return report_path


def run_idempotency_check(
    paths: dict[str, Path],
    *,
    transformation: str = "silver_test",
    transformation_version: str = "1.0.0",
):
    """Run the idempotency check with fixture paths."""

    return check_silver_idempotency(
        transformation=transformation,
        transformation_version=transformation_version,
        source_path=paths["source_path"],
        silver_path=paths["silver_path"],
        quarantine_path=paths["quarantine_path"],
        runs_dir=paths["runs_dir"],
        project_root=paths["project_root"],
    )


def test_matching_successful_run_is_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    report_path = write_successful_report(
        idempotency_paths,
        current_fingerprints,
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is True
    assert result.reason == (
        "Source, transformation version and outputs match."
    )
    assert result.reused_from_run_id == "run-001"
    assert result.fingerprints == current_fingerprints
    assert result.matched_report_path == report_path


def test_no_previous_report_is_not_reusable(
    idempotency_paths: dict[str, Path],
) -> None:
    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert result.reused_from_run_id is None
    assert "No previous successful run report" in result.reason


def test_failed_run_report_is_ignored(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
        status="failed",
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "No previous successful run report" in result.reason


def test_report_for_another_transformation_is_ignored(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
        transformation="silver_other",
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False


def test_transformation_version_mismatch_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
        transformation_version="1.0.0",
    )

    result = run_idempotency_check(
        idempotency_paths,
        transformation_version="2.0.0",
    )

    assert result.reusable is False
    assert "transformation version differs" in result.reason


def test_source_fingerprint_mismatch_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    changed_fingerprints = {
        **current_fingerprints,
        "source": "a" * 64,
    }

    write_successful_report(
        idempotency_paths,
        changed_fingerprints,
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "fingerprints differ" in result.reason


def test_silver_output_fingerprint_mismatch_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    changed_fingerprints = {
        **current_fingerprints,
        "silver_output": "b" * 64,
    }

    write_successful_report(
        idempotency_paths,
        changed_fingerprints,
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "fingerprints differ" in result.reason


def test_quarantine_fingerprint_mismatch_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    changed_fingerprints = {
        **current_fingerprints,
        "quarantine_output": "c" * 64,
    }

    write_successful_report(
        idempotency_paths,
        changed_fingerprints,
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "fingerprints differ" in result.reason


def test_modified_source_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
    )

    with (
        idempotency_paths["source_path"] / "part-00000.parquet"
    ).open("ab") as source:
        source.write(b"-modified")

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "fingerprints differ" in result.reason


def test_modified_silver_output_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
    )

    with (
        idempotency_paths["silver_path"] / "part-00000.parquet"
    ).open("ab") as output:
        output.write(b"-modified")

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "fingerprints differ" in result.reason


def test_missing_silver_output_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
    )

    import shutil

    shutil.rmtree(idempotency_paths["silver_path"])

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "Silver output does not exist" in result.reason


def test_missing_quarantine_output_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
    )

    import shutil

    shutil.rmtree(idempotency_paths["quarantine_path"])

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "Quarantine output does not exist" in result.reason


def test_missing_source_is_not_reusable(
    idempotency_paths: dict[str, Path],
) -> None:
    import shutil

    shutil.rmtree(idempotency_paths["source_path"])

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "Source path does not exist" in result.reason


def test_symbolic_link_source_is_not_reusable(
    idempotency_paths: dict[str, Path],
) -> None:
    original_source = idempotency_paths["source_path"]
    link_path = idempotency_paths["project_root"] / "source-link"

    link_path.symlink_to(original_source, target_is_directory=True)

    idempotency_paths["source_path"] = link_path

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "symbolic link" in result.reason


def test_invalid_report_json_is_ignored(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    invalid_report = idempotency_paths["runs_dir"] / "invalid.json"
    invalid_report.write_text("{invalid json", encoding="utf-8")

    write_successful_report(
        idempotency_paths,
        current_fingerprints,
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is True
    assert result.reused_from_run_id == "run-001"


def test_report_with_invalid_fingerprints_is_not_reusable(
    idempotency_paths: dict[str, Path],
) -> None:
    write_successful_report(
        idempotency_paths,
        {
            "source": "invalid",
            "silver_output": "b" * 64,
            "quarantine_output": "c" * 64,
        },
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "missing or invalid fingerprints" in result.reason


def test_report_with_missing_run_id_is_not_reusable(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    report_path = write_successful_report(
        idempotency_paths,
        current_fingerprints,
    )

    report = json.loads(report_path.read_text(encoding="utf-8"))
    report["run_id"] = None
    report_path.write_text(json.dumps(report), encoding="utf-8")

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is False
    assert "missing run_id" in result.reason


def test_latest_matching_successful_report_is_selected(
    idempotency_paths: dict[str, Path],
    current_fingerprints: dict[str, str],
) -> None:
    write_successful_report(
        idempotency_paths,
        current_fingerprints,
        run_id="run-old",
        completed_at_utc="2026-12-25T10:00:00+00:00",
    )

    latest_report = write_successful_report(
        idempotency_paths,
        current_fingerprints,
        run_id="run-new",
        completed_at_utc="2026-12-26T10:00:00+00:00",
    )

    result = run_idempotency_check(idempotency_paths)

    assert result.reusable is True
    assert result.reused_from_run_id == "run-new"
    assert result.matched_report_path == latest_report


@pytest.mark.parametrize(
    ("transformation", "version"),
    [
        ("", "1.0.0"),
        (" ", "1.0.0"),
        ("silver_test", ""),
        ("silver_test", " "),
    ],
)
def test_invalid_transformation_arguments_are_rejected(
    idempotency_paths: dict[str, Path],
    transformation: str,
    version: str,
) -> None:
    with pytest.raises(ValueError):
        run_idempotency_check(
            idempotency_paths,
            transformation=transformation,
            transformation_version=version,
        )