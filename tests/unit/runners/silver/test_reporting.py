"""Tests for Silver run-report creation and persistence."""

import json
from pathlib import Path

import pytest

from amr_pipeline.runners.silver.publishing import PublicationResult
from amr_pipeline.runners.silver.reporting import (
    FINGERPRINT_KEYS,
    build_run_report,
    write_run_report,
)
from amr_pipeline.runners.silver.validation import ValidationResult


@pytest.fixture
def report_paths(tmp_path: Path) -> dict[str, Path]:
    """Provide paths used to construct a Silver run report."""

    project_root = tmp_path / "project"

    return {
        "project_root": project_root,
        "source_path": project_root / "data/bronze/source",
        "silver_path": project_root / "data/silver/silver_test",
        "quarantine_path": project_root / "data/silver/quarantine/test",
        "staging_path": project_root / "data/silver/_staging/run-001",
        "report_path": project_root / "data/silver/runs/run-001.json",
    }


@pytest.fixture
def validation() -> ValidationResult:
    """Return a successful persisted-output validation result."""

    return ValidationResult(
        input_rows=100,
        output_rows=90,
        quarantined_rows=10,
        duplicate_rows_removed=0,
        persisted_silver_rows=90,
        persisted_quarantine_rows=10,
        persisted_counts_match=True,
        reconciliation_passed=True,
    )


@pytest.fixture
def publication() -> PublicationResult:
    """Return a successful publication result."""

    return PublicationResult(
        silver_published=True,
        quarantine_published=True,
        status="success",
    )


@pytest.fixture
def fingerprints() -> dict[str, str]:
    """Return representative SHA-256 fingerprints."""

    return {
        "source": "a" * 64,
        "silver_output": "b" * 64,
        "quarantine_output": "c" * 64,
    }


@pytest.fixture
def report_arguments(
    report_paths: dict[str, Path],
    validation: ValidationResult,
    publication: PublicationResult,
) -> dict:
    """Return the common arguments required to build a report."""

    return {
        "run_id": "run-001",
        "transformation": "silver_test",
        "status": "success",
        "started_at_utc": "2026-12-26T10:00:00+00:00",
        "completed_at_utc": "2026-12-26T10:05:00+00:00",
        **report_paths,
        "metrics": {
            "input_rows": 100,
            "output_rows": 90,
            "quarantined_rows": 10,
        },
        "validation": validation,
        "publication": publication,
    }


def test_build_successful_run_report(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["run_id"] == "run-001"
    assert report["transformation"] == "silver_test"
    assert report["status"] == "success"
    assert report["reconciliation_passed"] is True
    assert report["published_outputs"] == {
        "silver": True,
        "quarantine": True,
    }
    assert report["persisted_silver_rows"] == 90
    assert report["persisted_quarantine_rows"] == 10
    assert report["error"] is None


def test_report_paths_are_project_relative(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["source_path"] == "data/bronze/source"
    assert report["silver_path"] == "data/silver/silver_test"
    assert report["quarantine_path"] == "data/silver/quarantine/test"
    assert report["staging_path"] == "data/silver/_staging/run-001"
    assert report["report_path"] == "data/silver/runs/run-001.json"


def test_paths_outside_project_root_remain_absolute(
    report_arguments: dict,
    tmp_path: Path,
) -> None:
    external_path = tmp_path / "external" / "source"

    report_arguments["source_path"] = external_path

    report = build_run_report(**report_arguments)

    assert report["source_path"] == external_path.resolve().as_posix()


def test_report_includes_transformation_version(
    report_arguments: dict,
) -> None:
    report_arguments["transformation_version"] = "1.0.0"

    report = build_run_report(**report_arguments)

    assert report["transformation_version"] == "1.0.0"


def test_report_includes_fingerprints(
    report_arguments: dict,
    fingerprints: dict[str, str],
) -> None:
    report_arguments["fingerprints"] = fingerprints

    report = build_run_report(**report_arguments)

    assert report["fingerprints"] == fingerprints


def test_report_defaults_to_empty_fingerprints(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["fingerprints"] == {}


def test_report_defaults_to_no_reused_run(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["reused_from_run_id"] is None


@pytest.mark.parametrize(
    "status",
    ["failed", "partial"],
)
def test_failed_and_partial_reports_are_supported(
    report_arguments: dict,
    status: str,
) -> None:
    report_arguments["status"] = status
    report_arguments["error"] = "Example failure"

    report = build_run_report(**report_arguments)

    assert report["status"] == status
    assert report["error"] == "Example failure"


def test_skipped_report_references_previous_successful_run(
    report_arguments: dict,
    fingerprints: dict[str, str],
) -> None:
    report_arguments.update(
        {
            "run_id": "run-002",
            "status": "skipped",
            "transformation_version": "1.0.0",
            "fingerprints": fingerprints,
            "reused_from_run_id": "run-001",
            "validation": None,
            "publication": None,
        }
    )

    report = build_run_report(**report_arguments)

    assert report["status"] == "skipped"
    assert report["reused_from_run_id"] == "run-001"
    assert report["fingerprints"] == fingerprints
    assert report["published_outputs"] == {
        "silver": True,
        "quarantine": True,
    }
    assert report["persisted_silver_rows"] is None
    assert report["persisted_quarantine_rows"] is None
    assert report["reconciliation_passed"] is False


def test_skipped_report_requires_previous_run_id(
    report_arguments: dict,
    fingerprints: dict[str, str],
) -> None:
    report_arguments.update(
        {
            "status": "skipped",
            "fingerprints": fingerprints,
        }
    )

    with pytest.raises(ValueError, match="must reference"):
        build_run_report(**report_arguments)


def test_skipped_report_requires_all_fingerprints(
    report_arguments: dict,
) -> None:
    report_arguments.update(
        {
            "status": "skipped",
            "reused_from_run_id": "run-001",
            "fingerprints": {
                "source": "a" * 64,
                "silver_output": "b" * 64,
            },
        }
    )

    with pytest.raises(ValueError, match="requires all"):
        build_run_report(**report_arguments)


def test_skipped_report_rejects_null_fingerprints(
    report_arguments: dict,
    fingerprints: dict[str, str],
) -> None:
    fingerprints["quarantine_output"] = None

    report_arguments.update(
        {
            "status": "skipped",
            "reused_from_run_id": "run-001",
            "fingerprints": fingerprints,
        }
    )

    with pytest.raises(ValueError, match="cannot contain null"):
        build_run_report(**report_arguments)


def test_non_skipped_report_rejects_reused_run_id(
    report_arguments: dict,
) -> None:
    report_arguments["reused_from_run_id"] = "run-previous"

    with pytest.raises(ValueError, match="only valid for skipped"):
        build_run_report(**report_arguments)


def test_invalid_status_is_rejected(
    report_arguments: dict,
) -> None:
    report_arguments["status"] = "running"

    with pytest.raises(ValueError, match="status must be one of"):
        build_run_report(**report_arguments)


def test_invalid_transformation_version_is_rejected(
    report_arguments: dict,
) -> None:
    report_arguments["transformation_version"] = " "

    with pytest.raises(ValueError, match="transformation_version"):
        build_run_report(**report_arguments)


def test_unknown_fingerprint_key_is_rejected(
    report_arguments: dict,
) -> None:
    report_arguments["fingerprints"] = {
        "source": "a" * 64,
        "unexpected": "b" * 64,
    }

    with pytest.raises(ValueError, match="Unsupported fingerprint"):
        build_run_report(**report_arguments)


@pytest.mark.parametrize(
    "fingerprint",
    ["", "   ", 123],
)
def test_invalid_fingerprint_value_is_rejected(
    report_arguments: dict,
    fingerprint: object,
) -> None:
    report_arguments["fingerprints"] = {
        "source": fingerprint,
    }

    with pytest.raises(ValueError, match="non-empty string or None"):
        build_run_report(**report_arguments)


def test_fingerprint_keys_are_limited_to_expected_values() -> None:
    assert FINGERPRINT_KEYS == {
        "source",
        "silver_output",
        "quarantine_output",
    }


def test_write_run_report_persists_json(
    report_arguments: dict,
    tmp_path: Path,
    fingerprints: dict[str, str],
) -> None:
    report_arguments["fingerprints"] = fingerprints

    report = build_run_report(**report_arguments)
    report_path = tmp_path / "runs" / "run-001.json"

    result = write_run_report(report, report_path)

    assert result == report_path
    assert report_path.is_file()

    persisted_report = json.loads(report_path.read_text(encoding="utf-8"))

    assert persisted_report == report
    assert persisted_report["fingerprints"] == fingerprints


def test_write_run_report_creates_parent_directories(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "nested" / "runs" / "run-001.json"

    result = write_run_report(
        {"run_id": "run-001", "status": "success"},
        report_path,
    )

    assert result == report_path
    assert report_path.is_file()


def test_write_run_report_refuses_to_overwrite_existing_report(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "run-001.json"
    report_path.write_text('{"original": true}\n', encoding="utf-8")

    with pytest.raises(FileExistsError, match="already exists"):
        write_run_report(
            {"run_id": "run-001", "status": "success"},
            report_path,
        )

    assert json.loads(report_path.read_text(encoding="utf-8")) == {
        "original": True
    }


def test_write_run_report_removes_temporary_file_after_failure(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "run-001.json"

    with pytest.raises(ValueError, match="Out of range float"):
        write_run_report(
            {
                "run_id": "run-001",
                "invalid_number": float("nan"),
            },
            report_path,
        )

    assert not report_path.exists()
    assert list(tmp_path.iterdir()) == []


def test_write_run_report_returns_path(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "run-001.json"

    result = write_run_report(
        {"run_id": "run-001"},
        report_path,
    )

    assert isinstance(result, Path)
    assert result == report_path