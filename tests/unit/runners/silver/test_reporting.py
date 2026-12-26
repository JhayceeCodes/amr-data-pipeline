
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from amr_pipeline.runners.silver.publishing import PublicationResult
from amr_pipeline.runners.silver.reporting import (
    build_run_report,
    write_run_report,
)


@pytest.fixture
def report_arguments(tmp_path: Path) -> dict:
    project_root = tmp_path / "project"
    project_root.mkdir()

    return {
        "run_id": "run-001",
        "transformation": "silver_culture_cohort",
        "status": "success",
        "started_at_utc": "2026-12-25T21:10:00+00:00",
        "completed_at_utc": "2026-12-25T21:15:00+00:00",
        "source_path": project_root / "data/bronze/cohort",
        "silver_path": project_root / "data/silver/cohort",
        "quarantine_path": project_root / "data/silver/quarantine/cohort",
        "staging_path": project_root / "data/silver/_staging/run-001",
        "report_path": project_root / "data/silver/runs/run-001.json",
        "project_root": project_root,
        "metrics": {
            "input_rows": 100,
            "output_rows": 95,
            "quarantined_rows": 5,
        },
        "validation": SimpleNamespace(
            persisted_silver_rows=95,
            persisted_quarantine_rows=5,
            passed=True,
        ),
        "publication": PublicationResult(
            silver_published=True,
            quarantine_published=True,
            status="success",
        ),
        "error": None,
    }


def test_build_successful_run_report(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["run_id"] == "run-001"
    assert report["transformation"] == "silver_culture_cohort"
    assert report["status"] == "success"

    assert report["persisted_silver_rows"] == 95
    assert report["persisted_quarantine_rows"] == 5
    assert report["reconciliation_passed"] is True

    assert report["published_outputs"] == {
        "silver": True,
        "quarantine": True,
    }

    assert report["error"] is None


def test_build_report_uses_project_relative_paths(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["source_path"] == "data/bronze/cohort"
    assert report["silver_path"] == "data/silver/cohort"
    assert report["quarantine_path"] == (
        "data/silver/quarantine/cohort"
    )


def test_build_report_without_validation(
    report_arguments: dict,
) -> None:
    report_arguments["validation"] = None
    report_arguments["status"] = "failed"
    report_arguments["publication"] = None

    report = build_run_report(**report_arguments)

    assert report["persisted_silver_rows"] is None
    assert report["persisted_quarantine_rows"] is None
    assert report["reconciliation_passed"] is False

    assert report["published_outputs"] == {
        "silver": False,
        "quarantine": False,
    }


def test_build_report_with_partial_publication(
    report_arguments: dict,
) -> None:
    report_arguments["status"] = "partial"

    report_arguments["publication"] = PublicationResult(
        silver_published=True,
        quarantine_published=False,
        status="partial",
        error="Quarantine publication failed.",
    )

    report = build_run_report(**report_arguments)

    assert report["published_outputs"] == {
        "silver": True,
        "quarantine": False,
    }


@pytest.mark.parametrize(
    "status",
    ["unknown", "running", "skipped"],
)
def test_invalid_report_status_is_rejected(
    report_arguments: dict,
    status: str,
) -> None:
    report_arguments["status"] = status

    with pytest.raises(ValueError, match="status must be"):
        build_run_report(**report_arguments)


def test_write_run_report_creates_json_file(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "runs" / "run-001.json"

    report = {
        "run_id": "run-001",
        "status": "success",
        "metrics": {"input_rows": 100},
    }

    result = write_run_report(report, report_path)

    assert result == report_path
    assert report_path.is_file()

    with report_path.open(encoding="utf-8") as source:
        persisted = json.load(source)

    assert persisted == report


def test_write_run_report_refuses_to_overwrite(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "run-001.json"
    report_path.write_text('{"status": "success"}')

    with pytest.raises(FileExistsError, match="already exists"):
        write_run_report(
            {"status": "failed"},
            report_path,
        )

    with report_path.open(encoding="utf-8") as source:
        persisted = json.load(source)

    assert persisted == {"status": "success"}


def test_write_run_report_rejects_non_json_values(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "run-001.json"

    with pytest.raises(ValueError):
        write_run_report(
            {"invalid": float("nan")},
            report_path,
        )

    assert not report_path.exists()

    assert list(tmp_path.iterdir()) == []
