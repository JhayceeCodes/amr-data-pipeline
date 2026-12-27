import json

from pathlib import Path

import pytest

from amr_pipeline.runners.gold.publishing import PublicationResult
from amr_pipeline.runners.gold.reporting import (
    build_run_report,
    write_run_report,
)
from amr_pipeline.runners.gold.validation import ValidationResult


@pytest.fixture
def report_arguments(tmp_path: Path) -> dict:
    project_root = tmp_path

    return {
        "run_id": "run-001",
        "transformation": "gold_test",
        "transformation_version": "1.0.0",
        "status": "success",
        "started_at_utc": "2026-12-27T10:00:00+00:00",
        "completed_at_utc": "2026-12-27T10:05:00+00:00",
        "source_paths": {
            "cohort": project_root / "data/silver/cohort",
            "procedure": project_root / "data/silver/procedure",
        },
        "gold_path": project_root / "data/gold/gold_test",
        "staging_path": project_root / "data/gold/_staging/run-001",
        "report_path": project_root / "data/gold/runs/run-001.json",
        "project_root": project_root,
        "metrics": {
            "output_rows": 100,
            "reconciliation_passed": True,
        },
        "validation": ValidationResult(
            expected_output_rows=100,
            persisted_output_rows=100,
            persisted_counts_match=True,
            transformation_reconciliation_passed=True,
        ),
        "publication": PublicationResult(
            gold_published=True,
            status="success",
        ),
        "fingerprints": {
            "sources": {
                "cohort": "a" * 64,
                "procedure": "b" * 64,
            },
            "gold_output": "c" * 64,
        },
    }


def test_build_run_report_successfully(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["run_id"] == "run-001"
    assert report["transformation"] == "gold_test"
    assert report["status"] == "success"

    assert report["source_paths"] == {
        "cohort": "data/silver/cohort",
        "procedure": "data/silver/procedure",
    }

    assert report["gold_path"] == "data/gold/gold_test"
    assert report["persisted_gold_rows"] == 100
    assert report["validation_passed"] is True
    assert report["published_outputs"] == {"gold": True}


def test_build_run_report_preserves_fingerprints(
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)

    assert report["fingerprints"]["sources"]["cohort"] == "a" * 64
    assert report["fingerprints"]["sources"]["procedure"] == "b" * 64
    assert report["fingerprints"]["gold_output"] == "c" * 64


@pytest.mark.parametrize(
    "status",
    ["success", "skipped", "partial", "failed"],
)
def test_build_run_report_accepts_valid_statuses(
    report_arguments: dict,
    status: str,
) -> None:
    report_arguments["status"] = status

    if status == "skipped":
        report_arguments["reused_from_run_id"] = "previous-run"

    report = build_run_report(**report_arguments)

    assert report["status"] == status


def test_build_run_report_requires_reused_run_for_skipped_status(
    report_arguments: dict,
) -> None:
    report_arguments["status"] = "skipped"

    with pytest.raises(ValueError, match="successful run"):
        build_run_report(**report_arguments)


def test_build_run_report_rejects_reused_run_for_success(
    report_arguments: dict,
) -> None:
    report_arguments["reused_from_run_id"] = "previous-run"

    with pytest.raises(ValueError, match="only valid for skipped"):
        build_run_report(**report_arguments)


def test_build_run_report_rejects_invalid_status(
    report_arguments: dict,
) -> None:
    report_arguments["status"] = "unknown"

    with pytest.raises(ValueError, match="status"):
        build_run_report(**report_arguments)


def test_build_run_report_rejects_invalid_fingerprint(
    report_arguments: dict,
) -> None:
    report_arguments["fingerprints"]["gold_output"] = "invalid"

    with pytest.raises(ValueError, match="Gold output"):
        build_run_report(**report_arguments)


def test_build_run_report_requires_fingerprints_for_success(
    report_arguments: dict,
) -> None:
    report_arguments["fingerprints"] = None

    with pytest.raises(ValueError, match="Fingerprints are required"):
        build_run_report(**report_arguments)


def test_build_run_report_allows_missing_fingerprints_for_failed_run(
    report_arguments: dict,
) -> None:
    report_arguments["status"] = "failed"
    report_arguments["fingerprints"] = None
    report_arguments["validation"] = None
    report_arguments["publication"] = None

    report = build_run_report(**report_arguments)

    assert report["fingerprints"] == {}
    assert report["persisted_gold_rows"] is None
    assert report["validation_passed"] is None
    assert report["published_outputs"] == {"gold": False}


def test_build_run_report_marks_skipped_output_as_published(
    report_arguments: dict,
) -> None:
    report_arguments["status"] = "skipped"
    report_arguments["reused_from_run_id"] = "previous-run"

    report = build_run_report(**report_arguments)

    assert report["published_outputs"] == {"gold": True}


def test_write_run_report_persists_json_atomically(
    tmp_path: Path,
    report_arguments: dict,
) -> None:
    report = build_run_report(**report_arguments)
    report_path = tmp_path / "runs" / "run-001.json"

    write_run_report(
        report=report,
        report_path=report_path,
    )

    assert report_path.is_file()

    with report_path.open(encoding="utf-8") as source:
        persisted = json.load(source)

    assert persisted == report

    assert not report_path.with_name(
        f".{report_path.name}.tmp"
    ).exists()


def test_write_run_report_rejects_non_mapping(
    tmp_path: Path,
) -> None:
    with pytest.raises(TypeError, match="mapping"):
        write_run_report(
            report=None,
            report_path=tmp_path / "report.json",
        )