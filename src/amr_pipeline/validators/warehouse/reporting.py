
"""Build and persist warehouse validation reports."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


def build_validation_report(
    schema_results: list[dict[str, Any]],
    completeness_results: list[dict[str, Any]],
    integrity_results: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build a consolidated warehouse validation report."""

    integrity_results = integrity_results or []

    results = (
        schema_results
        + completeness_results
        + integrity_results
    )

    passed = sum(
        result["status"] == "passed"
        for result in results
    )

    failed = sum(
        result["status"] == "failed"
        for result in results
    )

    skipped = sum(
        result["status"] == "skipped"
        for result in results
    )

    return {
        "validation_run_at_utc": datetime.now(UTC).isoformat(),
        "validation_scope": [
            "structural",
            "completeness",
            "integrity",
        ],
        "status": "failed" if failed else "passed",
        "summary": {
            "total_checks": len(results),
            "passed": passed,
            "failed": failed,
            "skipped": skipped,
        },
        "results": {
            "structural": schema_results,
            "completeness": completeness_results,
            "integrity": integrity_results,
        },
    }


def write_validation_report(
    report: dict[str, Any],
    output_dir: Path,
) -> Path:
    """Persist a validation report atomically."""

    output_dir.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now(UTC).strftime(
        "%Y%m%dT%H%M%SZ"
    )

    report_path = output_dir / (
        f"warehouse_validation_{timestamp}.json"
    )

    temporary_path = report_path.with_suffix(".tmp")

    try:
        temporary_path.write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        temporary_path.replace(report_path)

    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    return report_path
