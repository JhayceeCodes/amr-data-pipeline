"""Run-report creation and persistence for Silver transformations."""

from __future__ import annotations

import json
import logging
import os
import uuid

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Mapping

from amr_pipeline.runners.silver.publishing import PublicationResult
from amr_pipeline.runners.silver.validation import ValidationResult


logger = logging.getLogger(__name__)

VALID_STATUSES = {"success", "failed", "partial", "skipped"}

FINGERPRINT_KEYS = {
    "source",
    "silver_output",
    "quarantine_output",
}


def _relative_path(path: Path, project_root: Path) -> str:
    """Return a project-relative POSIX path when possible."""

    path = Path(path)
    project_root = Path(project_root)

    try:
        return path.resolve().relative_to(project_root.resolve()).as_posix()
    except ValueError:
        # Preserve an absolute path when the location is outside the project.
        return path.resolve().as_posix()


def _normalize_fingerprints(
    fingerprints: Mapping[str, str | None] | None,
) -> dict[str, str | None]:
    """Validate and normalize the fingerprint metadata."""

    if fingerprints is None:
        return {}

    if not isinstance(fingerprints, Mapping):
        raise TypeError("fingerprints must be a mapping.")

    unknown_keys = set(fingerprints) - FINGERPRINT_KEYS

    if unknown_keys:
        raise ValueError(
            "Unsupported fingerprint key(s): "
            f"{', '.join(sorted(unknown_keys))}"
        )

    normalized: dict[str, str | None] = {}

    for key, value in fingerprints.items():
        if value is not None and (
            not isinstance(value, str) or not value.strip()
        ):
            raise ValueError(
                f"Fingerprint '{key}' must be a non-empty string or None."
            )

        normalized[key] = value

    return normalized


def build_run_report(
    *,
    run_id: str,
    transformation: str,
    status: str,
    started_at_utc: str,
    completed_at_utc: str,
    source_path: Path,
    silver_path: Path,
    quarantine_path: Path,
    staging_path: Path,
    report_path: Path,
    project_root: Path,
    metrics: Mapping[str, Any],
    validation: ValidationResult | None,
    publication: PublicationResult | None,
    transformation_version: str | None = None,
    fingerprints: Mapping[str, str | None] | None = None,
    reused_from_run_id: str | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Build a JSON-serializable Silver run report.

    A skipped run represents reuse of previously published outputs whose
    fingerprints have already been verified by the idempotency layer.

    Fingerprints are optional for failed runs that did not reach the
    corresponding processing stage.
    """

    if status not in VALID_STATUSES:
        raise ValueError(
            "status must be one of: "
            + ", ".join(sorted(VALID_STATUSES))
        )

    if not isinstance(metrics, Mapping):
        raise TypeError("metrics must be a mapping.")

    if transformation_version is not None and (
        not isinstance(transformation_version, str)
        or not transformation_version.strip()
    ):
        raise ValueError(
            "transformation_version must be a non-empty string or None."
        )

    if reused_from_run_id is not None and (
        not isinstance(reused_from_run_id, str)
        or not reused_from_run_id.strip()
    ):
        raise ValueError(
            "reused_from_run_id must be a non-empty string or None."
        )

    if status == "skipped" and not reused_from_run_id:
        raise ValueError(
            "A skipped run must reference the successful run "
            "whose outputs are being reused."
        )

    if status != "skipped" and reused_from_run_id is not None:
        raise ValueError(
            "reused_from_run_id is only valid for skipped runs."
        )

    normalized_fingerprints = _normalize_fingerprints(fingerprints)

    if status == "skipped":
        required_fingerprints = FINGERPRINT_KEYS
        missing_fingerprints = (
            required_fingerprints - normalized_fingerprints.keys()
        )

        if missing_fingerprints:
            raise ValueError(
                "A skipped run requires all output and source fingerprints. "
                "Missing: "
                f"{', '.join(sorted(missing_fingerprints))}"
            )

        if any(
            normalized_fingerprints[key] is None
            for key in required_fingerprints
        ):
            raise ValueError(
                "A skipped run cannot contain null fingerprints."
            )

    if validation is None:
        persisted_silver_rows = None
        persisted_quarantine_rows = None
        reconciliation_passed = False
    else:
        persisted_silver_rows = validation.persisted_silver_rows
        persisted_quarantine_rows = validation.persisted_quarantine_rows
        reconciliation_passed = validation.passed

    if status == "skipped":
        # The idempotency layer has verified both existing outputs.
        published_outputs = {
            "silver": True,
            "quarantine": True,
        }
    elif publication is None:
        published_outputs = {
            "silver": False,
            "quarantine": False,
        }
    else:
        published_outputs = publication.published_outputs

    return {
        "run_id": run_id,
        "transformation": transformation,
        "transformation_version": transformation_version,
        "status": status,
        "started_at_utc": started_at_utc,
        "completed_at_utc": completed_at_utc,
        "source_path": _relative_path(source_path, project_root),
        "silver_path": _relative_path(silver_path, project_root),
        "quarantine_path": _relative_path(
            quarantine_path,
            project_root,
        ),
        "staging_path": _relative_path(staging_path, project_root),
        "report_path": _relative_path(report_path, project_root),
        "metrics": dict(metrics),
        "fingerprints": normalized_fingerprints,
        "reused_from_run_id": reused_from_run_id,
        "persisted_silver_rows": persisted_silver_rows,
        "persisted_quarantine_rows": persisted_quarantine_rows,
        "reconciliation_passed": reconciliation_passed,
        "published_outputs": published_outputs,
        "error": error,
    }


def write_run_report(
    report: Mapping[str, Any],
    report_path: Path,
) -> Path:
    """Atomically persist a run report as JSON.

    A temporary file is written in the same directory as the final report.
    After the temporary file has been flushed to disk, it is renamed to the
    final report path.

    Existing report files are never overwritten.
    """

    report_path = Path(report_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)

    if report_path.exists():
        raise FileExistsError(
            f"Run report already exists: {report_path}"
        )

    temporary_path = report_path.with_name(
        f".{report_path.name}.{uuid.uuid4().hex}.tmp"
    )

    try:
        with temporary_path.open(
            mode="x",
            encoding="utf-8",
        ) as report_file:
            json.dump(
                dict(report),
                report_file,
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )
            report_file.write("\n")
            report_file.flush()
            os.fsync(report_file.fileno())

        # The temporary file is in the same directory, so the rename is
        # atomic on filesystems that support atomic same-filesystem rename.
        if report_path.exists():
            raise FileExistsError(
                f"Run report already exists: {report_path}"
            )

        temporary_path.rename(report_path)

    except Exception:
        temporary_path.unlink(missing_ok=True)
        logger.exception(
            "Failed to persist Silver run report: %s",
            report_path,
        )
        raise

    logger.info("Silver run report persisted: %s", report_path)

    return report_path