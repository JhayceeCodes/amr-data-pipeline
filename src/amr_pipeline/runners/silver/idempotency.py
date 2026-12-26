"""Idempotency checks for Silver transformations."""

from __future__ import annotations

import json
import logging

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from amr_pipeline.utils.checksums import calculate_path_sha256


logger = logging.getLogger(__name__)

FINGERPRINT_KEYS = {
    "source",
    "silver_output",
    "quarantine_output",
}


@dataclass(frozen=True)
class IdempotencyResult:
    """Result of checking whether a Silver run can be reused."""

    reusable: bool
    reason: str
    reused_from_run_id: str | None = None
    fingerprints: dict[str, str] = field(default_factory=dict)
    matched_report_path: Path | None = None


def _resolve_report_path(
    report_path: str,
    project_root: Path,
) -> Path:
    """Resolve a path stored in a run report."""

    path = Path(report_path)

    if path.is_absolute():
        return path.resolve()

    return (project_root / path).resolve()


def _path_matches_report(
    report_value: Any,
    expected_path: Path,
    project_root: Path,
) -> bool:
    """Check whether a report path identifies the expected path."""

    if not isinstance(report_value, str) or not report_value.strip():
        return False

    try:
        reported_path = _resolve_report_path(
            report_value,
            project_root,
        )
    except (OSError, RuntimeError, ValueError):
        return False

    return reported_path == expected_path.resolve()


def _valid_fingerprints(value: Any) -> bool:
    """Check that a report contains all valid SHA-256 fingerprints."""

    if not isinstance(value, dict):
        return False

    if not FINGERPRINT_KEYS.issubset(value):
        return False

    for key in FINGERPRINT_KEYS:
        fingerprint = value.get(key)

        if not isinstance(fingerprint, str):
            return False

        if len(fingerprint) != 64:
            return False

        try:
            bytes.fromhex(fingerprint)
        except ValueError:
            return False

    return True


def _report_completion_time(report: dict[str, Any]) -> datetime:
    """Return a sortable completion timestamp for a run report."""

    value = report.get("completed_at_utc")

    if not isinstance(value, str):
        return datetime.min.replace(tzinfo=UTC)

    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return datetime.min.replace(tzinfo=UTC)

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=UTC)

    return timestamp.astimezone(UTC)


def _load_successful_reports(
    runs_dir: Path,
    transformation: str,
) -> list[tuple[Path, dict[str, Any]]]:
    """Load valid successful reports for a transformation.

    Invalid or unreadable reports are ignored and logged. They must not
    prevent the idempotency check from considering other valid reports.
    """

    reports: list[tuple[Path, dict[str, Any]]] = []

    if not runs_dir.is_dir():
        return reports

    for report_path in runs_dir.glob("*.json"):
        try:
            with report_path.open(encoding="utf-8") as source:
                report = json.load(source)
        except (OSError, json.JSONDecodeError):
            logger.warning(
                "Ignoring unreadable Silver run report: %s",
                report_path,
            )
            continue

        if not isinstance(report, dict):
            logger.warning(
                "Ignoring Silver run report with invalid structure: %s",
                report_path,
            )
            continue

        if report.get("transformation") != transformation:
            continue

        if report.get("status") != "success":
            continue

        reports.append((report_path, report))

    reports.sort(
        key=lambda item: _report_completion_time(item[1]),
        reverse=True,
    )

    return reports


def check_silver_idempotency(
    *,
    transformation: str,
    transformation_version: str,
    source_path: Path,
    silver_path: Path,
    quarantine_path: Path,
    runs_dir: Path,
    project_root: Path,
) -> IdempotencyResult:
    """Determine whether an existing Silver execution can be reused.

    Reuse requires an earlier successful report with matching:

    - Transformation name and version.
    - Source path and source fingerprint.
    - Silver output path and fingerprint.
    - Quarantine output path and fingerprint.

    This function only inspects existing data and reports. It never
    modifies, deletes, publishes or overwrites any dataset.
    """

    source_path = Path(source_path)
    silver_path = Path(silver_path)
    quarantine_path = Path(quarantine_path)
    runs_dir = Path(runs_dir).resolve()
    project_root = Path(project_root).resolve()

    for name, path in (
            ("source", source_path),
            ("Silver output", silver_path),
            ("quarantine output", quarantine_path),
    ):
        if path.is_symlink():
            return IdempotencyResult(
                reusable=False,
                reason=f"{name} path is a symbolic link: {path}",
            )

    source_path = source_path.resolve()
    silver_path = silver_path.resolve()
    quarantine_path = quarantine_path.resolve()

    if not transformation or not transformation.strip():
        raise ValueError("transformation must be a non-empty string.")

    if (
        not transformation_version
        or not transformation_version.strip()
    ):
        raise ValueError(
            "transformation_version must be a non-empty string."
        )

    if not source_path.exists():
        return IdempotencyResult(
            reusable=False,
            reason=f"Source path does not exist: {source_path}",
        )



    if not silver_path.is_dir():
        return IdempotencyResult(
            reusable=False,
            reason=f"Silver output does not exist: {silver_path}",
        )

    if not quarantine_path.is_dir():
        return IdempotencyResult(
            reusable=False,
            reason=(
                "Quarantine output does not exist: "
                f"{quarantine_path}"
            ),
        )

    try:
        current_fingerprints = {
            "source": calculate_path_sha256(source_path),
            "silver_output": calculate_path_sha256(silver_path),
            "quarantine_output": calculate_path_sha256(
                quarantine_path
            ),
        }
    except (OSError, ValueError, NotADirectoryError) as exc:
        return IdempotencyResult(
            reusable=False,
            reason=f"Unable to calculate fingerprints: {exc}",
        )

    successful_reports = _load_successful_reports(
        runs_dir=runs_dir,
        transformation=transformation,
    )

    if not successful_reports:
        return IdempotencyResult(
            reusable=False,
            reason="No previous successful run report was found.",
            fingerprints=current_fingerprints,
        )

    mismatch_reasons: list[str] = []

    for report_path, report in successful_reports:
        run_id = report.get("run_id")

        if not isinstance(run_id, str) or not run_id.strip():
            mismatch_reasons.append(
                f"{report_path.name}: missing run_id"
            )
            continue

        if report.get("transformation_version") != transformation_version:
            mismatch_reasons.append(
                f"{run_id}: transformation version differs"
            )
            continue

        expected_paths = {
            "source_path": source_path,
            "silver_path": silver_path,
            "quarantine_path": quarantine_path,
        }

        if not all(
            _path_matches_report(
                report.get(field_name),
                expected_path,
                project_root,
            )
            for field_name, expected_path in expected_paths.items()
        ):
            mismatch_reasons.append(
                f"{run_id}: one or more dataset paths differ"
            )
            continue

        recorded_fingerprints = report.get("fingerprints")

        if not _valid_fingerprints(recorded_fingerprints):
            mismatch_reasons.append(
                f"{run_id}: missing or invalid fingerprints"
            )
            continue

        if recorded_fingerprints != current_fingerprints:
            mismatch_reasons.append(
                f"{run_id}: one or more fingerprints differ"
            )
            continue

        logger.info(
            "Silver transformation '%s' is unchanged. "
            "Reusing successful run %s.",
            transformation,
            run_id,
        )

        return IdempotencyResult(
            reusable=True,
            reason="Source, transformation version and outputs match.",
            reused_from_run_id=run_id,
            fingerprints=current_fingerprints,
            matched_report_path=report_path,
        )

    return IdempotencyResult(
        reusable=False,
        reason=(
            "No previous successful run matches the current source, "
            "transformation version and published outputs. "
            + "; ".join(mismatch_reasons)
        ),
        fingerprints=current_fingerprints,
    )