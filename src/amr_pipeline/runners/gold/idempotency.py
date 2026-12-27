"""Idempotency checks for Gold transformations."""

from __future__ import annotations

import json
import logging

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Mapping

from amr_pipeline.utils.checksums import calculate_path_sha256


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class IdempotencyResult:
    """Result of checking whether a Gold run can be reused."""

    reusable: bool
    reason: str
    reused_from_run_id: str | None = None
    fingerprints: dict[str, Any] = field(default_factory=dict)
    matched_report_path: Path | None = None


def _resolve_report_path(
    report_value: str,
    project_root: Path,
) -> Path:
    """Resolve a path recorded in a run report."""

    path = Path(report_value)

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


def _valid_sha256(value: Any) -> bool:
    """Return whether a value is a valid SHA-256 hexadecimal digest."""

    if not isinstance(value, str) or len(value) != 64:
        return False

    try:
        bytes.fromhex(value)
    except ValueError:
        return False

    return True


def _valid_fingerprints(value: Any) -> bool:
    """Validate the nested source and Gold output fingerprints."""

    if not isinstance(value, dict):
        return False

    sources = value.get("sources")
    gold_output = value.get("gold_output")

    if not isinstance(sources, dict) or not sources:
        return False

    if not _valid_sha256(gold_output):
        return False

    for name, fingerprint in sources.items():
        if not isinstance(name, str) or not name.strip():
            return False

        if not _valid_sha256(fingerprint):
            return False

    return True


def _report_completion_time(
    report: Mapping[str, Any],
) -> datetime:
    """Return a sortable completion timestamp."""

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
    """Load successful reports for a transformation.

    Invalid or unreadable reports are ignored. They must not prevent
    other valid reports from being considered.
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
                "Ignoring unreadable Gold run report: %s",
                report_path,
            )
            continue

        if not isinstance(report, dict):
            logger.warning(
                "Ignoring Gold run report with invalid structure: %s",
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


def _calculate_current_fingerprints(
    source_paths: Mapping[str, Path],
    gold_path: Path,
) -> tuple[dict[str, Any], str | None]:
    """Calculate current source and, when available, output fingerprints."""

    source_fingerprints: dict[str, str] = {}

    for name, path in source_paths.items():
        path = Path(path)

        if path.is_symlink():
            return (
                {"sources": source_fingerprints},
                f"Source '{name}' is a symbolic link: {path}",
            )

        if not path.exists():
            return (
                {"sources": source_fingerprints},
                f"Source '{name}' does not exist: {path}",
            )

        source_fingerprints[name] = calculate_path_sha256(path)

    fingerprints: dict[str, Any] = {
        "sources": source_fingerprints,
    }

    if gold_path.is_symlink():
        return fingerprints, (
            f"Gold output is a symbolic link: {gold_path}"
        )

    if gold_path.exists():
        if not gold_path.is_dir():
            return fingerprints, (
                f"Gold output exists but is not a directory: {gold_path}"
            )

        fingerprints["gold_output"] = calculate_path_sha256(gold_path)

    return fingerprints, None


def check_gold_idempotency(
    *,
    transformation: str,
    transformation_version: str,
    source_paths: Mapping[str, Path],
    gold_path: Path,
    runs_dir: Path,
    project_root: Path,
) -> IdempotencyResult:
    """Determine whether an existing Gold execution can be reused.

    Reuse requires an earlier successful report with matching:

    - Transformation name and version.
    - All named Silver source paths.
    - All named Silver source fingerprints.
    - Gold output path.
    - Gold output fingerprint.

    This function only inspects existing data and reports. It never
    modifies, deletes, publishes, or overwrites a dataset.
    """

    if not transformation or not transformation.strip():
        raise ValueError("transformation must be a non-empty string.")

    if (
        not transformation_version
        or not transformation_version.strip()
    ):
        raise ValueError(
            "transformation_version must be a non-empty string."
        )

    if not isinstance(source_paths, Mapping) or not source_paths:
        raise ValueError("source_paths must be a non-empty mapping.")

    if any(
        not isinstance(name, str) or not name.strip()
        for name in source_paths
    ):
        raise ValueError(
            "Every source dataset name must be a non-empty string."
        )

    source_paths = {
        name: Path(path)
        for name, path in source_paths.items()
    }

    gold_path = Path(gold_path)
    runs_dir = Path(runs_dir).resolve()
    project_root = Path(project_root).resolve()

    current_fingerprints, fingerprint_error = (
        _calculate_current_fingerprints(
            source_paths=source_paths,
            gold_path=gold_path,
        )
    )

    if fingerprint_error:
        return IdempotencyResult(
            reusable=False,
            reason=fingerprint_error,
            fingerprints=current_fingerprints,
        )

    # A missing Gold output cannot be reused.
    if not gold_path.is_dir():
        return IdempotencyResult(
            reusable=False,
            reason=f"Gold output does not exist: {gold_path}",
            fingerprints=current_fingerprints,
        )

    successful_reports = _load_successful_reports(
        runs_dir=runs_dir,
        transformation=transformation,
    )

    if not successful_reports:
        return IdempotencyResult(
            reusable=False,
            reason="No previous successful Gold run report was found.",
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

        recorded_sources = report.get("source_paths")

        if not isinstance(recorded_sources, dict):
            mismatch_reasons.append(
                f"{run_id}: source paths are missing or invalid"
            )
            continue

        if set(recorded_sources) != set(source_paths):
            mismatch_reasons.append(
                f"{run_id}: source dataset names differ"
            )
            continue

        paths_match = all(
            _path_matches_report(
                recorded_sources[name],
                expected_path,
                project_root,
            )
            for name, expected_path in source_paths.items()
        )

        if not paths_match:
            mismatch_reasons.append(
                f"{run_id}: one or more source paths differ"
            )
            continue

        if not _path_matches_report(
            report.get("gold_path"),
            gold_path,
            project_root,
        ):
            mismatch_reasons.append(
                f"{run_id}: Gold output path differs"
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
            "Gold transformation '%s' is unchanged. "
            "Reusing successful run %s.",
            transformation,
            run_id,
        )

        return IdempotencyResult(
            reusable=True,
            reason=(
                "All source paths, source fingerprints, transformation "
                "version, Gold output path and Gold output fingerprint match."
            ),
            reused_from_run_id=run_id,
            fingerprints=current_fingerprints,
            matched_report_path=report_path,
        )

    return IdempotencyResult(
        reusable=False,
        reason=(
            "No previous successful Gold run matches the current "
            "transformation, sources and published output. "
            + "; ".join(mismatch_reasons)
        ),
        fingerprints=current_fingerprints,
    )