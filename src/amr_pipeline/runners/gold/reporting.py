"""Run reporting for Gold transformations."""

from __future__ import annotations

import json
import logging

from pathlib import Path
from typing import Any, Mapping

from amr_pipeline.runners.gold.publishing import PublicationResult
from amr_pipeline.runners.gold.validation import ValidationResult


logger = logging.getLogger(__name__)

VALID_STATUSES = {
    "success",
    "skipped",
    "partial",
    "failed",
}


def _relative_path(path: Path, project_root: Path) -> str:
    """Return a project-relative path when possible."""

    path = Path(path).resolve()
    project_root = Path(project_root).resolve()

    try:
        return path.relative_to(project_root).as_posix()
    except ValueError:
        return str(path)


def _validate_fingerprints(
    fingerprints: Mapping[str, Any] | None,
    *,
    required: bool,
) -> dict[str, Any]:
    """Validate and normalize the report fingerprint structure.

    Expected structure:

        {
            "sources": {
                "culture_cohort": "<sha256>",
                ...
            },
            "gold_output": "<sha256>"
        }
    """

    if fingerprints is None:
        if required:
            raise ValueError("Fingerprints are required for this report.")
        return {}

    if not isinstance(fingerprints, Mapping):
        raise TypeError("fingerprints must be a mapping.")

    normalized = dict(fingerprints)
    sources = normalized.get("sources")
    gold_output = normalized.get("gold_output")

    if sources is not None:
        if not isinstance(sources, Mapping):
            raise TypeError("fingerprints['sources'] must be a mapping.")

        normalized_sources = dict(sources)

        for name, fingerprint in normalized_sources.items():
            if not isinstance(name, str) or not name.strip():
                raise ValueError("Source fingerprint names must be non-empty.")

            if not _is_sha256(fingerprint):
                raise ValueError(
                    f"Invalid SHA-256 fingerprint for source '{name}'."
                )

        normalized["sources"] = normalized_sources

    if gold_output is not None and not _is_sha256(gold_output):
        raise ValueError("Invalid Gold output SHA-256 fingerprint.")

    if required:
        if not normalized.get("sources"):
            raise ValueError("Source fingerprints are required.")

        if not _is_sha256(gold_output):
            raise ValueError("A valid Gold output fingerprint is required.")

    return normalized


def _is_sha256(value: Any) -> bool:
    """Return whether a value is a valid SHA-256 hexadecimal digest."""

    if not isinstance(value, str) or len(value) != 64:
        return False

    try:
        bytes.fromhex(value)
    except ValueError:
        return False

    return True


def build_run_report(
    *,
    run_id: str,
    transformation: str,
    transformation_version: str,
    status: str,
    started_at_utc: str,
    completed_at_utc: str,
    source_paths: Mapping[str, Path],
    gold_path: Path,
    staging_path: Path,
    report_path: Path,
    project_root: Path,
    metrics: Mapping[str, Any],
    validation: ValidationResult | None,
    publication: PublicationResult | None,
    fingerprints: Mapping[str, Any] | None = None,
    reused_from_run_id: str | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Build a JSON-serializable Gold transformation report."""

    if status not in VALID_STATUSES:
        raise ValueError(
            "status must be one of: "
            + ", ".join(sorted(VALID_STATUSES))
        )

    if not transformation or not transformation.strip():
        raise ValueError("transformation must be a non-empty string.")

    if not transformation_version or not transformation_version.strip():
        raise ValueError(
            "transformation_version must be a non-empty string."
        )

    if not run_id or not run_id.strip():
        raise ValueError("run_id must be a non-empty string.")

    if not isinstance(source_paths, Mapping) or not source_paths:
        raise ValueError("source_paths must be a non-empty mapping.")

    if not isinstance(metrics, Mapping):
        raise TypeError("metrics must be a mapping.")

    if status == "skipped":
        if not reused_from_run_id:
            raise ValueError(
                "A skipped run must reference the successful run "
                "whose output is being reused."
            )
    elif reused_from_run_id is not None:
        raise ValueError(
            "reused_from_run_id is only valid for skipped runs."
        )

    normalized_fingerprints = _validate_fingerprints(
        fingerprints,
        required=(status in {"success", "skipped"}),
    )

    normalized_sources = {
        name: _relative_path(Path(path), project_root)
        for name, path in source_paths.items()
    }

    if any(not isinstance(name, str) or not name.strip()
           for name in normalized_sources):
        raise ValueError("Source dataset names must be non-empty strings.")

    persisted_rows = (
        validation.persisted_output_rows
        if validation is not None
        else None
    )

    validation_passed = (
        validation.passed
        if validation is not None
        else None
    )

    if status == "skipped":
        published_outputs = {"gold": True}
    elif publication is None:
        published_outputs = {"gold": False}
    else:
        published_outputs = publication.published_outputs

    return {
        "run_id": run_id,
        "transformation": transformation,
        "transformation_version": transformation_version,
        "status": status,
        "started_at_utc": started_at_utc,
        "completed_at_utc": completed_at_utc,
        "source_paths": normalized_sources,
        "gold_path": _relative_path(gold_path, project_root),
        "staging_path": _relative_path(staging_path, project_root),
        "report_path": _relative_path(report_path, project_root),
        "metrics": dict(metrics),
        "fingerprints": normalized_fingerprints,
        "persisted_gold_rows": persisted_rows,
        "validation_passed": validation_passed,
        "published_outputs": published_outputs,
        "reused_from_run_id": reused_from_run_id,
        "error": error,
    }


def write_run_report(
    *,
    report: Mapping[str, Any],
    report_path: Path,
) -> None:
    """Persist a Gold run report atomically."""

    if not isinstance(report, Mapping):
        raise TypeError("report must be a mapping.")

    report_path = Path(report_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = report_path.with_name(
        f".{report_path.name}.tmp"
    )

    try:
        temporary_path.write_text(
            json.dumps(
                dict(report),
                indent=2,
                ensure_ascii=False,
                default=str,
            )
            + "\n",
            encoding="utf-8",
        )

        temporary_path.replace(report_path)

    except Exception:
        temporary_path.unlink(missing_ok=True)
        logger.exception(
            "Unable to persist Gold run report: %s",
            report_path,
        )
        raise