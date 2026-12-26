"""Shared orchestration for Silver transformations."""

from __future__ import annotations

import logging
import uuid

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Mapping

from pyspark.sql import DataFrame, SparkSession

from amr_pipeline.runners.silver.idempotency import (
    IdempotencyResult,
    check_silver_idempotency,
)
from amr_pipeline.runners.silver.publishing import (
    PublicationResult,
    publish_staged_outputs,
)
from amr_pipeline.runners.silver.reporting import (
    build_run_report,
    write_run_report,
)
from amr_pipeline.runners.silver.staging import (
    StagedOutputs,
    create_staging_paths,
    write_staged_outputs,
)
from amr_pipeline.runners.silver.validation import (
    ValidationResult,
    validate_staged_outputs,
)
from amr_pipeline.utils.checksums import calculate_path_sha256


logger = logging.getLogger(__name__)


SilverTransformation = Callable[
    [DataFrame],
    tuple[DataFrame, DataFrame, Mapping[str, Any]],
]


@dataclass(frozen=True, slots=True)
class SilverTransformationConfig:
    """Configuration required to execute one Silver transformation."""

    transformation: str
    source_path: Path
    silver_path: Path
    quarantine_path: Path
    staging_root: Path
    runs_root: Path
    project_root: Path
    transform: SilverTransformation
    transformation_version: str = "1.0.0"


@dataclass(frozen=True, slots=True)
class SilverRunResult:
    """Outcome of a complete or reused Silver transformation run."""

    run_id: str
    transformation: str
    status: str
    started_at_utc: str
    completed_at_utc: str
    source_path: Path
    silver_path: Path
    quarantine_path: Path
    staging: StagedOutputs | None
    report_path: Path
    metrics: Mapping[str, Any]
    validation: ValidationResult | None
    publication: PublicationResult | None
    error: str | None = None
    fingerprints: Mapping[str, str] = field(default_factory=dict)
    reused_from_run_id: str | None = None

    @property
    def validation_passed(self) -> bool:
        """Whether persisted-count and reconciliation checks passed."""

        return (
            self.validation is not None
            and self.validation.passed
        )

    @property
    def published_outputs(self) -> dict[str, bool]:
        """Return publication states in run-report format."""

        if self.status == "skipped":
            return {
                "silver": True,
                "quarantine": True,
            }

        if self.publication is None:
            return {
                "silver": False,
                "quarantine": False,
            }

        return self.publication.published_outputs


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""

    return datetime.now(UTC)


def _validate_config(config: SilverTransformationConfig) -> None:
    """Validate the static configuration before starting a run."""

    if not config.transformation or not config.transformation.strip():
        raise ValueError("transformation must be a non-empty string.")

    if (
        not config.transformation_version
        or not config.transformation_version.strip()
    ):
        raise ValueError(
            "transformation_version must be a non-empty string."
        )

    if not callable(config.transform):
        raise TypeError("config.transform must be callable.")

    path_fields = (
        "source_path",
        "silver_path",
        "quarantine_path",
        "staging_root",
        "runs_root",
        "project_root",
    )

    for field_name in path_fields:
        value = getattr(config, field_name)

        if value is None:
            raise ValueError(f"{field_name} cannot be None.")

    source_path = Path(config.source_path)
    silver_path = Path(config.silver_path)
    quarantine_path = Path(config.quarantine_path)
    staging_root = Path(config.staging_root)
    runs_root = Path(config.runs_root)

    if silver_path == quarantine_path:
        raise ValueError(
            "silver_path and quarantine_path must be different locations."
        )

    if staging_root in (source_path, silver_path, quarantine_path):
        raise ValueError(
            "staging_root must be separate from the source and final outputs."
        )

    if runs_root in (source_path, silver_path, quarantine_path):
        raise ValueError(
            "runs_root must be separate from the source and final outputs."
        )

    if runs_root == staging_root:
        raise ValueError(
            "runs_root and staging_root must be different locations."
        )


def _build_error_message(exc: Exception) -> str:
    """Format an exception for the run report."""

    return f"{type(exc).__name__}: {exc}"


def _build_run_report(
    *,
    run_id: str,
    config: SilverTransformationConfig,
    status: str,
    started_at_utc: str,
    completed_at_utc: str,
    staging_path: Path,
    report_path: Path,
    metrics: Mapping[str, Any],
    validation: ValidationResult | None,
    publication: PublicationResult | None,
    fingerprints: Mapping[str, str | None],
    reused_from_run_id: str | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Build a report using the current transformation configuration."""

    return build_run_report(
        run_id=run_id,
        transformation=config.transformation,
        transformation_version=config.transformation_version,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_path=Path(config.source_path),
        silver_path=Path(config.silver_path),
        quarantine_path=Path(config.quarantine_path),
        staging_path=staging_path,
        report_path=report_path,
        project_root=Path(config.project_root),
        metrics=metrics,
        validation=validation,
        publication=publication,
        fingerprints=fingerprints,
        reused_from_run_id=reused_from_run_id,
        error=error,
    )


def _persist_report(
    *,
    report: Mapping[str, Any],
    report_path: Path,
) -> None:
    """Persist a report and raise a clear error if persistence fails."""

    try:
        write_run_report(
            report=report,
            report_path=report_path,
        )
    except Exception as exc:
        logger.critical(
            "Unable to persist Silver run report: %s",
            report_path,
            exc_info=True,
        )
        raise RuntimeError(
            f"Silver run report could not be persisted: {report_path}"
        ) from exc


def _build_skipped_result(
    *,
    run_id: str,
    config: SilverTransformationConfig,
    started_at_utc: str,
    staging_path: Path,
    report_path: Path,
    idempotency: IdempotencyResult,
) -> SilverRunResult:
    """Persist a skipped-run report and return its result."""

    if not idempotency.reusable or not idempotency.reused_from_run_id:
        raise ValueError(
            "A skipped result requires a reusable idempotency result."
        )

    completed_at_utc = _utc_now().isoformat()

    fingerprints = idempotency.fingerprints

    report = _build_run_report(
        run_id=run_id,
        config=config,
        status="skipped",
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        staging_path=staging_path,
        report_path=report_path,
        metrics={},
        validation=None,
        publication=None,
        fingerprints=fingerprints,
        reused_from_run_id=idempotency.reused_from_run_id,
    )

    _persist_report(
        report=report,
        report_path=report_path,
    )

    logger.info(
        "Skipping Silver transformation '%s'. "
        "Reusing successful run %s.",
        config.transformation,
        idempotency.reused_from_run_id,
    )

    return SilverRunResult(
        run_id=run_id,
        transformation=config.transformation,
        status="skipped",
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_path=Path(config.source_path),
        silver_path=Path(config.silver_path),
        quarantine_path=Path(config.quarantine_path),
        staging=None,
        report_path=report_path,
        metrics={},
        validation=None,
        publication=None,
        fingerprints=fingerprints,
        reused_from_run_id=idempotency.reused_from_run_id,
    )


def _fingerprint_published_outputs(
    silver_path: Path,
    quarantine_path: Path,
) -> dict[str, str]:
    """Fingerprint both final outputs after publication."""

    return {
        "silver_output": calculate_path_sha256(silver_path),
        "quarantine_output": calculate_path_sha256(quarantine_path),
    }


def run_silver_transformation(
    spark: SparkSession,
    config: SilverTransformationConfig,
) -> SilverRunResult:
    """Execute, validate, publish, and report one Silver transformation.

    Execution sequence:

        1. Validate the runner configuration.
        2. Generate a unique run ID.
        3. Check whether a previous successful execution can be reused.
        4. Read the Bronze Parquet source.
        5. Invoke the configured transformation function.
        6. Persist both outputs under the run-specific staging directory.
        7. Read back and validate the persisted outputs.
        8. Fingerprint the staged outputs.
        9. Publish both outputs if validation passes.
       10. Verify the fingerprints of the published outputs.
       11. Persist the run report.

    A run is successful only when validation passes, both outputs are
    published, their fingerprints are verified, and the run report is
    persisted.

    A skipped run is successful reuse of previously published outputs
    whose source, transformation version and output fingerprints match.

    Failed and partial executions are also reported whenever the report
    directory is writable.
    """

    _validate_config(config)

    run_id = str(uuid.uuid4())
    started_at_utc = _utc_now().isoformat()

    source_path = Path(config.source_path)
    silver_path = Path(config.silver_path)
    quarantine_path = Path(config.quarantine_path)
    staging_root = Path(config.staging_root)
    runs_root = Path(config.runs_root)
    project_root = Path(config.project_root)

    staging_path = staging_root / run_id
    report_path = runs_root / f"{run_id}.json"

    staged_outputs: StagedOutputs | None = None
    metrics: dict[str, Any] = {}
    validation: ValidationResult | None = None
    publication: PublicationResult | None = None
    fingerprints: dict[str, str | None] = {}
    status = "failed"
    error: str | None = None

    logger.info(
        "Starting Silver transformation '%s' version %s (run_id=%s).",
        config.transformation,
        config.transformation_version,
        run_id,
    )

    try:
        logger.info(
            "Checking idempotency for Silver transformation '%s'.",
            config.transformation,
        )

        idempotency = check_silver_idempotency(
            transformation=config.transformation,
            transformation_version=config.transformation_version,
            source_path=source_path,
            silver_path=silver_path,
            quarantine_path=quarantine_path,
            runs_dir=runs_root,
            project_root=project_root,
        )

        # The idempotency check calculates all three fingerprints when
        # both published outputs exist. On a first run, outputs do not
        # exist yet, so calculate the source fingerprint here.
        source_fingerprint = idempotency.fingerprints.get("source")

        if source_fingerprint is None:
            source_fingerprint = calculate_path_sha256(source_path)

        fingerprints["source"] = source_fingerprint

        if idempotency.reusable:
            return _build_skipped_result(
                run_id=run_id,
                config=config,
                started_at_utc=started_at_utc,
                staging_path=staging_path,
                report_path=report_path,
                idempotency=idempotency,
            )

        logger.info(
            "Transformation is not reusable: %s",
            idempotency.reason,
        )

        # Existing outputs that do not match a successful report must
        # never be overwritten. Fail before starting an expensive Spark job.
        existing_outputs = [
            path
            for path in (silver_path, quarantine_path)
            if path.exists()
        ]

        if existing_outputs:
            paths = ", ".join(str(path) for path in existing_outputs)
            raise FileExistsError(
                "Existing Silver or quarantine output(s) cannot be reused "
                "and will not be overwritten. Archive or remove them through "
                f"an explicit rebuild procedure before retrying: {paths}"
            )

        logger.info("Reading Bronze source from %s.", source_path)

        source_df = spark.read.parquet(str(source_path))

        logger.info(
            "Invoking transformation function for '%s'.",
            config.transformation,
        )

        silver_df, quarantine_df, transformation_metrics = (
            config.transform(source_df)
        )

        if not isinstance(silver_df, DataFrame):
            raise TypeError(
                "The transformation must return a PySpark DataFrame "
                "as its first value (Silver output)."
            )

        if not isinstance(quarantine_df, DataFrame):
            raise TypeError(
                "The transformation must return a PySpark DataFrame "
                "as its second value (quarantine output)."
            )

        if not isinstance(transformation_metrics, Mapping):
            raise TypeError(
                "The transformation must return a mapping as its "
                "third value (metrics)."
            )

        metrics = dict(transformation_metrics)

        logger.info(
            "Transformation returned %s metric(s).",
            len(metrics),
        )

        staged_outputs = create_staging_paths(
            staging_root=staging_root,
            run_id=run_id,
        )

        logger.info(
            "Writing staged outputs for run %s to %s.",
            run_id,
            staged_outputs.staging_path,
        )

        write_staged_outputs(
            silver_df=silver_df,
            quarantine_df=quarantine_df,
            staged_outputs=staged_outputs,
        )

        logger.info("Validating persisted outputs for run %s.", run_id)

        validation = validate_staged_outputs(
            spark=spark,
            silver_path=staged_outputs.silver_path,
            quarantine_path=staged_outputs.quarantine_path,
            metrics=metrics,
        )

        if not validation.passed:
            error = "Persisted output validation or row reconciliation failed."

            logger.error(
                "%s Run ID: %s. Staged data preserved at %s.",
                error,
                run_id,
                staged_outputs.staging_path,
            )

        else:
            logger.info(
                "Persisted output validation passed for run %s.",
                run_id,
            )

            # Fingerprint staged outputs after successful validation.
            fingerprints.update(
                {
                    "silver_output": calculate_path_sha256(
                        staged_outputs.silver_path
                    ),
                    "quarantine_output": calculate_path_sha256(
                        staged_outputs.quarantine_path
                    ),
                }
            )

            publication = publish_staged_outputs(
                staged_outputs=staged_outputs,
                silver_path=silver_path,
                quarantine_path=quarantine_path,
            )

            if publication.passed:
                # Verify the final published datasets, not only the
                # temporary staged datasets.
                published_fingerprints = _fingerprint_published_outputs(
                    silver_path,
                    quarantine_path,
                )

                if (
                    published_fingerprints["silver_output"]
                    != fingerprints["silver_output"]
                    or published_fingerprints["quarantine_output"]
                    != fingerprints["quarantine_output"]
                ):
                    raise ValueError(
                        "Published output fingerprints differ from the "
                        "validated staged output fingerprints."
                    )

                fingerprints.update(published_fingerprints)
                status = "success"

                logger.info(
                    "Both outputs published and fingerprint-verified "
                    "for run %s.",
                    run_id,
                )

            else:
                status = publication.status
                error = publication.error or (
                    "One or more outputs could not be published."
                )

                logger.error(
                    "Output publication did not complete for run %s. "
                    "Status: %s.",
                    run_id,
                    status,
                )

    except Exception as exc:
        error = _build_error_message(exc)

        if publication is not None and (
            publication.silver_published
            or publication.quarantine_published
        ):
            status = "partial"

        logger.exception(
            "Silver transformation '%s' failed (run_id=%s).",
            config.transformation,
            run_id,
        )

    completed_at_utc = _utc_now().isoformat()

    report = _build_run_report(
        run_id=run_id,
        config=config,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        staging_path=(
            staged_outputs.staging_path
            if staged_outputs is not None
            else staging_path
        ),
        report_path=report_path,
        metrics=metrics,
        validation=validation,
        publication=publication,
        fingerprints=fingerprints,
        error=error,
    )

    _persist_report(
        report=report,
        report_path=report_path,
    )

    return SilverRunResult(
        run_id=run_id,
        transformation=config.transformation,
        status=status,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        source_path=source_path,
        silver_path=silver_path,
        quarantine_path=quarantine_path,
        staging=staged_outputs,
        report_path=report_path,
        metrics=metrics,
        validation=validation,
        publication=publication,
        error=error,
        fingerprints={
            key: value
            for key, value in fingerprints.items()
            if value is not None
        },
    )


def execute_silver_transformation(
    spark: SparkSession,
    config: SilverTransformationConfig,
) -> int:
    """Execute a Silver transformation and return its CLI exit code."""
    try:
        result = run_silver_transformation(
            spark=spark,
            config=config,
        )

        if result.status in {"success", "skipped"}:
            logger.info(
                "Transformation completed: status=%s, run_id=%s",
                result.status,
                result.run_id,
            )
            logger.info("Run report: %s", result.report_path)

            if result.status == "success":
                logger.info("Metrics: %s", result.metrics)

            return 0

        logger.error(
            "Transformation did not complete successfully: "
            "status=%s, error=%s",
            result.status,
            result.error,
        )
        return 1

    except Exception:
        logger.exception(
            "Unexpected error executing Silver transformation: %s",
            config.transformation,
        )
        return 1