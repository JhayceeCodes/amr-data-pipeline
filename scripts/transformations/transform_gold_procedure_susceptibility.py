
"""Run the Gold procedure susceptibility transformation."""

import json
import logging
import shutil
import sys
import uuid

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from amr_pipeline.logging_config import configure_logging
from amr_pipeline.transformations.gold.procedure_susceptibility import (
    transform_procedure_susceptibility,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

COHORT_SOURCE_PATH = (
    PROJECT_ROOT / "data/silver/silver_culture_cohort"
)

PROCEDURE_SOURCE_PATH = (
    PROJECT_ROOT / "data/silver/silver_prior_procedure"
)

GOLD_PATH = (
    PROJECT_ROOT / "data/gold/gold_procedure_susceptibility"
)

STAGING_ROOT = PROJECT_ROOT / "data/gold/_staging"
RUNS_ROOT = PROJECT_ROOT / "data/gold/runs"

TRANSFORMATION_NAME = "gold_procedure_susceptibility"

logger = logging.getLogger(__name__)


def write_run_report(
    report: dict,
    report_path: Path,
) -> None:
    """Persist a run report atomically."""
    report_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = report_path.with_suffix(".tmp")

    try:
        temporary_path.write_text(
            json.dumps(report, indent=4, default=str),
            encoding="utf-8",
        )

        temporary_path.replace(report_path)

    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


def publish_output(
    staging_path: Path,
    gold_path: Path,
) -> None:
    """Publish the staged Gold output."""
    gold_path.parent.mkdir(parents=True, exist_ok=True)

    backup_path = gold_path.with_name(
        f"{gold_path.name}.backup"
    )

    if backup_path.exists():
        raise FileExistsError(
            f"Previous publication backup exists: {backup_path}"
        )

    had_previous_output = gold_path.exists()

    try:
        if had_previous_output:
            gold_path.replace(backup_path)

        staging_path.replace(gold_path)

    except Exception:
        # Restore the previous output if publication fails.
        if backup_path.exists() and not gold_path.exists():
            backup_path.replace(gold_path)

        raise

    else:
        if backup_path.exists():
            shutil.rmtree(backup_path)


def run_transformation() -> dict:
    """Execute and publish the Gold transformation."""
    run_id = str(uuid.uuid4())
    started_at = datetime.now(UTC)

    staging_path = STAGING_ROOT / run_id
    report_path = RUNS_ROOT / f"{run_id}.json"

    metrics: dict = {}
    persisted_rows: int | None = None
    validation_passed = False
    status = "failed"
    error: str | None = None

    logger.info(
        "Starting %s (run_id=%s).",
        TRANSFORMATION_NAME,
        run_id,
    )

    spark = (
        SparkSession.builder
        .appName(TRANSFORMATION_NAME)
        .getOrCreate()
    )

    try:
        # Validate source and staging paths.
        for source_path in (
            COHORT_SOURCE_PATH,
            PROCEDURE_SOURCE_PATH,
        ):
            if not source_path.exists():
                raise FileNotFoundError(
                    f"Silver source does not exist: {source_path}"
                )

        if staging_path.exists():
            raise FileExistsError(
                f"Run staging directory already exists: {staging_path}"
            )

        # Read Silver sources.
        logger.info(
            "Reading Silver cohort source: %s",
            COHORT_SOURCE_PATH,
        )

        cohort_df = spark.read.parquet(
            str(COHORT_SOURCE_PATH)
        )

        logger.info(
            "Reading Silver procedure source: %s",
            PROCEDURE_SOURCE_PATH,
        )

        procedure_df = spark.read.parquet(
            str(PROCEDURE_SOURCE_PATH)
        )

        # Apply Gold transformation.
        logger.info(
            "Applying %s transformation.",
            TRANSFORMATION_NAME,
        )

        gold_df, transformation_metrics = (
            transform_procedure_susceptibility(
                cohort_df,
                procedure_df,
            )
        )

        metrics = dict(transformation_metrics)

        logger.info(
            "Transformation metrics: %s",
            metrics,
        )

        # Ensure transformation-level reconciliation passed.
        if not metrics.get("reconciliation_passed", False):
            raise ValueError(
                "Transformation reconciliation did not pass."
            )

        # Persist transformed output in a run-specific staging path.
        logger.info(
            "Writing staged Gold output: %s",
            staging_path,
        )

        gold_df.write.mode("errorifexists").parquet(
            str(staging_path)
        )

        # Read persisted output to validate actual Parquet data.
        persisted_df = spark.read.parquet(
            str(staging_path)
        )

        persisted_rows = persisted_df.count()

        expected_rows = metrics["expected_output_rows"]

        if persisted_rows != expected_rows:
            raise ValueError(
                "Persisted row count does not match expected output: "
                f"expected={expected_rows}, actual={persisted_rows}."
            )

        if persisted_rows != metrics["output_rows"]:
            raise ValueError(
                "Persisted row count does not match transformation output: "
                f"expected={metrics['output_rows']}, "
                f"actual={persisted_rows}."
            )

        validation_passed = True

        logger.info(
            "Persisted output validation passed: %d rows.",
            persisted_rows,
        )

        # Publish only after validation succeeds.
        publish_output(
            staging_path=staging_path,
            gold_path=GOLD_PATH,
        )

        status = "success"

        logger.info(
            "Published Gold dataset to %s.",
            GOLD_PATH,
        )

    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"

        logger.exception(
            "%s failed (run_id=%s).",
            TRANSFORMATION_NAME,
            run_id,
        )

    finally:
        spark.stop()

    completed_at = datetime.now(UTC)

    report = {
        "run_id": run_id,
        "transformation": TRANSFORMATION_NAME,
        "status": status,
        "started_at_utc": started_at.isoformat(),
        "completed_at_utc": completed_at.isoformat(),
        "source_paths": {
            "cohort": str(
                COHORT_SOURCE_PATH.relative_to(PROJECT_ROOT)
            ),
            "procedure": str(
                PROCEDURE_SOURCE_PATH.relative_to(PROJECT_ROOT)
            ),
        },
        "gold_path": str(
            GOLD_PATH.relative_to(PROJECT_ROOT)
        ),
        "staging_path": str(
            staging_path.relative_to(PROJECT_ROOT)
        ),
        "report_path": str(
            report_path.relative_to(PROJECT_ROOT)
        ),
        "metrics": metrics,
        "persisted_gold_rows": persisted_rows,
        "validation_passed": validation_passed,
        "error": error,
    }

    write_run_report(
        report,
        report_path,
    )

    logger.info(
        "Run completed with status=%s. Report: %s",
        status,
        report_path,
    )

    return report


def main() -> int:
    """Entry point."""
    configure_logging()

    try:
        report = run_transformation()

    except Exception:
        logger.exception(
            "Unable to complete the Gold pipeline run."
        )
        return 1

    return 0 if report["status"] == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
