
"""Run the Gold prior infection and resistance transformation."""

import json
import logging
import shutil
import uuid

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from amr_pipeline.logging_config import configure_logging
from amr_pipeline.transformations.gold.prior_infection_resistance import (
    transform_prior_infection_resistance,
)


# ============================================================
# PART 1: CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

COHORT_PATH = (
    PROJECT_ROOT / "data/silver/silver_culture_cohort"
)

PRIOR_INFECTION_PATH = (
    PROJECT_ROOT / "data/silver/silver_prior_infecting_organism"
)

OUTPUT_PATH = (
    PROJECT_ROOT / "data/gold/gold_prior_infection_resistance"
)

STAGING_ROOT = (
    PROJECT_ROOT / "data/gold/_staging"
)

RUNS_ROOT = (
    PROJECT_ROOT / "data/gold/runs"
)

TRANSFORMATION_NAME = "gold_prior_infection_resistance"

logger = logging.getLogger(__name__)


# ============================================================
# PART 2: VALIDATION HELPERS
# ============================================================

def validate_source_paths() -> None:
    """Validate that the required Silver datasets exist."""

    for source_path in (
        COHORT_PATH,
        PRIOR_INFECTION_PATH,
    ):
        if not source_path.exists():
            raise FileNotFoundError(
                f"Required Silver dataset does not exist: "
                f"{source_path}"
            )


def validate_transformation_result(
    gold_df: DataFrame,
    metrics: dict,
) -> None:
    """Validate transformation output and reconciliation metrics."""

    if not isinstance(gold_df, DataFrame):
        raise TypeError(
            "Transformation must return a PySpark DataFrame."
        )

    if not isinstance(metrics, dict):
        raise TypeError(
            "Transformation metrics must be a dictionary."
        )

    required_metrics = {
        "expected_output_rows",
        "output_rows",
        "reconciliation_passed",
    }

    missing_metrics = required_metrics - set(metrics)

    if missing_metrics:
        raise ValueError(
            "Transformation metrics are missing required keys: "
            f"{sorted(missing_metrics)}"
        )

    if not metrics["reconciliation_passed"]:
        raise ValueError(
            "Transformation reconciliation failed. "
            f"Metrics: {metrics}"
        )


# ============================================================
# PART 3: REPORTING
# ============================================================

def build_run_report(
    run_id: str,
    started_at: str,
    status: str,
    metrics: dict,
    persisted_rows: int | None = None,
    persisted_validation_passed: bool | None = None,
    output_published: bool = False,
    error: str | None = None,
) -> dict:
    """Build the execution report."""

    return {
        "run_id": run_id,
        "transformation": TRANSFORMATION_NAME,
        "status": status,
        "started_at_utc": started_at,
        "completed_at_utc": datetime.now(UTC).isoformat(),

        "source_paths": {
            "culture_cohort": str(COHORT_PATH),
            "prior_infection": str(PRIOR_INFECTION_PATH),
        },

        "output_path": str(OUTPUT_PATH),

        "staging_path": str(STAGING_ROOT / run_id),

        "metrics": metrics,

        "persisted_rows": persisted_rows,

        "persisted_validation_passed": (
            persisted_validation_passed
        ),

        "output_published": output_published,

        "error": error,
    }


def save_run_report(
    report: dict,
    report_path: Path,
) -> None:
    """Persist the execution report as JSON."""

    report_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    report_path.write_text(
        json.dumps(
            report,
            indent=4,
            default=str,
        ),
        encoding="utf-8",
    )


# ============================================================
# PART 4: OUTPUT PUBLICATION
# ============================================================

def publish_output(
    staged_output_path: Path,
    final_output_path: Path,
    backup_path: Path,
) -> None:
    """
    Publish staged Gold output.

    Existing output is temporarily backed up so it can be restored
    if publication of the new output fails.
    """

    if not staged_output_path.exists():
        raise FileNotFoundError(
            f"Staged output does not exist: {staged_output_path}"
        )

    backup_created = False

    try:
        if final_output_path.exists():
            if backup_path.exists():
                shutil.rmtree(backup_path)

            final_output_path.rename(backup_path)
            backup_created = True

        staged_output_path.rename(final_output_path)

    except Exception:
        if (
            backup_created
            and backup_path.exists()
            and not final_output_path.exists()
        ):
            backup_path.rename(final_output_path)

        raise

    else:
        if backup_path.exists():
            shutil.rmtree(backup_path)


# ============================================================
# PART 5: MAIN TRANSFORMATION RUNNER
# ============================================================

def main() -> None:
    """Execute, validate, publish, and report the Gold dataset."""

    configure_logging()

    spark = (
        SparkSession.builder
        .appName("transform_gold_prior_infection_resistance")
        .getOrCreate()
    )

    run_id = str(uuid.uuid4())

    started_at = datetime.now(UTC).isoformat()

    staging_path = STAGING_ROOT / run_id
    staged_output_path = staging_path / "gold"

    backup_path = (
        OUTPUT_PATH.parent
        / f".{OUTPUT_PATH.name}.{run_id}.backup"
    )

    report_path = RUNS_ROOT / f"{run_id}.json"

    metrics: dict = {}

    persisted_rows: int | None = None
    persisted_validation_passed: bool | None = None
    output_published = False

    status = "failed"
    error: str | None = None

    try:
        logger.info(
            "Starting %s. run_id=%s",
            TRANSFORMATION_NAME,
            run_id,
        )

        # ----------------------------------------------------
        # 1. Validate source paths
        # ----------------------------------------------------

        validate_source_paths()

        # ----------------------------------------------------
        # 2. Read Silver datasets
        # ----------------------------------------------------

        logger.info(
            "Reading culture cohort from %s",
            COHORT_PATH,
        )

        cohort_df = spark.read.parquet(
            str(COHORT_PATH)
        )

        logger.info(
            "Reading prior infection data from %s",
            PRIOR_INFECTION_PATH,
        )

        prior_infection_df = spark.read.parquet(
            str(PRIOR_INFECTION_PATH)
        )

        # ----------------------------------------------------
        # 3. Execute Gold transformation
        # ----------------------------------------------------

        logger.info(
            "Executing Gold transformation."
        )

        gold_df, metrics = transform_prior_infection_resistance(
            prior_infection_df,
            cohort_df,
        )

        validate_transformation_result(
            gold_df,
            metrics,
        )

        logger.info(
            "Transformation completed. Expected output rows: %s",
            metrics["expected_output_rows"],
        )

        # ----------------------------------------------------
        # 4. Write staged Gold output
        # ----------------------------------------------------

        staged_output_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        logger.info(
            "Writing staged Gold output to %s",
            staged_output_path,
        )

        gold_df.write.mode("overwrite").parquet(
            str(staged_output_path)
        )

        # ----------------------------------------------------
        # 5. Read back and validate persisted output
        # ----------------------------------------------------

        logger.info(
            "Reading persisted staged output for validation."
        )

        persisted_df = spark.read.parquet(
            str(staged_output_path)
        )

        persisted_rows = persisted_df.count()

        expected_rows = metrics["expected_output_rows"]
        actual_rows = metrics["output_rows"]

        persisted_validation_passed = (
            persisted_rows == expected_rows
            and persisted_rows == actual_rows
        )

        if not persisted_validation_passed:
            raise ValueError(
                "Persisted output validation failed. "
                f"Expected rows: {expected_rows}, "
                f"transformation rows: {actual_rows}, "
                f"persisted rows: {persisted_rows}."
            )

        logger.info(
            "Persisted output validation passed. Rows: %s",
            persisted_rows,
        )

        # ----------------------------------------------------
        # 6. Publish validated Gold output
        # ----------------------------------------------------

        logger.info(
            "Publishing Gold output to %s",
            OUTPUT_PATH,
        )

        publish_output(
            staged_output_path=staged_output_path,
            final_output_path=OUTPUT_PATH,
            backup_path=backup_path,
        )

        output_published = True

        # ----------------------------------------------------
        # 7. Mark successful execution
        # ----------------------------------------------------

        status = "success"

        logger.info(
            "%s completed successfully. run_id=%s",
            TRANSFORMATION_NAME,
            run_id,
        )

    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"

        logger.exception(
            "%s failed. run_id=%s",
            TRANSFORMATION_NAME,
            run_id,
        )

    finally:
        # ----------------------------------------------------
        # 8. Persist run report
        # ----------------------------------------------------

        report = build_run_report(
            run_id=run_id,
            started_at=started_at,
            status=status,
            metrics=metrics,
            persisted_rows=persisted_rows,
            persisted_validation_passed=(
                persisted_validation_passed
            ),
            output_published=output_published,
            error=error,
        )

        try:
            save_run_report(
                report,
                report_path,
            )

            logger.info(
                "Run report saved to %s",
                report_path,
            )

        except Exception:
            logger.exception(
                "Failed to save run report: %s",
                report_path,
            )

            status = "partial" if output_published else "failed"

        # ----------------------------------------------------
        # 9. Clean up Spark session
        # ----------------------------------------------------

        spark.stop()

    if status != "success":
        raise RuntimeError(
            f"{TRANSFORMATION_NAME} finished with status "
            f"'{status}'. run_id={run_id}. "
            f"Error: {error or 'Run report persistence failed.'}"
        )


if __name__ == "__main__":
    main()
