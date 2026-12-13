
"""Run the Gold antimicrobial susceptibility trends transformation."""

import json
import logging
import shutil
import sys
import uuid

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from amr_pipeline.transformations.gold.antimicrobial_susceptibility_trends import (
    transform_antimicrobial_susceptibility_trends,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_PATH = PROJECT_ROOT / "data/silver/silver_culture_cohort"
GOLD_PATH = PROJECT_ROOT / "data/gold/gold_antimicrobial_susceptibility_trends"

STAGING_ROOT = PROJECT_ROOT / "data/gold/_staging"
RUNS_ROOT = PROJECT_ROOT / "data/gold/runs"

TRANSFORMATION_NAME = "gold_antimicrobial_susceptibility_trends"

logger = logging.getLogger(__name__)


def configure_logging() -> None:
    """Configure application logging."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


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
        if not SOURCE_PATH.exists():
            raise FileNotFoundError(
                f"Silver source does not exist: {SOURCE_PATH}"
            )

        if staging_path.exists():
            raise FileExistsError(
                f"Run staging directory already exists: {staging_path}"
            )

        logger.info("Reading Silver source: %s", SOURCE_PATH)

        silver_df = spark.read.parquet(str(SOURCE_PATH))

        logger.info("Applying Gold transformation.")

        gold_df, transformation_metrics = (
            transform_antimicrobial_susceptibility_trends(
                silver_df
            )
        )

        metrics = dict(transformation_metrics)

        logger.info(
            "Transformation metrics: %s",
            metrics,
        )

        # Persist the transformed output in a run-specific staging path.
        logger.info("Writing staged Gold output: %s", staging_path)

        gold_df.write.mode("errorifexists").parquet(
            str(staging_path)
        )

        # Read the persisted output to validate the actual Parquet data.
        persisted_df = spark.read.parquet(str(staging_path))
        persisted_rows = persisted_df.count()

        expected_rows = metrics["eligible_rows"]

        if persisted_rows != expected_rows:
            raise ValueError(
                "Persisted row count does not match transformation metrics: "
                f"expected={expected_rows}, actual={persisted_rows}."
            )

        logger.info(
            "Persisted output validation passed: %d rows.",
            persisted_rows,
        )

        # Publish only after persisted-output validation succeeds.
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
        "source_path": str(SOURCE_PATH.relative_to(PROJECT_ROOT)),
        "gold_path": str(GOLD_PATH.relative_to(PROJECT_ROOT)),
        "staging_path": str(staging_path.relative_to(PROJECT_ROOT)),
        "report_path": str(report_path.relative_to(PROJECT_ROOT)),
        "metrics": metrics,
        "persisted_gold_rows": persisted_rows,
        "validation_passed": (
            persisted_rows is not None
            and persisted_rows == metrics.get("eligible_rows")
        ),
        "error": error,
    }

    write_run_report(report, report_path)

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
        logger.exception("Unable to complete the Gold pipeline run.")
        return 1

    return 0 if report["status"] == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
