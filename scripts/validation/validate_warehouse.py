
"""Run structural, completeness, and integrity validation."""

import logging

import psycopg

from amr_pipeline.config import GOLD_DIR
from amr_pipeline.logging_config import configure_logging
from amr_pipeline.postgres import get_postgres_dsn
from amr_pipeline.spark import create_spark_session
from amr_pipeline.validators.warehouse.completeness import (
    validate_dataset_completeness,
)
from amr_pipeline.validators.warehouse.integrity import (
    validate_dataset_integrity,
)
from amr_pipeline.validators.warehouse.reporting import (
    build_validation_report,
    write_validation_report,
)
from amr_pipeline.validators.warehouse.schema import (
    DATASETS,
    validate_all_schemas,
)

logger = logging.getLogger(__name__)

REPORT_DIR = GOLD_DIR.parent / "validation" / "warehouse"


def _skipped_result(
    check_name: str,
    dataset: str,
    reason: str,
) -> dict:
    return {
        "check_name": check_name,
        "dataset": dataset,
        "status": "skipped",
        "message": reason,
        "issues": [],
    }


def main() -> int:
    """Run all registered warehouse validation checks."""

    configure_logging()

    logger.info("Starting warehouse validation.")

    schema_results = []
    completeness_results = []
    integrity_results = []

    spark = None

    try:
        dsn = get_postgres_dsn()

        with psycopg.connect(dsn) as connection:
            logger.info("Connected to PostgreSQL.")

            # -------------------------------------------------
            # 1. Structural validation
            # -------------------------------------------------

            schema_results = validate_all_schemas(connection)

            schema_status = {
                result["dataset"]: result["status"]
                for result in schema_results
            }

            for result in schema_results:
                logger.info(
                    "Schema validation | dataset=%s | status=%s",
                    result["dataset"],
                    result["status"],
                )

                for issue in result["issues"]:
                    logger.warning(
                        "Schema issue | dataset=%s | %s",
                        result["dataset"],
                        issue,
                    )

            valid_datasets = [
                dataset
                for dataset in DATASETS
                if schema_status.get(dataset.table_name) == "passed"
            ]

            invalid_datasets = [
                dataset
                for dataset in DATASETS
                if schema_status.get(dataset.table_name) != "passed"
            ]

            for dataset in invalid_datasets:
                reason = (
                    "Skipped because structural validation "
                    "did not pass."
                )

                completeness_results.append(
                    _skipped_result(
                        "completeness_validation",
                        dataset.table_name,
                        reason,
                    )
                )

                integrity_results.append(
                    _skipped_result(
                        "integrity_validation",
                        dataset.table_name,
                        reason,
                    )
                )

            if valid_datasets:
                spark = create_spark_session(
                    "AMR-Warehouse-Validation"
                )

            # -------------------------------------------------
            # 2. Completeness validation
            # 3. Integrity validation
            # -------------------------------------------------

            for dataset in valid_datasets:
                logger.info(
                    "Starting warehouse quality checks: %s",
                    dataset.table_name,
                )

                # Completeness
                try:
                    completeness_result = (
                        validate_dataset_completeness(
                            spark=spark,
                            connection=connection,
                            gold_dir=GOLD_DIR,
                            dataset=dataset,
                        )
                    )

                except Exception as exc:
                    logger.exception(
                        "Completeness validation failed: %s",
                        dataset.table_name,
                    )

                    completeness_result = {
                        "check_name": "completeness_validation",
                        "dataset": dataset.table_name,
                        "status": "failed",
                        "message": str(exc),
                        "issues": [{
                            "check": "execution",
                            "message": str(exc),
                        }],
                    }

                completeness_results.append(
                    completeness_result
                )

                logger.info(
                    "Completeness validation | "
                    "dataset=%s | status=%s",
                    dataset.table_name,
                    completeness_result["status"],
                )

                # Integrity
                try:
                    integrity_result = (
                        validate_dataset_integrity(
                            connection=connection,
                            dataset=dataset,
                        )
                    )

                except Exception as exc:
                    logger.exception(
                        "Integrity validation failed: %s",
                        dataset.table_name,
                    )

                    integrity_result = {
                        "check_name": "integrity_validation",
                        "dataset": dataset.table_name,
                        "status": "failed",
                        "message": str(exc),
                        "issues": [{
                            "check": "execution",
                            "message": str(exc),
                        }],
                    }

                integrity_results.append(integrity_result)

                logger.info(
                    "Integrity validation | "
                    "dataset=%s | status=%s",
                    dataset.table_name,
                    integrity_result["status"],
                )

                for issue in integrity_result.get("issues", []):
                    logger.warning(
                        "Integrity issue | dataset=%s | %s",
                        dataset.table_name,
                        issue,
                    )

            # -------------------------------------------------
            # 4. Build and persist report
            # -------------------------------------------------

            report = build_validation_report(
                schema_results=schema_results,
                completeness_results=completeness_results,
                integrity_results=integrity_results,
            )

            report_path = write_validation_report(
                report,
                REPORT_DIR,
            )

            logger.info(
                "Warehouse validation report saved: %s",
                report_path,
            )

            logger.info(
                "Warehouse validation summary | "
                "status=%s | passed=%d | failed=%d | skipped=%d",
                report["status"],
                report["summary"]["passed"],
                report["summary"]["failed"],
                report["summary"]["skipped"],
            )

            return 0 if report["status"] == "passed" else 1

    finally:
        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped.")


if __name__ == "__main__":
    raise SystemExit(main())
