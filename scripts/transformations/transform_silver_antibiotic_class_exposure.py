
"""Run the Silver antibiotic class exposure transformation."""

import logging
import sys

from amr_pipeline.config import (
    BRONZE_DIR,
    PROJECT_ROOT,
    SILVER_DIR,
    SILVER_QUARANTINE_DIR,
    SILVER_RUNS_DIR,
)
from amr_pipeline.logging_config import configure_logging
from amr_pipeline.runners.silver.common import (
    SilverTransformationConfig,
    run_silver_transformation,
)
from amr_pipeline.spark import create_spark_session
from amr_pipeline.transformations.silver.antibiotic_class_exposure import (
    transform_antibiotic_class_exposure,
)

logger = logging.getLogger(__name__)

SOURCE_PATH = (
    BRONZE_DIR
    / "parquet"
    / "microbiology_cultures_antibiotic_class_exposure"
)
SILVER_PATH = SILVER_DIR / "silver_antibiotic_class_exposure"
QUARANTINE_PATH = (
    SILVER_QUARANTINE_DIR / "antibiotic_class_exposure"
)
STAGING_ROOT = SILVER_DIR / "_staging"


def main() -> int:
    """Run the Silver antibiotic class exposure transformation."""
    configure_logging()
    spark = create_spark_session("AMR-Silver-Antibiotic-Class-Exposure")

    config = SilverTransformationConfig(
        transformation="silver_antibiotic_class_exposure",
        transformation_version="1.0.0",
        source_path=SOURCE_PATH,
        silver_path=SILVER_PATH,
        quarantine_path=QUARANTINE_PATH,
        staging_root=STAGING_ROOT,
        runs_root=SILVER_RUNS_DIR,
        project_root=PROJECT_ROOT,
        transform=transform_antibiotic_class_exposure,
    )

    try:
        result = run_silver_transformation(spark, config)

        logger.info(
            "Antibiotic class exposure run completed with "
            "status=%s; run_id=%s",
            result.status,
            result.run_id,
        )

        if result.status != "success":
            logger.error(
                "Antibiotic class exposure run failed: %s",
                result.error,
            )
            return 1

        logger.info("Metrics: %s", result.metrics)
        logger.info("Run report: %s", result.report_path)
        return 0

    except Exception:
        logger.exception(
            "Silver antibiotic class exposure transformation failed"
        )
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
