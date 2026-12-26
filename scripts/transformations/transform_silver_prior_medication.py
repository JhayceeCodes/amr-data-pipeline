
"""Transform Bronze prior medication records into Silver."""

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
from amr_pipeline.transformations.silver.prior_medication import (
    transform_prior_medication,
)

logger = logging.getLogger(__name__)

SOURCE_PATH = BRONZE_DIR / "parquet" / "microbiology_cultures_prior_med"
SILVER_PATH = SILVER_DIR / "silver_prior_medication"
QUARANTINE_PATH = SILVER_QUARANTINE_DIR / "prior_medication"
STAGING_ROOT = SILVER_DIR / "_staging"


def main() -> int:
    """Run the Silver prior medication transformation."""
    configure_logging()
    spark = create_spark_session("AMR-Silver-Prior-Medication")

    try:
        config = SilverTransformationConfig(
            transformation="silver_prior_medication",
            transformation_version="1.0.0",
            source_path=SOURCE_PATH,
            silver_path=SILVER_PATH,
            quarantine_path=QUARANTINE_PATH,
            staging_root=STAGING_ROOT,
            runs_root=SILVER_RUNS_DIR,
            project_root=PROJECT_ROOT,
            transform=transform_prior_medication,
        )

        result = run_silver_transformation(spark, config)

        logger.info(
            "Prior medication transformation finished: status=%s, run_id=%s",
            result.status,
            result.run_id,
        )

        if result.status != "success":
            logger.error("Transformation failed: %s", result.error)
            return 1

        logger.info("Metrics: %s", result.metrics)
        logger.info("Run report: %s", result.report_path)
        return 0

    except Exception:
        logger.exception("Silver prior medication transformation failed")
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
