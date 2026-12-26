"""Run the Silver susceptibility rules transformation."""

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
from amr_pipeline.transformations.silver.susceptibility_rules import (
    transform_susceptibility_rules,
)


logger = logging.getLogger(__name__)


SOURCE_PATH = (
    BRONZE_DIR
    / "parquet"
    / "implied_susceptibility_rules"
)

SILVER_PATH = SILVER_DIR / "silver_susceptibility_rules"

QUARANTINE_PATH = (
    SILVER_QUARANTINE_DIR
    / "susceptibility_rules"
)

STAGING_ROOT = SILVER_DIR / "_staging"


def main() -> int:
    """Run the Silver susceptibility rules transformation."""

    configure_logging()

    spark = create_spark_session("AMR-Silver-Susceptibility-Rules")

    config = SilverTransformationConfig(
        transformation="silver_susceptibility_rules",
        transformation_version="1.0.0",
        source_path=SOURCE_PATH,
        silver_path=SILVER_PATH,
        quarantine_path=QUARANTINE_PATH,
        staging_root=STAGING_ROOT,
        runs_root=SILVER_RUNS_DIR,
        project_root=PROJECT_ROOT,
        transform=transform_susceptibility_rules,
    )

    try:
        result = run_silver_transformation(spark, config)

        logger.info(
            "Silver susceptibility rules run completed "
            "with status=%s; run_id=%s",
            result.status,
            result.run_id,
        )

        if result.status != "success":
            logger.error(
                "Silver susceptibility rules run failed: %s",
                result.error,
            )
            return 1

        logger.info("Metrics: %s", result.metrics)
        logger.info("Run report: %s", result.report_path)

        return 0

    except Exception:
        logger.exception(
            "Silver susceptibility rules transformation failed"
        )
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())