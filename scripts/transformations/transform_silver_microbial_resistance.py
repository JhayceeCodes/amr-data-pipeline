
"""Transform Bronze microbial resistance records into Silver."""

import logging
import sys

from pyspark.sql import DataFrame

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
from amr_pipeline.transformations.silver.microbial_resistance import (
    REQUIRED_COLUMNS,
    transform_microbial_resistance,
)

logger = logging.getLogger(__name__)

SOURCE_PATH = BRONZE_DIR / "parquet" / "microbiology_cultures_microbial_resistance"
SILVER_PATH = SILVER_DIR / "silver_microbial_resistance"
QUARANTINE_PATH = SILVER_QUARANTINE_DIR / "microbial_resistance"
STAGING_ROOT = SILVER_DIR / "_staging"


def transform(source: DataFrame):
    """Validate the Bronze schema, then transform microbial resistance records."""
    missing_columns = REQUIRED_COLUMNS - set(source.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required Bronze source columns: {sorted(missing_columns)}"
        )

    return transform_microbial_resistance(source)


def main() -> int:
    """Run the Silver microbial resistance transformation."""
    configure_logging()
    spark = create_spark_session("AMR-Microbial-Resistance-Transformation")

    try:
        config = SilverTransformationConfig(
            transformation="silver_microbial_resistance",
            transformation_version="1.0.0",
            source_path=SOURCE_PATH,
            silver_path=SILVER_PATH,
            quarantine_path=QUARANTINE_PATH,
            staging_root=STAGING_ROOT,
            runs_root=SILVER_RUNS_DIR,
            project_root=PROJECT_ROOT,
            transform=transform,
        )

        result = run_silver_transformation(spark, config)

        logger.info(
            "Microbial resistance transformation finished: status=%s, run_id=%s",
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
        logger.exception("Silver microbial resistance transformation failed")
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
