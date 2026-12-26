
"""Transform Bronze prior infecting organism records into Silver."""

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
from amr_pipeline.transformations.silver.prior_infecting_organism import (
    REQUIRED_COLUMNS,
    transform_prior_infecting_organisms,
)

logger = logging.getLogger(__name__)

SOURCE_PATH = (
    BRONZE_DIR
    / "parquet"
    / "microbiology_culture_prior_infecting_organism"
)
SILVER_PATH = SILVER_DIR / "silver_prior_infecting_organism"
QUARANTINE_PATH = SILVER_QUARANTINE_DIR / "prior_infecting_organism"
STAGING_ROOT = SILVER_DIR / "_staging"

# The interval is optional per record, but its source column is required
# by the transformation's expected input schema.
REQUIRED_SOURCE_COLUMNS = REQUIRED_COLUMNS | {
    "prior_infecting_organism_days_to_culutre",
}


def transform(source: DataFrame):
    """Validate the Bronze schema, then transform prior infecting organisms."""
    missing_columns = REQUIRED_SOURCE_COLUMNS - set(source.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required Bronze source columns: {sorted(missing_columns)}"
        )

    return transform_prior_infecting_organisms(source)


def main() -> int:
    """Run the Silver prior infecting organism transformation."""
    configure_logging()
    spark = create_spark_session("AMR-Prior-Infecting-Organism-Transformation")

    try:
        config = SilverTransformationConfig(
            transformation="silver_prior_infecting_organism",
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
            "Prior infecting organism transformation finished: "
            "status=%s, run_id=%s",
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
        logger.exception(
            "Silver prior infecting organism transformation failed"
        )
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
