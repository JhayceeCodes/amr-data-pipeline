
"""Run the Silver antibiotic subtype exposure transformation."""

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
    execute_silver_transformation,
)
from amr_pipeline.spark import create_spark_session
from amr_pipeline.transformations.silver.antibiotic_subtype_exposure import (
    transform_antibiotic_subtype_exposure,
)

logger = logging.getLogger(__name__)

SOURCE_PATH = (
    BRONZE_DIR
    / "parquet"
    / "microbiology_cultures_antibiotic_subtype_exposure"
)
SILVER_PATH = SILVER_DIR / "silver_antibiotic_subtype_exposure"
QUARANTINE_PATH = (
    SILVER_QUARANTINE_DIR / "antibiotic_subtype_exposure"
)
STAGING_ROOT = SILVER_DIR / "_staging"


def main() -> int:
    """Run the Silver antibiotic subtype exposure transformation."""
    configure_logging()
    spark = create_spark_session("Silver-Antibiotic-Subtype-Exposure")

    try:
        config = SilverTransformationConfig(
            transformation="silver_antibiotic_subtype_exposure",
            transformation_version="1.0.0",
            source_path=SOURCE_PATH,
            silver_path=SILVER_PATH,
            quarantine_path=QUARANTINE_PATH,
            staging_root=STAGING_ROOT,
            runs_root=SILVER_RUNS_DIR,
            project_root=PROJECT_ROOT,
            transform=transform_antibiotic_subtype_exposure,
        )

        return execute_silver_transformation(spark, config)

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
