
"""Transform Silver culture cohort records into Gold antibiotic susceptibility trends."""

import logging
from collections.abc import Mapping

from pyspark.sql import DataFrame

from amr_pipeline.config import PROJECT_ROOT
from amr_pipeline.logging_config import configure_logging
from amr_pipeline.runners.gold.common import (
    GoldTransformationConfig,
    execute_gold_transformation,
)
from amr_pipeline.spark import create_spark_session
from amr_pipeline.transformations.gold.antibiotic_susceptibility_trends import (
    transform_antibiotic_susceptibility_trends,
)


logger = logging.getLogger(__name__)

TRANSFORMATION_NAME = "gold_antibiotic_susceptibility_trends"
TRANSFORMATION_VERSION = "1.0.0"

SOURCE_PATHS = {
    "culture_cohort": (
        PROJECT_ROOT
        / "data/silver/silver_culture_cohort"
    ),
}

GOLD_PATH = (
    PROJECT_ROOT
    / "data/gold/gold_antibiotic_susceptibility_trends"
)

STAGING_ROOT = PROJECT_ROOT / "data/gold/_staging"
RUNS_ROOT = PROJECT_ROOT / "data/gold/runs"


def transform(
    sources: Mapping[str, DataFrame],
) -> tuple[DataFrame, dict]:
    """Apply the Gold antibiotic susceptibility trends transformation."""

    silver_df = sources["culture_cohort"]

    return transform_antibiotic_susceptibility_trends(silver_df)


def main() -> int:
    """Execute the Gold antibiotic susceptibility trends pipeline."""

    configure_logging()

    spark = create_spark_session(
        "AMR-Gold-Antibiotic-Susceptibility-Trends"
    )

    try:
        config = GoldTransformationConfig(
            transformation=TRANSFORMATION_NAME,
            transformation_version=TRANSFORMATION_VERSION,
            source_paths=SOURCE_PATHS,
            gold_path=GOLD_PATH,
            staging_root=STAGING_ROOT,
            runs_root=RUNS_ROOT,
            project_root=PROJECT_ROOT,
            transform=transform,
        )

        return execute_gold_transformation(
            spark=spark,
            config=config,
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
