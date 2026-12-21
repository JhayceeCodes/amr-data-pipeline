"""Load Gold antibiotic exposure resistance into PostgreSQL."""

import logging


from amr_pipeline.config import GOLD_DIR
from amr_pipeline.logging_config import configure_logging
from amr_pipeline.loaders.postgres import load_dataframe_to_postgres
from amr_pipeline.spark import create_spark_session

logger = logging.getLogger(__name__)


def main() -> None:
    configure_logging()

    spark = create_spark_session(
        app_name="Load Gold Antibiotic Exposure Resistance",
        extra_configs={
            "spark.jars.packages": (
                "org.postgresql:postgresql:42.7.7"
            ),
        },
    )

    try:
        source_path = (
            GOLD_DIR / "gold_antibiotic_exposure_resistance"
        )

        logger.info("Reading Gold dataset: %s", source_path)

        df = spark.read.parquet(str(source_path))

        source_count = df.count()

        logger.info(
            "Source dataset loaded | rows=%d",
            source_count,
        )

        load_dataframe_to_postgres(
            df=df,
            table_name="gold_antibiotic_exposure_resistance",
        )

        logger.info(
            "PostgreSQL write operation completed | table=%s | source_rows=%d",
            "gold_antibiotic_exposure_resistance",
            source_count,
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()