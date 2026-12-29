"""Load Gold resistance history into PostgreSQL."""

from amr_pipeline.logging_config import configure_logging
from amr_pipeline.loaders.gold import load_gold_dataset
from amr_pipeline.spark import create_spark_session


def main() -> None:
    configure_logging()

    spark = create_spark_session(
        app_name="Load Gold Resistance History",
        extra_configs={
            "spark.jars.packages": (
                "org.postgresql:postgresql:42.7.7"
            ),
        },
    )

    try:
        load_gold_dataset(
            spark=spark,
            table_name="gold_resistance_history",
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()