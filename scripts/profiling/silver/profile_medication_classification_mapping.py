
"""Profile possible medication-to-antibiotic classification mappings."""

from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F


PRIOR_MEDICATION_PATH = "data/silver/silver_prior_medication"
ANTIBIOTIC_CLASS_PATH = "data/silver/silver_antibiotic_class_exposure"
ANTIBIOTIC_SUBTYPE_PATH = "data/silver/silver_antibiotic_subtype_exposure"

OUTPUT_PATH = Path("data/profiling/medication_classification_mapping")


def normalize_medication_name(column: str) -> F.Column:
    """Create a conservative comparison key for medication names."""
    return F.lower(
        F.regexp_replace(
            F.trim(F.col(column)),
            r"\s+",
            " ",
        )
    )


def load_datasets(spark: SparkSession) -> tuple[DataFrame, DataFrame, DataFrame]:
    prior = spark.read.parquet(PRIOR_MEDICATION_PATH)
    antibiotic_class = spark.read.parquet(ANTIBIOTIC_CLASS_PATH)
    antibiotic_subtype = spark.read.parquet(ANTIBIOTIC_SUBTYPE_PATH)

    return prior, antibiotic_class, antibiotic_subtype


def build_prior_medication_profile(prior: DataFrame) -> DataFrame:
    """Aggregate prior medication observations by normalized medication name."""
    prepared = (
        prior
        .withColumn("_medication_key", normalize_medication_name("medication"))
        .withColumn(
            "_is_zero_interval",
            F.col("days_since_prior_medication") == 0,
        )
    )

    return (
        prepared
        .groupBy("_medication_key")
        .agg(
            F.collect_set("medication").alias("prior_medication_names"),
            F.collect_set("med_category").alias("prior_med_categories"),
            F.count("*").alias("prior_medication_rows"),
            F.sum(
                F.when(F.col("_is_zero_interval"), 1).otherwise(0)
            ).alias("zero_interval_rows"),
            F.sum(
                F.when(
                    F.col("days_since_prior_medication") > 0,
                    1,
                ).otherwise(0)
            ).alias("positive_interval_rows"),
        )
    )


def build_class_profile(antibiotic_class: DataFrame) -> DataFrame:
    """Aggregate available antibiotic class mappings by medication name."""
    prepared = (
        antibiotic_class
        .withColumn("_medication_key", normalize_medication_name("medication"))
    )

    return (
        prepared
        .groupBy("_medication_key")
        .agg(
            F.collect_set("medication").alias("class_source_names"),
            F.collect_set("med_category").alias("class_source_categories"),
            F.collect_set("antibiotic_class").alias("antibiotic_classes"),
            F.countDistinct("antibiotic_class").alias("class_count"),
        )
    )


def build_subtype_profile(antibiotic_subtype: DataFrame) -> DataFrame:
    """Aggregate available subtype mappings by medication name."""
    prepared = (
        antibiotic_subtype
        .withColumn("_medication_key", normalize_medication_name("medication"))
    )

    return (
        prepared
        .groupBy("_medication_key")
        .agg(
            F.collect_set("medication").alias("subtype_source_names"),
            F.collect_set("med_category").alias("subtype_source_categories"),
            F.collect_set("subtype").alias("antibiotic_subtypes"),
            F.collect_set("subtype_category").alias("subtype_categories"),
            F.countDistinct("subtype").alias("subtype_count"),
            F.countDistinct("subtype_category").alias(
                "subtype_category_count"
            ),
        )
    )


def build_mapping_report(
    prior_profile: DataFrame,
    class_profile: DataFrame,
    subtype_profile: DataFrame,
) -> DataFrame:
    """Join medication names to available classification values."""
    report = (
        prior_profile
        .join(class_profile, on="_medication_key", how="left")
        .join(subtype_profile, on="_medication_key", how="left")
    )

    report = (
        report
        .withColumn(
            "class_mapping_status",
            F.when(F.col("class_count").isNull(), "unmatched")
            .when(F.col("class_count") == 1, "single_class")
            .otherwise("multiple_classes"),
        )
        .withColumn(
            "subtype_mapping_status",
            F.when(F.col("subtype_count").isNull(), "unmatched")
            .when(F.col("subtype_count") == 1, "single_subtype")
            .otherwise("multiple_subtypes"),
        )
        .withColumn(
            "combined_mapping_status",
            F.when(
                F.col("class_count").isNull()
                & F.col("subtype_count").isNull(),
                "unmatched",
            )
            .when(
                (F.col("class_count") == 1)
                & (F.col("subtype_count") == 1),
                "single_class_and_subtype",
            )
            .when(
                (F.col("class_count") > 1)
                | (F.col("subtype_count") > 1),
                "ambiguous",
            )
            .otherwise("partial_mapping"),
        )
    )

    return report


def print_summary(report: DataFrame) -> None:
    print("\n=== Medication mapping status ===")

    (
        report
        .groupBy(
            "class_mapping_status",
            "subtype_mapping_status",
            "combined_mapping_status",
        )
        .agg(
            F.count("*").alias("distinct_medication_names"),
            F.sum("prior_medication_rows").alias("prior_medication_rows"),
            F.sum("zero_interval_rows").alias("zero_interval_rows"),
        )
        .orderBy("combined_mapping_status")
        .show(truncate=False)
    )

    print("\n=== Zero-interval mapping coverage ===")

    (
        report
        .filter(F.col("zero_interval_rows") > 0)
        .groupBy("combined_mapping_status")
        .agg(
            F.count("*").alias("distinct_medication_names"),
            F.sum("zero_interval_rows").alias("zero_interval_rows"),
        )
        .orderBy("combined_mapping_status")
        .show(truncate=False)
    )

    print("\n=== Unmatched medication names ===")

    (
        report
        .filter(F.col("combined_mapping_status") == "unmatched")
        .select(
            "prior_medication_names",
            "prior_med_categories",
            "prior_medication_rows",
            "zero_interval_rows",
        )
        .orderBy(F.desc("zero_interval_rows"))
        .show(100, truncate=False)
    )

    print("\n=== Ambiguous mappings ===")

    (
        report
        .filter(F.col("combined_mapping_status") == "ambiguous")
        .select(
            "prior_medication_names",
            "prior_med_categories",
            "antibiotic_classes",
            "antibiotic_subtypes",
            "class_count",
            "subtype_count",
            "prior_medication_rows",
            "zero_interval_rows",
        )
        .orderBy(F.desc("zero_interval_rows"))
        .show(100, truncate=False)
    )


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("AMR Medication Classification Mapping Profile")
        .getOrCreate()
    )

    try:
        prior, antibiotic_class, antibiotic_subtype = load_datasets(spark)

        prior_profile = build_prior_medication_profile(prior)
        class_profile = build_class_profile(antibiotic_class)
        subtype_profile = build_subtype_profile(antibiotic_subtype)

        report = build_mapping_report(
            prior_profile,
            class_profile,
            subtype_profile,
        )

        report = report.persist()

        OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

        report.write.mode("overwrite").parquet(
            str(OUTPUT_PATH / "mapping_report")
        )

        # Convert array columns to JSON strings for CSV compatibility.
        csv_report = report

        for field in report.schema.fields:
            if field.dataType.typeName() == "array":
                csv_report = csv_report.withColumn(
                    field.name,
                    F.to_json(F.col(field.name)),
                )

        (
            csv_report
            .orderBy(F.desc("zero_interval_rows"))
            .coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(OUTPUT_PATH / "mapping_report_csv"))
        )

        print_summary(report)

        print(f"\nMapping report saved to: {OUTPUT_PATH}")

        report.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
