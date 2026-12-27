
"""Gold transformation for prior antibiotic exposure and resistance."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


JOIN_COLUMNS = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
]

PRIOR_MEDICATION_COLUMNS = {
    *JOIN_COLUMNS,
    "medication",
    "med_category",
    "days_since_prior_medication",
}

CLASS_EXPOSURE_COLUMNS = {
    "medication",
    "med_category",
    "antibiotic_class",
}

SUBTYPE_EXPOSURE_COLUMNS = {
    "medication",
    "med_category",
    "subtype",
    "subtype_category",
}

CULTURE_COHORT_COLUMNS = {
    *JOIN_COLUMNS,
    "culture_time",
    "care_setting",
    "culture_type",
    "was_positive",
    "organism",
    "antibiotic",
    "susceptibility",
}

OUTPUT_COLUMNS = [
    "anon_id",
    "encounter_id",
    "culture_order_id",
    "prior_medication",
    "prior_antibiotic_class",
    "prior_antibiotic_subtype",
    "days_since_prior_medication",
    "exposure_timing",
    "organism",
    "antibiotic",
    "susceptibility",
]


def _validate_columns(
    source: DataFrame,
    required_columns: set[str],
    source_name: str,
) -> None:
    """Validate that a source DataFrame has its required columns."""
    missing_columns = required_columns - set(source.columns)

    if missing_columns:
        raise ValueError(
            f"{source_name} is missing required columns: "
            f"{sorted(missing_columns)}"
        )


def _normalize_medication_name() -> F.Column:
    """Create a conservative medication-name comparison key."""
    return F.lower(
        F.regexp_replace(
            F.trim(F.col("medication")),
            r"\s+",
            " ",
        )
    )


def _build_classification_reference(
    class_exposure: DataFrame,
    subtype_exposure: DataFrame,
) -> DataFrame:
    """
    Build one validated classification record per medication name.

    Repeated observations are collapsed. Conflicting mappings are
    rejected rather than arbitrarily selected.
    """
    class_profile = (
        class_exposure
        .withColumn("_medication_key", _normalize_medication_name())
        .groupBy("_medication_key")
        .agg(
            F.first("medication", ignorenulls=True).alias(
                "mapping_medication"
            ),
            F.first("med_category", ignorenulls=True).alias(
                "class_med_category"
            ),
            F.first("antibiotic_class", ignorenulls=True).alias(
                "antibiotic_class"
            ),
            F.countDistinct("med_category").alias(
                "_class_category_count"
            ),
            F.countDistinct("antibiotic_class").alias(
                "_class_count"
            ),
            F.sum(
                F.when(F.col("med_category").isNull(), 1).otherwise(0)
            ).alias("_null_class_category_rows"),
            F.sum(
                F.when(F.col("antibiotic_class").isNull(), 1).otherwise(0)
            ).alias("_null_class_rows"),
        )
    )

    subtype_profile = (
        subtype_exposure
        .withColumn("_medication_key", _normalize_medication_name())
        .groupBy("_medication_key")
        .agg(
            F.first("med_category", ignorenulls=True).alias(
                "subtype_med_category"
            ),
            F.first("subtype", ignorenulls=True).alias("subtype"),
            F.first("subtype_category", ignorenulls=True).alias(
                "subtype_category"
            ),
            F.countDistinct("med_category").alias(
                "_subtype_med_category_count"
            ),
            F.countDistinct("subtype").alias("_subtype_count"),
            F.countDistinct("subtype_category").alias(
                "_subtype_category_count"
            ),
            F.sum(
                F.when(F.col("med_category").isNull(), 1).otherwise(0)
            ).alias("_null_subtype_med_category_rows"),
            F.sum(
                F.when(F.col("subtype").isNull(), 1).otherwise(0)
            ).alias("_null_subtype_rows"),
            F.sum(
                F.when(F.col("subtype_category").isNull(), 1).otherwise(0)
            ).alias("_null_subtype_category_rows"),
        )
    )

    reference = class_profile.join(
        subtype_profile,
        on="_medication_key",
        how="full_outer",
    )

    invalid_mapping = reference.filter(
        F.col("_medication_key").isNull()
        | F.col("_class_count").isNull()
        | (F.col("_class_count") != 1)
        | F.col("_subtype_count").isNull()
        | (F.col("_subtype_count") != 1)
        | (F.col("_subtype_category_count") != 1)
        | (F.col("_class_category_count") != 1)
        | (F.col("_subtype_med_category_count") != 1)
        | (F.col("_null_class_category_rows") > 0)
        | (F.col("_null_class_rows") > 0)
        | (F.col("_null_subtype_med_category_rows") > 0)
        | (F.col("_null_subtype_rows") > 0)
        | (F.col("_null_subtype_category_rows") > 0)
    )

    invalid_mapping_count = invalid_mapping.count()

    if invalid_mapping_count:
        raise ValueError(
            "Medication classification reference contains "
            f"{invalid_mapping_count} invalid or ambiguous mappings."
        )

    category_mismatches = reference.filter(
        ~F.col("class_med_category").eqNullSafe(
            F.col("subtype_med_category")
        )
    ).count()

    if category_mismatches:
        raise ValueError(
            "Medication classification reference contains "
            f"{category_mismatches} class/subtype category mismatches."
        )

    return reference.select(
        "_medication_key",
        "mapping_medication",
        "class_med_category",
        "antibiotic_class",
        "subtype",
        "subtype_category",
    )


def _add_exposure_timing(source: DataFrame) -> DataFrame:
    """Classify exposure timing without changing the source interval."""
    interval = F.col("days_since_prior_medication")

    return source.withColumn(
        "exposure_timing",
        F.when(interval.isNull(), "unknown_interval")
        .when(interval < 0, "negative_interval")
        .when(interval == 0, "zero_day_interval")
        .otherwise("prior_day_exposure"),
    )


def _enrich_medication_classification(
    prior_medication: DataFrame,
    classification_reference: DataFrame,
) -> DataFrame:
    """Attach classification values while retaining all medication rows."""
    prepared = prior_medication.withColumn(
        "_medication_key",
        _normalize_medication_name(),
    )

    prior = prepared.alias("prior")
    reference = classification_reference.alias("reference")

    joined = prior.join(
        reference,
        F.col("prior._medication_key")
        == F.col("reference._medication_key"),
        how="left",
    )

    category_matches = F.col("prior.med_category").eqNullSafe(
        F.col("reference.class_med_category")
    )

    status = (
        F.when(
            F.col("prior._medication_key").isNull(),
            "missing_medication_name",
        )
        .when(
            F.col("reference._medication_key").isNull(),
            "unmapped_medication",
        )
        .when(~category_matches, "category_mismatch")
        .otherwise("matched")
    )

    enriched = joined.select(
        *[
            F.col(f"prior.{column}").alias(column)
            for column in prior_medication.columns
        ],
        F.when(
            status == "matched",
            F.col("reference.antibiotic_class"),
        ).alias("antibiotic_class"),
        F.when(
            status == "matched",
            F.col("reference.subtype"),
        ).alias("subtype"),
        F.when(
            status == "matched",
            F.col("reference.subtype_category"),
        ).alias("subtype_category"),
        status.alias("classification_match_status"),
    )

    return enriched


def transform_antibiotic_exposure_resistance(
    prior_medication: DataFrame,
    class_exposure: DataFrame,
    subtype_exposure: DataFrame,
    culture_cohort: DataFrame,
) -> tuple[DataFrame, dict]:
    """
    Combine prior antibiotic exposures with eligible culture
    susceptibility observations.

    Grain:
        One prior medication observation paired with one eligible
        culture susceptibility observation.

    Prior medication is the base population. Classification and culture
    observations are attached using left joins. Only eligible
    susceptibility observations are retained in the final Gold output.
    """

    _validate_columns(
        prior_medication,
        PRIOR_MEDICATION_COLUMNS,
        "Silver prior medication",
    )
    _validate_columns(
        class_exposure,
        CLASS_EXPOSURE_COLUMNS,
        "Silver antibiotic class exposure",
    )
    _validate_columns(
        subtype_exposure,
        SUBTYPE_EXPOSURE_COLUMNS,
        "Silver antibiotic subtype exposure",
    )
    _validate_columns(
        culture_cohort,
        CULTURE_COHORT_COLUMNS,
        "Silver culture cohort",
    )

    # Build and validate the medication-level classification reference.
    classification_reference = _build_classification_reference(
        class_exposure,
        subtype_exposure,
    )

    classification_reference_rows = classification_reference.count()

    # Count the source prior medication population.
    prior_rows = prior_medication.count()

    # Profile source interval categories before joining.
    interval_metrics = prior_medication.agg(
        F.sum(
            F.when(
                F.col("days_since_prior_medication") == 0,
                1,
            ).otherwise(0)
        ).alias("zero_interval_rows"),
        F.sum(
            F.when(
                F.col("days_since_prior_medication") > 0,
                1,
            ).otherwise(0)
        ).alias("positive_interval_rows"),
        F.sum(
            F.when(
                F.col("days_since_prior_medication") < 0,
                1,
            ).otherwise(0)
        ).alias("negative_interval_rows"),
        F.sum(
            F.when(
                F.col("days_since_prior_medication").isNull(),
                1,
            ).otherwise(0)
        ).alias("missing_interval_rows"),
    ).first()

    enriched = _enrich_medication_classification(
        prior_medication,
        classification_reference,
    )

    enriched = _add_exposure_timing(enriched)

    # Count classification outcomes at the prior-medication row grain.
    classification_metrics = (
        enriched
        .groupBy("classification_match_status")
        .count()
        .collect()
    )

    classification_counts = {
        row["classification_match_status"]: row["count"]
        for row in classification_metrics
    }

    # Prepare culture observations. A marker distinguishes an unmatched
    # exposure from a matched culture row whose fields happen to be NULL.
    culture = (
        culture_cohort
        .select(
            *JOIN_COLUMNS,
            "culture_time",
            "care_setting",
            "culture_type",
            "was_positive",
            "organism",
            "antibiotic",
            "susceptibility",
        )
        .withColumn("_has_culture_observation", F.lit(True))
    )

    # Multiple culture observations per order are intentionally retained.
    joined = enriched.join(
        culture,
        on=JOIN_COLUMNS,
        how="left",
    )

    # Determine eligibility before selecting the final output columns.
    eligibility_condition = (
        (F.col("was_positive") == F.lit(True))
        & F.col("organism").isNotNull()
        & F.col("antibiotic").isNotNull()
        & F.col("susceptibility").isNotNull()
    )

    candidates = (
        joined
        .withColumn(
            "has_culture_observation",
            F.coalesce(
                F.col("_has_culture_observation"),
                F.lit(False),
            ),
        )
        .withColumn(
            "is_eligible_susceptibility_observation",
            F.coalesce(
                eligibility_condition,
                F.lit(False),
            ),
        )
    )

    # Validate the exposure-to-culture relationship independently.
    cohort_keys = culture_cohort.select(*JOIN_COLUMNS).distinct()
    prior_keys = prior_medication.select(*JOIN_COLUMNS).distinct()

    exposure_rows_with_culture = (
        prior_medication
        .join(cohort_keys, on=JOIN_COLUMNS, how="left_semi")
        .count()
    )

    exposure_rows_without_culture = (
        prior_medication
        .join(cohort_keys, on=JOIN_COLUMNS, how="left_anti")
        .count()
    )

    culture_rows_with_exposure = (
        culture_cohort
        .join(prior_keys, on=JOIN_COLUMNS, how="left_semi")
        .count()
    )

    culture_rows_without_exposure = (
        culture_cohort
        .join(prior_keys, on=JOIN_COLUMNS, how="left_anti")
        .count()
    )

    # Count all joined pairs before applying the eligibility filter.
    matched_pairs = (
        candidates
        .filter(F.col("has_culture_observation"))
        .count()
    )

    unmatched_exposure_rows = (
        candidates
        .filter(~F.col("has_culture_observation"))
        .count()
    )

    eligible_rows = (
        candidates
        .filter(F.col("is_eligible_susceptibility_observation"))
        .count()
    )

    ineligible_rows = (
        candidates
        .filter(~F.col("is_eligible_susceptibility_observation"))
        .count()
    )

    # Publish eligible records only, using the approved Gold schema.
    gold = (
        candidates
        .filter(F.col("is_eligible_susceptibility_observation"))
        .select(
            F.col("anon_id"),
            F.col("encounter_id"),
            F.col("culture_order_id"),
            F.col("medication").alias("prior_medication"),
            F.col("antibiotic_class").alias("prior_antibiotic_class"),
            F.col("subtype").alias("prior_antibiotic_subtype"),
            F.col("days_since_prior_medication"),
            F.col("exposure_timing"),
            F.col("organism"),
            F.col("antibiotic"),
            F.col("susceptibility"),
        )
        .select(*OUTPUT_COLUMNS)
    )

    output_rows = gold.count()

    metrics = {
        "prior_medication_input_rows": prior_rows,
        "class_exposure_input_rows": class_exposure.count(),
        "subtype_exposure_input_rows": subtype_exposure.count(),
        "culture_cohort_input_rows": culture_cohort.count(),
        "classification_reference_rows": classification_reference_rows,
        "classification_reference_unmatched_rows": (
            classification_counts.get("unmapped_medication", 0)
        ),
        "classification_category_mismatch_rows": (
            classification_counts.get("category_mismatch", 0)
        ),
        "classification_missing_medication_name_rows": (
            classification_counts.get("missing_medication_name", 0)
        ),
        "classification_matched_rows": (
            classification_counts.get("matched", 0)
        ),
        "zero_interval_rows": interval_metrics["zero_interval_rows"] or 0,
        "positive_interval_rows": (
            interval_metrics["positive_interval_rows"] or 0
        ),
        "negative_interval_rows": (
            interval_metrics["negative_interval_rows"] or 0
        ),
        "missing_interval_rows": (
            interval_metrics["missing_interval_rows"] or 0
        ),
        "exposure_rows_with_culture": exposure_rows_with_culture,
        "exposure_rows_without_culture": exposure_rows_without_culture,
        "culture_rows_with_exposure": culture_rows_with_exposure,
        "culture_rows_without_exposure": culture_rows_without_exposure,
        "matched_exposure_culture_pairs": matched_pairs,
        "unmatched_exposure_output_rows": unmatched_exposure_rows,
        "eligible_susceptibility_observation_rows": eligible_rows,
        "ineligible_susceptibility_observation_rows": ineligible_rows,
        "output_rows": output_rows,
    }

    metrics["reconciliation_passed"] = all(
        [
            metrics["prior_medication_input_rows"]
            == (
                    metrics["exposure_rows_with_culture"]
                    + metrics["exposure_rows_without_culture"]
            ),

            metrics["culture_cohort_input_rows"]
            == (
                    metrics["culture_rows_with_exposure"]
                    + metrics["culture_rows_without_exposure"]
            ),

            metrics["matched_exposure_culture_pairs"]
            + metrics["unmatched_exposure_output_rows"]
            == (
                    metrics["eligible_susceptibility_observation_rows"]
                    + metrics["ineligible_susceptibility_observation_rows"]
            ),

            metrics["eligible_susceptibility_observation_rows"]
            == metrics["output_rows"],
        ]
    )

    return gold, metrics
