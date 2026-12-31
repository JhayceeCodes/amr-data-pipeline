# Gold Dataset and Metrics Specification

## 1. Purpose

This document defines the analytical datasets, transformations, metrics,
and validation requirements for the Gold layer of the AMR Data Pipeline.

The Gold layer consumes standardized Silver datasets and produces
analysis-ready datasets for querying, reporting, and visualization using
PostgreSQL and Apache Superset.

The current Gold layer contains five implemented analytical datasets:

1.  Antimicrobial susceptibility trends.
2.  Historical microbial resistance patterns.
3.  Prior antibiotic exposure and subsequent resistance.
4.  Prior clinical procedures and susceptibility outcomes.
5.  Prior infection history and subsequent resistance.


The Gold layer must preserve the meaning and grain of source
observations, define metric denominators explicitly, prevent unintended
row multiplication during joins, and document limitations that affect
interpretation.

This document describes the five implemented Gold transformations,
their current output grains, schemas, metrics, and validation requirements.
The deferred susceptibility-comparison objective is documented separately
so that its investigation and rationale remain traceable without presenting
it as an active implementation.

## 2. Architecture and conventions

### 2.1 Data flow

``` text
Bronze CSV snapshots
        |
        v
Silver standardized Parquet datasets
        |
        v
Gold analytical transformations
        |
        +--------------------------+
        |                          |
        v                          v
Gold Parquet datasets       PostgreSQL Gold tables
                                   |
                                   v
                              Apache Superset
```

Gold Parquet datasets provide durable analytical outputs in the data
lake. PostgreSQL provides a queryable serving layer for dashboards and
interactive analysis.

Parquet is the primary persisted Gold output. PostgreSQL loading is a
separate serving step and should be applied to datasets selected for
analytical querying.

### 2.2 Gold design principles

1.  Each Gold dataset must have a documented grain.
2.  Every metric must define its numerator, denominator, inclusion
    criteria, and exclusions.
3.  Observed susceptibility and implied susceptibility must remain
    distinguishable.
4.  Resistance-history observations must not automatically be
    interpreted as current culture resistance results.
5.  Non-unique identifiers must not be treated as unique row-level keys.
6.  One-to-many datasets must be aggregated to the intended join grain
    before being combined with other one-to-many datasets.
7.  Unmatched and ambiguous records must be measured rather than
    silently discarded.
8.  Missing, unavailable, uninterpretable, and literal `"Null"` values
    must be handled consistently.
9.  Metrics must not imply causation where the data supports only
    descriptive or observational analysis.
10. Output row counts, metric counts, and quality checks must be
    traceable to a pipeline run.
11. Exact duplicate removal must be an explicit, dataset-specific
    decision. It must not be applied indiscriminately across all Silver
    or Gold transformations.
12. Observation counts, distinct-order counts, and distinct-patient
    counts must be reported as separate measures.

### 2.3 Source datasets

The five current Gold transformations consume the following Silver
datasets:

| Silver dataset                       | Current analytical use                         |
|:-------------------------------------|:------------------------------------------------|
| `silver_culture_cohort`              | Observed culture and susceptibility analysis    |
| `silver_microbial_resistance`        | Historical resistance observations             |
| `silver_antibiotic_class_exposure`   | Prior antibiotic class exposure                 |
| `silver_antibiotic_subtype_exposure` | Prior antibiotic subtype exposure               |
| `silver_prior_medication`            | Prior medication history                        |
| `silver_prior_infecting_organism`    | Prior infection history                         |
| `silver_prior_procedure`             | Prior procedure history                         |

The following Silver datasets are retained but are not consumed by the
current five Gold transformations:

| Silver dataset | Retained purpose |
|:---|:---|
| `silver_implied_susceptibility` | Source-provided observed and implied susceptibility values for possible future comparison |
| `silver_susceptibility_rules` | Source reference rules associated with susceptibility inference |

The Silver data dictionary defines the expected source columns and
standardized names. Gold transformations must use those names rather
than reintroducing source CSV naming inconsistencies.

## 3. Gold dataset inventory

| Gold dataset                            | Analytical area                          | Implemented grain                                                                                        | Status      |
|:----------------------------------------|:-----------------------------------------|:---------------------------------------------------------------------------------------------------------|:------------|
| `gold_antibiotic_susceptibility_trends` | Susceptibility trends                    | One eligible cohort susceptibility observation                                                          | Implemented |
| `gold_resistance_history`               | Historical resistance                    | One retained source resistance-history observation                                                      | Implemented |
| `gold_antibiotic_exposure_resistance`   | Prior antibiotic exposure and resistance | One prior medication exposure observation paired with one eligible culture susceptibility observation   | Implemented |
| `gold_procedure_susceptibility`         | Prior procedures and susceptibility      | One prior procedure observation paired with one eligible culture susceptibility observation             | Implemented |
| `gold_prior_infection_resistance`       | Prior infection history and resistance   | One prior infection observation paired with one eligible culture susceptibility observation             | Implemented |

All five datasets have implemented transformations, runner scripts, and
passing unit tests. The first two preserve their respective source
observation grains. The other three use explicit exposure-culture,
procedure-culture, and prior-infection-culture pair grains. Their row
counts therefore represent pairs, not distinct patients or culture
observations.

The inventory does not prescribe a separate culture-history summary
dataset. Aggregations may be created later when a specific analytical or
serving requirement justifies them.

The observed-versus-implied susceptibility comparison is not part of the
current Gold inventory. Its investigation is retained in Section 4.6.

### 3.1 Implemented transformation locations

| Gold dataset                            | Transformation module                                                          | Runner script                                                                |
|:----------------------------------------|:-------------------------------------------------------------------------------|:-----------------------------------------------------------------------------|
| `gold_antibiotic_susceptibility_trends` | `src/amr_pipeline/transformations/gold/antimicrobial_susceptibility_trends.py` | `scripts/transformations/transform_gold_antibiotic_susceptibility_trends.py` |
| `gold_resistance_history`               | `src/amr_pipeline/transformations/gold/resistance_history.py`                  | `scripts/transformations/transform_gold_resistance_history.py`               |
| `gold_antibiotic_exposure_resistance`   | `src/amr_pipeline/transformations/gold/antibiotic_exposure_resistance.py`      | `scripts/transformations/transform_gold_antibiotic_exposure_resistance.py`   |
| `gold_procedure_susceptibility`         | `src/amr_pipeline/transformations/gold/procedure_susceptibility.py`            | `scripts/transformations/transform_gold_procedure_susceptibility.py`         |
| `gold_prior_infection_resistance`       | `src/amr_pipeline/transformations/gold/prior_infection_resistance.py`          | `scripts/transformations/transform_gold_prior_infection_resistance.py`       |

## 4. Gold dataset specifications

## 4.1 `gold_antibiotic_susceptibility_trends`

### Purpose

Provide curated, observation-level culture susceptibility records with
temporal attributes for analysing antimicrobial susceptibility patterns
across organisms, antibiotics, culture types, care settings, and study
periods.

The transformation prepares data for trend analysis. It does not itself
calculate aggregated trend statistics, susceptibility percentages, or
rates.

### Source dataset

- `silver_culture_cohort`

### Grain

One retained eligible source susceptibility observation from the cohort
dataset.

The source can contain repeated culture-order, organism, and antibiotic
combinations. These must not be assumed to be duplicates or unique
result keys.

### Implemented schema

| Column               | Type      | Description                                                    |
|:---------------------|:----------|:---------------------------------------------------------------|
| `anon_id`            | string    | De-identified patient identifier                               |
| `encounter_id`       | long      | Patient encounter identifier                                   |
| `culture_order_id`   | long      | Source culture order identifier                                |
| `culture_time`       | timestamp | Jittered culture timestamp                                     |
| `care_setting`       | string    | Source care-setting value                                      |
| `culture_type`       | string    | Culture type                                                   |
| `was_positive`       | boolean   | Source culture-positive indicator                              |
| `organism`           | string    | Organism reported for the culture observation                  |
| `antibiotic`         | string    | Antibiotic associated with the susceptibility observation      |
| `susceptibility`     | string    | Observed susceptibility interpretation                         |
| `culture_year`       | integer   | Year derived from `culture_time`                               |
| `culture_month`      | integer   | Month derived from `culture_time`                              |
| `culture_year_month` | string    | Year-month derived from `culture_time`, formatted as `yyyy-MM` |

### Transformation rules

1.  Require `was_positive`, `organism`, `antibiotic`, `susceptibility`,
    and `culture_time` columns to exist in the Silver input.
2.  Retain records where `was_positive` is true.
3.  Require non-null `organism`, `antibiotic`, and `susceptibility`
    values.
4.  Do not require `culture_time` to be non-null for eligibility. If it
    is null, the derived temporal attributes remain null.
5.  Derive `culture_year`, `culture_month`, and `culture_year_month`
    from `culture_time`.
6.  Preserve the retained source observation grain.
7.  Do not deduplicate repeated observations in this transformation.
8.  Keep the source susceptibility interpretation as recorded; do not
    merge it with implied susceptibility.

### Implemented eligibility condition

A record is eligible when:

- `was_positive = true`;
- `organism` is not null;
- `antibiotic` is not null; and
- `susceptibility` is not null.

### Latest successful run metrics

| Metric                         |    Result |
|:-------------------------------|----------:|
| Input rows                     | 2,241,050 |
| Eligible rows                  | 1,606,582 |
| Excluded rows                  |   634,468 |
| Persisted Gold rows            | 1,606,582 |
| Persisted row-count validation |    Passed |

Run identifier: `ee473223-9a85-4088-9a32-88b4eb820052`

These figures describe the successful run recorded on 13 December 2026.
They are run-specific and should be refreshed when the source snapshot
or transformation changes.

### Proposed analytical metrics

The Gold dataset can support the following downstream aggregations:

- Observation count by organism.
- Observation count by antibiotic.
- Observed susceptibility distribution by organism and antibiotic.
- Susceptibility distribution by culture type and care setting.
- Annual and monthly observation counts.
- Susceptibility category proportions over time, using explicitly
  defined eligible denominators.

For every percentage, publish the numerator and denominator counts. Do
not silently exclude non-standard, unavailable, or uninterpretable
categories.

### Important interpretation limitations

Culture timestamps are jittered in the source dataset. Annual trends may
be explored with an explicit caveat. Monthly trends require caution.
Daily, hourly, or exact-time interpretations should not be made from the
jittered timestamps.

The dataset contains eligible positive-culture susceptibility
observations, not all culture cohort records. Its counts must not be
presented as counts of all cultures, unique patients, or unique culture
orders.

## 4.2 `gold_resistance_history`

### Purpose

Expose historical microbial resistance observations for descriptive
analysis by organism, antibiotic, and the source resistance interval.

### Source dataset

- `silver_microbial_resistance`

### Grain

One retained source resistance-history observation.

The observed combination of `culture_order_id`, `organism`, and
`antibiotic` is not unique. Distinct resistance interval observations
must be preserved.

### Implemented schema

| Column                            | Type      | Description                                           |
|:----------------------------------|:----------|:------------------------------------------------------|
| `anon_id`                         | string    | De-identified patient identifier                      |
| `encounter_id`                    | long      | Patient encounter identifier                          |
| `culture_order_id`                | long      | Source culture order identifier                       |
| `culture_time`                    | timestamp | Jittered culture timestamp                            |
| `antibiotic`                      | string    | Antibiotic associated with the resistance observation |
| `resistance_to_culture_days`      | integer   | Source interval, expressed in days                    |
| `organism`                        | string    | Standardized organism label                           |
| `resistance_interval_year_bucket` | string    | Derived category for the resistance interval          |

### Transformation rules

1.  Preserve the source observation grain and all source rows.
2.  Remove `ZZ` or `ZZZ` prefixes only when they occur at the beginning
    of an organism label.
3.  Apply only the explicitly approved organism corrections:
    - `CHRYSEOMONAS LUTEOLA` → `PSEUDOMONAS LUTEOLA`
    - `NORCARDIA WALLACEI` → `NOCARDIA WALLACEI`
    - `COMOMONAS` → `COMAMONAS`
4.  Apply prefix removal before the approved correction mapping so
    prefixed variants can be standardized.
5.  Preserve the original Silver values in Silver for lineage. The Gold
    output exposes the standardized value as `organism`.
6.  Rename `resistant_time_to_culturetime` to
    `resistance_to_culture_days`.
7.  Retain interval values, including any invalid or unavailable values,
    and classify them rather than silently removing rows.
8.  Do not deduplicate repeated order-organism-antibiotic combinations.
9.  Do not combine these historical observations with cohort
    susceptibility observations without a separately validated matching
    rule.

### Implemented interval buckets

| Condition           | `resistance_interval_year_bucket` |
|:--------------------|:----------------------------------|
| Null interval       | `missing`                         |
| Interval below zero | `invalid_negative_interval`       |
| 0–365 days          | `less_than_1_year`                |
| 366–1,095 days      | `1_to_3_years`                    |
| 1,096–1,826 days    | `3_to_5_years`                    |
| 1,827–3,652 days    | `5_to_10_years`                   |
| Above 3,652 days    | `10_plus_years`                   |

The bucket names are analytical categories. The underlying interval
remains available in days.

### Latest successful run metrics

| Metric                         |    Result |
|:-------------------------------|----------:|
| Input rows                     | 2,161,648 |
| Prefix-affected rows           |    16,516 |
| Correction-affected rows       |        73 |
| Standardized rows              |    16,589 |
| Negative interval rows         |         0 |
| Zero interval rows             |         0 |
| Missing interval rows          |         0 |
| Output rows                    | 2,161,648 |
| Persisted Gold rows            | 2,161,648 |
| Persisted row-count validation |    Passed |

Run identifier: `610f8556-5433-4ce4-881f-69d2b11c8382`

`standardized_rows` counts records whose final organism value differs
from the original value. Prefix-affected and correction-affected counts
describe transformation operations and can overlap; they must not be
added together to derive the standardized-row count.

These figures describe the successful run recorded on 13 December 2026.
They are run-specific and should be refreshed when the source snapshot
or transformation changes.

### Proposed analytical metrics

- Resistance-history observation count.
- Distinct validated orders represented in the resistance-history
  dataset.
- Observation count by standardized organism.
- Observation count by antibiotic.
- Observation count by organism-antibiotic combination.
- Resistance interval distribution, including minimum, maximum, median,
  quartiles, and valid-value count.

These are observation counts, not resistance rates or prevalence
estimates.

### Important interpretation limitations

The source dictionary describes the interval as days between resistance
confirmation and culture order. Retain that source meaning and avoid
extending it to an unsupported clinical interpretation.

The resistance-history table does not, by itself, provide a defensible
denominator of all tested observations. Its row counts must not be used
to calculate resistance prevalence or resistance rates.

## 4.3 `gold_antibiotic_exposure_resistance`

### Purpose

Investigate associations between prior antibiotic exposure and
susceptibility outcomes in subsequent culture observations.

The dataset combines prior medication exposure, antibiotic
classification context, and eligible culture susceptibility
observations. It supports descriptive comparisons across prior
medication, antibiotic class, antibiotic subtype, and exposure interval.

The transformation does not establish that a prior medication caused a
subsequent resistance outcome.

### Source datasets

- `silver_prior_medication`
- `silver_antibiotic_class_exposure`
- `silver_antibiotic_subtype_exposure`
- `silver_culture_cohort`

### Grain

**One row represents one prior medication exposure observation paired
with one eligible culture susceptibility observation within the same
patient, encounter, and culture order.**

The culture linkage uses:

- `anon_id`
- `encounter_id`
- `culture_order_id`

A culture order can contain multiple susceptibility observations, and
multiple prior medication exposure observations can be associated with
the same order. The resulting one-to-many or many-to-many pair structure
is intentional.

Gold row counts therefore represent exposure-culture pairs. They must
not be interpreted as distinct culture observations, culture orders, or
patients.

### Implemented schema

| Column                        | Type    | Description                                               |
|-------------------------------|---------|-----------------------------------------------------------|
| `anon_id`                     | string  | De-identified patient identifier                          |
| `encounter_id`                | long    | Patient encounter identifier                              |
| `culture_order_id`            | long    | Source culture order identifier                           |
| `prior_medication`            | string  | Prior medication associated with the exposure observation |
| `prior_antibiotic_class`      | string  | Classified antibiotic class, when available               |
| `prior_antibiotic_subtype`    | string  | Classified antibiotic subtype, when available             |
| `days_since_prior_medication` | integer | Source interval between prior medication and culture      |
| `exposure_timing`             | string  | Derived exposure interval category                        |
| `organism`                    | string  | Organism reported in the eligible culture observation     |
| `antibiotic`                  | string  | Antibiotic tested in the current culture observation      |
| `susceptibility`              | string  | Observed susceptibility interpretation                    |

Classification attributes are nullable. An exposure is not discarded
solely because its medication classification is unavailable or cannot be
established.

The `antibiotic` column describes the antibiotic tested in the current
culture observation. It is distinct from `prior_antibiotic_class` and
`prior_antibiotic_subtype`, which describe the prior medication
exposure.

### Transformation and eligibility rules

1.  Prior medication observations provide the exposure records.
2.  Antibiotic class and subtype datasets provide classification
    context.
3.  Culture observations are linked using `anon_id`, `encounter_id`, and
    `culture_order_id`.
4.  The transformation retains only eligible culture susceptibility
    observations in the Gold output.
5.  Eligibility requires:
    - `was_positive = true`;
    - `organism` is not null;
    - `antibiotic` is not null; and
    - `susceptibility` is not null.
6.  `was_positive`, `culture_time`, `care_setting`, and `culture_type`
    are used where needed during transformation and validation but are
    not included in the current Gold output schema.
7.  Prior medication observations with zero-day intervals are retained.
8.  Prior medication observations with negative or missing intervals are
    profiled and categorized; they are not silently removed from the
    source-level interval metrics.
9.  Classification fields remain null when classification is unavailable
    or does not pass the transformation’s classification checks.
10. Repeated prior medication observations and repeated culture
    susceptibility observations are preserved at the exposure-culture
    pair grain. They must not be deduplicated merely because they share
    the same culture order.

### Exposure timing categories

| Value                | Meaning                                  |
|----------------------|------------------------------------------|
| `zero_day_interval`  | The source interval is zero days         |
| `prior_day_exposure` | The source interval is greater than zero |
| `negative_interval`  | The source interval is below zero        |
| `unknown_interval`   | The source interval is null              |

These categories describe the recorded interval. The precise clinical
meaning of a zero-day interval should be interpreted in accordance with
the source documentation.

### Classification and relationship considerations

The prior medication, class exposure, and subtype exposure datasets were
profiled before implementation.

The profiling established that:

- `silver_prior_medication` contains 5,861,770 observations.
- `silver_antibiotic_class_exposure` contains 5,402,486 observations.
- `silver_antibiotic_subtype_exposure` contains 5,402,486 observations.
- The 5,402,486 positive-interval prior medication observations matched
  the class and subtype exposure datasets on the profiled shared
  observation attributes.
- The remaining 459,284 prior medication observations had zero-day
  intervals and were absent from the class and subtype exposure
  datasets.
- Class and subtype exposure datasets matched exactly in the profiling
  comparison.
- Each observed subtype mapped to exactly one antibiotic class.

These findings support retaining zero-day prior medication observations
even when class or subtype classification is unavailable. Classification
must not be inferred solely from a medication name unless the mapping is
validated and unambiguous under the implemented rules.

### Implemented metrics

The transformation reports the following metrics:

| Metric                                        | Definition                                                                                                                                                              |
|-----------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `prior_medication_input_rows`                 | Number of input prior medication observations                                                                                                                           |
| `class_exposure_input_rows`                   | Number of input class exposure observations                                                                                                                             |
| `subtype_exposure_input_rows`                 | Number of input subtype exposure observations                                                                                                                           |
| `culture_cohort_input_rows`                   | Number of input culture cohort observations                                                                                                                             |
| `classification_reference_rows`               | Number of rows in the classification reference used by the transformation                                                                                               |
| `classification_reference_unmatched_rows`     | Prior medication observations without a matching classification reference                                                                                               |
| `classification_category_mismatch_rows`       | Observations whose medication category does not agree with the classification reference                                                                                 |
| `classification_missing_medication_name_rows` | Prior medication observations without a usable medication name                                                                                                          |
| `classification_matched_rows`                 | Prior medication observations with a successful classification match                                                                                                    |
| `zero_interval_rows`                          | Prior medication observations with a zero-day interval                                                                                                                  |
| `positive_interval_rows`                      | Prior medication observations with a positive interval                                                                                                                  |
| `negative_interval_rows`                      | Prior medication observations with a negative interval                                                                                                                  |
| `missing_interval_rows`                       | Prior medication observations with a null interval                                                                                                                      |
| `exposure_rows_with_culture`                  | Exposure observations linked to at least one culture observation                                                                                                        |
| `exposure_rows_without_culture`               | Exposure observations without a linked culture observation                                                                                                              |
| `culture_rows_with_exposure`                  | Culture observations linked to at least one exposure observation                                                                                                        |
| `culture_rows_without_exposure`               | Culture observations without a linked exposure observation                                                                                                              |
| `matched_exposure_culture_pairs`              | Exposure-culture candidate pairs produced by the culture linkage                                                                                                        |
| `unmatched_exposure_output_rows`              | Exposure-side rows without a matching culture observation                                                                                                               |
| `eligible_susceptibility_observation_rows`    | Joined exposure-culture candidates that satisfy the susceptibility eligibility condition                                                                                |
| `ineligible_susceptibility_observation_rows`  | Joined candidates excluded from Gold because they do not produce an eligible susceptibility observation, including exposure rows without a matching culture observation |
| `output_rows`                                 | Number of rows returned by the Gold transformation                                                                                                                      |

The `ineligible_susceptibility_observation_rows` metric is an exclusion
count across the transformation’s candidate population. It can include
exposures without a matching culture observation, not only matched
culture observations with incomplete susceptibility fields. Interpret it
together with `matched_exposure_culture_pairs`,
`unmatched_exposure_output_rows`, and
`eligible_susceptibility_observation_rows`.

The metrics are transformation-level counts. They do not all share the
same grain: some describe source observations, some describe linked
candidate pairs, and others describe the final Gold output. Their
denominators must therefore be selected according to the specific
analysis.

### Output validation requirements

The implemented tests verify, among other behaviours:

- The output contains exactly the approved 11 columns.
- Only eligible susceptibility observations are published.
- Zero-day intervals are retained.
- Negative and missing intervals are accounted for in interval metrics.
- Multiple culture susceptibility observations for one order are
  preserved.
- Repeated prior medication observations are not deduplicated.
- Missing or unmapped medication classification does not by itself
  exclude an otherwise eligible exposure-culture pair.
- Exposures without a culture observation do not appear in Gold.
- Ambiguous classification mappings and category inconsistencies are
  rejected by the transformation.
- Empty inputs produce an empty output and zero-valued metrics.
- Source counts and output counts are reported.

The automated unit test suite for this transformation is passing.

### Analytical considerations

The dataset supports:

- Exposure observation counts by prior medication.
- Exposure observation counts by antibiotic class and subtype.
- Distinct culture orders represented by eligible exposure-culture
  pairs.
- Susceptibility distributions across prior antibiotic classes.
- Susceptibility distributions across prior antibiotic subtypes.
- Comparisons across zero-day and positive prior medication intervals.
- Comparisons by current culture organism and tested antibiotic.
- Assessment of exposure-to-culture linkage coverage.

For culture-level susceptibility distributions, use distinct eligible
culture observations rather than raw Gold row counts. For exposure-level
analysis, use the exposure-culture pair grain and state the denominator
explicitly.

Repeated exposure-culture pairs are not independent patient-level
observations. Analyses should account for repeated observations within
culture orders, encounters, and patients where appropriate.

### Limitations and interpretation

- The pair grain intentionally repeats a culture observation when
  multiple prior medication exposure observations are linked to it.
- Raw Gold row counts must not be described as distinct culture
  observations or patient counts.
- Classification attributes can be unavailable while the eligible
  exposure-culture pair remains in Gold.
- Zero-day intervals are retained, but their precise clinical meaning
  depends on source documentation.
- Culture timestamps are jittered in the source dataset. Temporal
  analyses must account for this limitation.
- An observed association between prior medication exposure and
  susceptibility does not establish causation.
- Eligibility filtering means this Gold dataset is not a complete
  representation of all culture cohort observations.

## 4.4 `gold_procedure_susceptibility`

### Purpose

Investigate associations between prior clinical procedures and
susceptibility outcomes in eligible culture observations.

The transformation is descriptive and observational. It does not
establish that a procedure caused a susceptibility outcome.

### Source datasets

- `silver_culture_cohort`
- `silver_prior_procedure`

### Implemented grain

**One prior procedure observation paired with one eligible culture
susceptibility observation within the same patient, encounter, and
culture order.**

The linkage uses `anon_id`, `encounter_id`, and `culture_order_id`.
Multiple procedures and multiple susceptibility observations can occur
within one order. The resulting pair structure is intentional.

The transformation uses an inner join. Only matched procedure-culture
pairs are published. Eligible culture observations without a matching
procedure remain represented in transformation metrics, not in the Gold
output.

### Implemented schema

| Column                         | Type    | Description                                           |
|:-------------------------------|:--------|:------------------------------------------------------|
| `anon_id`                      | string  | De-identified patient identifier                      |
| `encounter_id`                 | long    | Patient encounter identifier                          |
| `culture_order_id`             | long    | Source culture order identifier                       |
| `procedure_name`               | string  | Standardized prior procedure name                     |
| `days_since_prior_procedure`   | integer | Source interval associated with the prior procedure  |
| `organism`                     | string  | Organism reported in the eligible culture observation |
| `antibiotic`                   | string  | Antibiotic tested in the current culture observation  |
| `susceptibility`               | string  | Observed susceptibility interpretation                |
| `culture_type`                 | string  | Culture type                                           |
| `care_setting`                 | string  | Source care-setting value                              |

`culture_time` and `was_positive` are used for eligibility and processing
but are not included in the output schema. Culture eligibility requires
`was_positive = true` and non-null `organism`, `antibiotic`, and
`susceptibility`.

The transformation standardizes the known procedure labels
`mechvent` to `mechanical_ventilation` and `cvc` to
`central_venous_catheter`. Other procedure labels are lowercased and
trimmed.

### Implemented relationship and validation metrics

The transformation reports source row counts, distinct procedure order
keys, eligible and ineligible culture susceptibility observations,
eligible culture observations with and without procedures, matched
procedure-culture pairs, expected output rows, actual output rows, and
reconciliation results.

The successful run recorded:

| Metric | Result |
|:--|--:|
| Cohort input rows | 2,241,050 |
| Procedure input rows | 1,664,615 |
| Distinct procedure order keys | 251,759 |
| Eligible susceptibility observations | 1,606,582 |
| Ineligible susceptibility observations | 634,468 |
| Eligible culture observations with procedures | 595,027 |
| Eligible culture observations without procedures | 1,011,555 |
| Matched procedure-culture pairs | 3,686,872 |
| Persisted Gold rows | 3,686,872 |
| Reconciliation and persistence validation | Passed |

Run identifier: `82efb5eb-dbf8-4a5a-b81b-8c7802984b0a`

The metrics above are specific to the recorded source snapshot and run.

### Analytical considerations and limitations

- Gold row counts represent procedure-culture pairs, not distinct
  procedures, culture observations, orders, or patients.
- The inner join excludes eligible culture observations without a
  matching procedure from the output. Use the relationship metrics when
  describing linkage coverage.
- The interval is retained in days; do not infer more precise clinical
  timing than the source supports.
- Repeated pairs are not independent patient-level observations.
- Results describe associations and must not be interpreted as causal
  effects.

## 4.5 `gold_prior_infection_resistance`

### Purpose

Investigate relationships between prior infection history and subsequent
eligible culture susceptibility observations.

Prior organisms and organisms identified in the current culture remain
separate attributes.

### Source datasets

- `silver_culture_cohort`
- `silver_prior_infecting_organism`

### Implemented grain

**One prior-infection observation paired with one eligible culture
susceptibility observation within the same patient, encounter, and
culture order.**

The linkage uses `anon_id`, `encounter_id`, and `culture_order_id`.
Repeated prior-infection observations and multiple susceptibility
observations within an order are preserved at this pair grain.

Only matched prior-infection/culture pairs are published. Prior-infection
observations without an eligible culture and eligible culture observations
without a prior-infection match are accounted for in metrics rather than
published as unmatched output rows.

### Implemented schema

| Column                         | Type    | Description                                            |
|:-------------------------------|:--------|:-------------------------------------------------------|
| `anon_id`                      | string  | De-identified patient identifier                       |
| `encounter_id`                 | long    | Patient encounter identifier                           |
| `culture_order_id`             | long    | Source culture order identifier                        |
| `prior_organism`               | string  | Previously recorded infecting organism                 |
| `days_since_prior_infection`   | integer | Source interval associated with the prior infection   |
| `organism`                     | string  | Organism reported in the current eligible culture      |
| `antibiotic`                   | string  | Antibiotic tested in the current culture observation   |
| `susceptibility`               | string  | Observed susceptibility interpretation                 |
| `culture_type`                 | string  | Culture type                                            |
| `care_setting`                 | string  | Source care-setting value                               |

Culture eligibility requires `was_positive = true` and non-null
`organism`, `antibiotic`, and `susceptibility`. `culture_time` and
`was_positive` are not included in the final output schema.

### Implemented relationship and validation metrics

The transformation reports source row counts, eligible and ineligible
culture observations, prior-infection observations with and without an
eligible culture, eligible culture observations with and without prior
infection, expected output rows, actual output rows, and reconciliation
results.

The successful run recorded:

| Metric | Result |
|:--|--:|
| Prior-infection input rows | 1,083,739 |
| Cohort input rows | 2,241,050 |
| Eligible susceptibility observations | 1,606,582 |
| Ineligible susceptibility observations | 634,468 |
| Prior-infection observations with eligible culture | 360,850 |
| Prior-infection observations without eligible culture | 722,889 |
| Eligible culture observations with prior infection | 806,803 |
| Eligible culture observations without prior infection | 799,779 |
| Matched prior-infection-culture pairs | 5,775,449 |
| Persisted Gold rows | 5,775,449 |
| Reconciliation and persistence validation | Passed |

Run identifier: `e134ac7e-de7f-4c6d-8685-8ef6407f0fdd`

The metrics above are specific to the recorded source snapshot and run.

### Analytical considerations and limitations

- `prior_organism` describes historical infection context; it must not
  be substituted for the organism identified in the current culture.
- Gold row counts represent prior-infection-culture pairs, not distinct
  patients, orders, or culture observations.
- The inner join means unmatched prior-infection observations and
  eligible cultures without prior infection are not present in the Gold
  output. Their counts remain available in the transformation metrics.
- Repeated pairs are not independent patient-level observations.
- Findings are observational associations, not evidence of causation.

## 4.6 Deferred objective: observed versus implied susceptibility

A sixth Gold dataset, `gold_susceptibility_comparison`, was considered
for comparing observed susceptibility interpretations with the
source-provided `implied_susceptibility` values. This objective is
currently **deferred and is not part of the five implemented Gold
datasets**.

The investigation identified material limitations in the source
relationships:

- The implied-susceptibility source does not have a simple one-to-one
  relationship with cohort observations at the candidate
  organism-antibiotic observation grain.
- Matching by patient, encounter, and culture order alone creates
  substantial join fanout.
- Matching by patient, encounter, culture order, organism, and antibiotic
  still produces candidate multiplicity and unmatched observations.
- The susceptibility-rules reference contains 49 rows but only 48
  distinct organism-antibiotic keys. The `Acinetobacter` /
  `Meropenem` combination has two different rule values.
- Exact organism-antibiotic key matching between the rules reference and
  the cohort or implied-susceptibility dataset produced no matches.
  Diagnostic `lower(trim())` matching produced only limited coverage.

These findings do not establish that the source data is unusable. They
do mean that a defensible matching and rule-interpretation strategy has
not been established. Implementing a Gold comparison now would risk
introducing arbitrary matches or unsupported inference logic.

The following Silver datasets are intentionally retained for possible
future investigation:

- `silver_implied_susceptibility`
- `silver_susceptibility_rules`

Their schemas and source meanings remain documented in the Silver data
dictionary. Retaining them does not imply that they are currently used
by a Gold transformation.

Reconsider this objective only when a validated matching strategy,
ambiguity policy, and interpretation of the source rules can be
established. Until then, do not publish observed-versus-implied agreement
metrics or treat the rules reference as a comprehensive mapping.

## 5. Metric definitions and denominator policy

### 5.1 Required metric metadata

Every published metric must have a documented definition containing:

| Attribute              | Requirement                                       |
|:-----------------------|:--------------------------------------------------|
| Metric name            | Stable, descriptive name                          |
| Business definition    | What the metric measures                          |
| Source dataset         | Dataset or datasets used                          |
| Grain                  | Unit represented by each input observation        |
| Numerator              | Count or value in the numerator, if applicable    |
| Denominator            | Eligible population for a percentage or rate      |
| Inclusion rules        | Records included in the metric                    |
| Exclusion rules        | Records excluded and why                          |
| Missing-value handling | How null and non-interpretable values are handled |
| Deduplication policy   | Any deduplication applied before calculation      |
| Validation             | Checks required before publishing                 |
| Interpretation limits  | What the metric does not establish                |

### 5.2 Observation counts versus entity counts

The following are different measures and must be labelled separately:

- Number of source observations.
- Number of distinct culture orders.
- Number of distinct encounters.
- Number of distinct de-identified patients.
- Number of distinct organisms.
- Number of distinct antibiotics.

A count of result rows must not be described as a patient count or
culture-order count.

### 5.3 Percentages and rates

A percentage is only meaningful when the eligible denominator is
explicitly defined.

For susceptibility distributions, report the number of interpretable
observations and the number of unavailable or uninterpretable
observations.

Do not exclude categories silently. If a metric excludes a category,
publish the exclusion rule and the resulting denominator.

### 5.4 Resistance-rate restrictions

The `silver_microbial_resistance` dataset contains resistance-history
observations. It does not, by itself, establish the total number of
tested observations needed to calculate a resistance rate.

Therefore:

- Do not calculate a resistance rate using resistance-history row counts
  alone.
- Do not label resistance-history observation counts as resistance
  prevalence.
- Any future resistance-rate metric must be based on a validated set of
  tested observations, a defensible definition of a resistant result,
  and a clearly documented denominator.
- Such a metric must be added only after its analytical basis has been
  verified.

### 5.5 Exact duplicate policy

Exact duplicate removal is distinct from business-key deduplication.

- An exact duplicate has identical values across all source columns
  being considered.
- A business-key duplicate shares selected identifiers but may differ in
  other attributes and may represent a distinct observation.

Exact duplicate removal must be assessed and documented separately for
each dataset. It must not be assumed that every repeated business-key
combination is a duplicate.

For each dataset considered for exact duplicate removal, profile and
record:

- Input row count.
- Exact duplicate row count.
- Rows removed, if removal is approved.
- Output row count.
- Columns used to define exact equality.
- Whether removal is enabled.
- The rationale and validation evidence for the decision.

The prior medication transformation already applies exact source-row
deduplication. Other Silver transformations should be profiled before
any deduplication behaviour is introduced. Preserve distinct event
observations, intervals, and source attributes.

## 6. Join strategy and fanout prevention

### 6.1 General rule

Before joining datasets, establish the grain and uniqueness properties
of both sides of the join.

The same `culture_order_id` can occur in multiple rows within the cohort
and in multiple rows within exposure or history datasets.

A join on `culture_order_id` alone can therefore multiply observations.

### 6.2 Required aggregation pattern

For the antibiotic exposure, procedure, and prior-infection analytical
datasets, the appropriate pattern depends on the selected analytical
grain:

``` text
Culture cohort observations
        |
        v
Validate culture observation / order identity
        |
        +-----------------------------------+
        |                 |                 |
        v                 v                 v
Antibiotic exposure   Prior procedures   Prior infections
        |                 |                 |
        v                 v                 v
Profile and validate  Profile and       Profile and
relationship          validate          validate
        |              relationship      relationship
        v                 |                 |
Aggregate or model    Aggregate or      Aggregate or
at selected grain    model at grain    model at grain
        |                 |                 |
        +-----------------+-----------------+
                          |
                          v
             Join only after grain and
             cardinality are established
```

For susceptibility comparison, observed and implied records require
their own matching and ambiguity analysis. Do not apply an arbitrary
aggregation that hides multiple possible matches.

### 6.3 Join validation requirements

For every join:

1.  Validate the proposed join keys.
2.  Count duplicate keys on each side.
3.  Determine whether the relationship is one-to-one, one-to-many,
    many-to-one, or many-to-many.
4.  Compare row counts before and after the join.
5.  Measure unmatched records on each side.
6.  Investigate unexpected row multiplication.
7.  Preserve unmatched source observations where required.
8.  Record the join validation results.

A many-to-many join is not necessarily invalid, but it must not occur
accidentally or be treated as a simple record match.

## 7. Data-quality checks for Gold outputs

### 7.1 Schema checks

- Output columns match the approved Gold schema.
- Required columns exist.
- Logical data types are correct.
- Derived fields have documented definitions.
- No unintended source columns or duplicate column names are introduced.

### 7.2 Grain checks

- `gold_antibiotic_susceptibility_trends` preserves its eligible
  cohort observation grain.
- `gold_resistance_history` preserves its source resistance-history
  observation grain.
- `gold_antibiotic_exposure_resistance` uses its approved, documented
  analytical grain.
- `gold_procedure_susceptibility` uses its approved, documented
  analytical grain.
- `gold_prior_infection_resistance` uses its approved, documented
  analytical grain.

### 7.3 Reconciliation checks

For observation-preserving Gold datasets:

- Compare source Silver row counts with Gold row counts.
- Explain any differences caused by approved filtering or deduplication.
- Verify that no rows are lost because of an unintended inner join.
- Verify that no rows are duplicated because of join fanout.

For analytical datasets involving joins:

- Compare the number of eligible source observations with the number
  represented in the output.
- Confirm that each aggregated child dataset contains no more than one
  row per intended join key where that is a design requirement.
- Verify unmatched and ambiguous record counts.
- Validate output counts against independently computed source and join
  metrics.

### 7.4 Metric checks

- Numerators and denominators are non-negative.
- Numerators do not exceed their applicable denominators for ordinary
  subset-based percentages.
- Percentages are calculated using the documented eligible population.
- Missing and uninterpretable values are accounted for.
- Distinct-order counts use the validated order key.
- Resistance-history observation counts are not presented as resistance
  rates.
- Observed and implied susceptibility remain distinguishable in Silver.
- Exact duplicate removals reconcile with input and output counts.

### 7.5 Run traceability

For every Gold transformation, record:

- Pipeline run identifier.
- Execution timestamp.
- Input dataset names.
- Input row counts.
- Output dataset name.
- Output row count.
- Transformation version or code revision, where available.
- Data-quality results.
- Join validation results, where applicable.
- Failure details, if the transformation fails.

## 8. PostgreSQL and Parquet serving strategy

### 8.1 Parquet outputs

Write Gold outputs to documented Parquet paths.

Requirements:

- Use consistent naming conventions.
- Preserve the intended logical schema.
- Make writes reproducible for the same input snapshot and
  transformation version.
- Avoid exposing partially written outputs as successful runs.
- Record the output location and row count in run metadata.

### 8.2 PostgreSQL outputs

Load selected Gold datasets into PostgreSQL tables for analytical
queries and Superset dashboards.

Requirements:

- Use stable, documented table names.
- Define indexes based on actual query patterns.
- Apply primary-key constraints only where the row grain and key
  uniqueness have been validated.
- Avoid imposing false uniqueness constraints on source identifiers.
- Ensure that each published table corresponds to an approved Gold
  transformation.
- Validate row counts and schema after loading.

Not every Gold Parquet dataset must automatically be loaded into
PostgreSQL. Select serving tables according to dashboard and query
requirements.

### 8.3 Consistency between serving outputs

Parquet and PostgreSQL outputs must derive from the same approved
transformation logic.

After a successful load:

- Compare output row counts.
- Compare expected schemas.
- Validate key metrics on both outputs.
- Record the publication status of each output.

A successful Parquet write does not imply that the PostgreSQL load
succeeded, and vice versa.

## 9. Dashboard-oriented analytical questions

The Gold layer should support the following descriptive and
observational questions.

### Antimicrobial susceptibility trends

- How many eligible culture susceptibility observations are present?
- What is the observed susceptibility distribution by organism and
  antibiotic?
- How do susceptibility observations vary by culture type and care
  setting?
- How do observed susceptibility distributions change across study
  years?
- How many observations have unavailable or uninterpretable
  susceptibility?

### Historical resistance patterns

- How many resistance-history observations are recorded?
- Which organisms and antibiotics have the most recorded observations?
- How many distinct validated culture orders are associated with the
  observations?
- What is the distribution of the resistance interval field?

### Prior antibiotic exposure and resistance

- How many antibiotic class, subtype, and prior medication observations
  are recorded?
- Which classes and subtypes occur most frequently in the recorded
  exposure data?
- How do subsequent culture resistance or susceptibility outcomes vary
  across eligible exposure groups?
- What are the interval distributions after interval semantics are
  verified?

### Prior procedures and susceptibility

- How many culture observations have linked prior procedure records?
- How do susceptibility outcomes vary across recorded procedures or
  validated procedure categories?
- What are the outcome patterns across validated procedure-to-culture
  intervals?

### Prior infection history and resistance

- How many culture observations have linked prior-infection records?
- Which prior organisms occur most frequently?
- How do subsequent resistance observations vary by prior organism?
- What are the outcome patterns across validated prior-infection
  intervals?

The observed-versus-implied susceptibility comparison is deferred and
is not currently a Gold dashboard objective. The related Silver source
datasets are retained for possible future investigation.

These questions are descriptive or observational. Any analysis of
associations between prior exposures and susceptibility outcomes
requires an explicit analytical design, validated linkage, and careful
interpretation of limitations.

## 10. Implementation status and next steps

The five Gold transformations in the inventory have been implemented.
Their transformation modules, runner scripts, schemas, grains, and
validation expectations are documented in this specification.

The five Gold transformations and the end-to-end Airflow orchestration
have been implemented. The remaining project activities are focused on
maintaining the pipeline and operationalizing its analytical outputs
rather than expanding the current Gold inventory:

1. Maintain the five implemented transformations and their automated
   schema, grain, and reconciliation tests.
2. Maintain the Airflow DAG, task dependencies, retries, and failure
   handling as the pipeline evolves.
3. Load selected Gold Parquet outputs into PostgreSQL where required for
   analytical querying.
4. Validate PostgreSQL schemas, row counts, and key metrics against the
   corresponding Parquet outputs.
5. Connect Apache Superset to the approved PostgreSQL tables and document
   published dashboard metrics, filters, and analytical limitations.

The observed-versus-implied susceptibility comparison remains deferred.
The implied-susceptibility and rules datasets remain available in Silver
but are not required by the current five-dataset Gold scope.

Do not start dashboard metric interpretation until the corresponding
Gold schema, grain, and join validation checks pass.

## 11. Outstanding decisions

The following decisions remain subject to validation or implementation:

1. The definitive culture-order business key and whether a stable
   surrogate key is required for downstream serving.
2. The PostgreSQL schemas, table names, and indexes appropriate for
   actual analytical query patterns.
3. Which Gold Parquet datasets should be exposed through PostgreSQL.
4. The level of run-level observability and operational monitoring
   required as the orchestrated pipeline is maintained.
5. The appropriate denominator for any future resistance-rate
   calculation.
6. Dataset-specific exact duplicate handling decisions if source
   snapshots or transformation policies change.
7. A validated matching strategy and rule-interpretation policy if the
   deferred observed-versus-implied susceptibility objective is
   reconsidered.

The deferred comparison must not block delivery of the current five Gold
datasets.

## 12. Completion criteria

The Gold layer is ready for analytical use when:

- Each of the five current Gold datasets has an approved schema and
  documented grain.
- Source relationships and join keys have been validated.
- Join fanout is prevented or explicitly justified.
- Metric definitions, numerators, denominators, and exclusions are
  documented.
- Missing and uninterpretable values are handled consistently.
- Observation counts and distinct entity counts are clearly
  distinguished.
- Exact duplicate policies are explicit and supported by profiling.
- No resistance rate is published without a defensible denominator.
- Source and output row counts reconcile with documented
  transformations.
- Automated data-quality and metric tests pass.
- Parquet and PostgreSQL outputs are consistent for datasets served
  through PostgreSQL.
- Pipeline runs and output versions are traceable.
- Analytical limitations are documented for downstream users.
