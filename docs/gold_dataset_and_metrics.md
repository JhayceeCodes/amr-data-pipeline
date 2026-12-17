# Gold Dataset and Metrics Specification

## 1. Purpose

This document defines the analytical datasets, transformations, metrics,
and validation requirements for the Gold layer of the AMR Data Pipeline.

The Gold layer consumes standardized Silver datasets and produces
analysis-ready datasets for querying, reporting, and visualization using
PostgreSQL and Apache Superset.

The current Gold roadmap focuses on six analytical areas:

1.  Antimicrobial susceptibility trends.
2.  Historical microbial resistance patterns.
3.  Prior antibiotic exposure and subsequent resistance.
4.  Prior clinical procedures and susceptibility outcomes.
5.  Prior infection history and subsequent resistance.
6.  Agreement between observed and implied susceptibility.

The Gold layer must preserve the meaning and grain of source
observations, define metric denominators explicitly, prevent unintended
row multiplication during joins, and document limitations that affect
interpretation.

This document distinguishes implemented transformations from proposed
analytical datasets. Proposed joins, metrics, and relationships must not
be treated as validated until the relevant profiling and tests have been
completed.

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

Gold transformations consume the following Silver datasets:

  --------------------------------------------------------------------------
  Silver dataset                         Intended analytical use
  -------------------------------------- -----------------------------------
  `silver_culture_cohort`                Observed culture and susceptibility
                                         analysis

  `silver_implied_susceptibility`        Source-provided implied
                                         susceptibility

  `silver_susceptibility_rules`          Reference information about
                                         susceptibility inference rules

  `silver_microbial_resistance`          Historical resistance observations

  `silver_antibiotic_class_exposure`     Prior antibiotic class exposure

  `silver_antibiotic_subtype_exposure`   Prior antibiotic subtype exposure

  `silver_prior_medication`              Prior medication history

  `silver_prior_infecting_organism`      Prior infection history

  `silver_prior_procedure`               Prior procedure history
  --------------------------------------------------------------------------

The Silver data dictionary defines the expected source columns and
standardized names. Gold transformations must use those names rather
than reintroducing source CSV naming inconsistencies.

## 3. Gold dataset inventory

  -----------------------------------------------------------------------------------------------------
  Gold dataset                                 Analytical area   Intended grain       Status
  -------------------------------------------- ----------------- -------------------- -----------------
  `gold_antimicrobial_susceptibility_trends`   Culture and       One retained         Implemented
                                               susceptibility    eligible cohort      
                                               trends            susceptibility       
                                                                 observation          

  `gold_resistance_history`                    Historical        One retained source  Implemented
                                               resistance        resistance-history   
                                               patterns          observation          

  `gold_antibiotic_exposure_resistance`        Prior antibiotic  To be defined after  Proposed
                                               exposure and      profiling and join   
                                               resistance        design               

  `gold_procedure_susceptibility`              Prior procedures  To be defined after  Proposed
                                               and               profiling and join   
                                               susceptibility    design               

  `gold_prior_infection_resistance`            Prior infection   To be defined after  Proposed
                                               history and       profiling and join   
                                               resistance        design               

  `gold_susceptibility_comparison`             Observed versus   Validated matched or Proposed
                                               implied           retained cohort      
                                               susceptibility    observation, with    
                                                                 match status         
  -----------------------------------------------------------------------------------------------------

The first two datasets have been implemented as observation-level Gold
transformations. The remaining four are analytical datasets whose final
grain, joins, and metric definitions must be established before
implementation.

The inventory does not prescribe a separate culture-history summary
dataset. Aggregations may be created later when a specific analytical or
serving requirement justifies them.

### 3.1 Implemented transformation locations

  ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
  Gold dataset                                 Transformation module                                                            Runner script
  -------------------------------------------- -------------------------------------------------------------------------------- ---------------------------------------------------------------------------------
  `gold_antimicrobial_susceptibility_trends`   `src/amr_pipeline/transformations/gold/antimicrobial_susceptibility_trends.py`   `scripts/transformations/transform_gold_antimicrobial_susceptibility_trends.py`

  `gold_resistance_history`                    `src/amr_pipeline/transformations/gold/resistance_history.py`                    `scripts/transformations/transform_gold_resistance_history.py`
  ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

## 4. Gold dataset specifications

## 4.1 `gold_antimicrobial_susceptibility_trends`

### Purpose

Provide curated, observation-level culture susceptibility records with
temporal attributes for analysing antimicrobial susceptibility patterns
across organisms, antibiotics, culture types, care settings, and study
periods.

The transformation prepares data for trend analysis. It does not itself
calculate aggregated trend statistics, susceptibility percentages, or
rates.

### Source dataset

-   `silver_culture_cohort`

### Grain

One retained eligible source susceptibility observation from the cohort
dataset.

The source can contain repeated culture-order, organism, and antibiotic
combinations. These must not be assumed to be duplicates or unique
result keys.

### Implemented schema

  -----------------------------------------------------------------------
  Column                  Type                    Description
  ----------------------- ----------------------- -----------------------
  `anon_id`               string                  De-identified patient
                                                  identifier

  `encounter_id`          long                    Patient encounter
                                                  identifier

  `culture_order_id`      long                    Source culture order
                                                  identifier

  `culture_time`          timestamp               Jittered culture
                                                  timestamp

  `care_setting`          string                  Source care-setting
                                                  value

  `culture_type`          string                  Culture type

  `was_positive`          boolean                 Source culture-positive
                                                  indicator

  `organism`              string                  Organism reported for
                                                  the culture observation

  `antibiotic`            string                  Antibiotic associated
                                                  with the susceptibility
                                                  observation

  `susceptibility`        string                  Observed susceptibility
                                                  interpretation

  `culture_year`          integer                 Year derived from
                                                  `culture_time`

  `culture_month`         integer                 Month derived from
                                                  `culture_time`

  `culture_year_month`    string                  Year-month derived from
                                                  `culture_time`,
                                                  formatted as `yyyy-MM`
  -----------------------------------------------------------------------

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

-   `was_positive = true`;
-   `organism` is not null;
-   `antibiotic` is not null; and
-   `susceptibility` is not null.

### Latest successful run metrics

  Metric                                Result
  -------------------------------- -----------
  Input rows                         2,241,050
  Eligible rows                      1,606,582
  Excluded rows                        634,468
  Persisted Gold rows                1,606,582
  Persisted row-count validation        Passed

Run identifier: `ee473223-9a85-4088-9a32-88b4eb820052`

These figures describe the successful run recorded on 13 December 2026.
They are run-specific and should be refreshed when the source snapshot
or transformation changes.

### Proposed analytical metrics

The Gold dataset can support the following downstream aggregations:

-   Observation count by organism.
-   Observation count by antibiotic.
-   Observed susceptibility distribution by organism and antibiotic.
-   Susceptibility distribution by culture type and care setting.
-   Annual and monthly observation counts.
-   Susceptibility category proportions over time, using explicitly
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

-   `silver_microbial_resistance`

### Grain

One retained source resistance-history observation.

The observed combination of `culture_order_id`, `organism`, and
`antibiotic` is not unique. Distinct resistance interval observations
must be preserved.

### Implemented schema

  -----------------------------------------------------------------------------------
  Column                              Type                    Description
  ----------------------------------- ----------------------- -----------------------
  `anon_id`                           string                  De-identified patient
                                                              identifier

  `encounter_id`                      long                    Patient encounter
                                                              identifier

  `culture_order_id`                  long                    Source culture order
                                                              identifier

  `culture_time`                      timestamp               Jittered culture
                                                              timestamp

  `antibiotic`                        string                  Antibiotic associated
                                                              with the resistance
                                                              observation

  `resistance_to_culture_days`        integer                 Source interval,
                                                              expressed in days

  `organism`                          string                  Standardized organism
                                                              label

  `resistance_interval_year_bucket`   string                  Derived category for
                                                              the resistance interval
  -----------------------------------------------------------------------------------

### Transformation rules

1.  Preserve the source observation grain and all source rows.
2.  Remove `ZZ` or `ZZZ` prefixes only when they occur at the beginning
    of an organism label.
3.  Apply only the explicitly approved organism corrections:
    -   `CHRYSEOMONAS LUTEOLA` → `PSEUDOMONAS LUTEOLA`
    -   `NORCARDIA WALLACEI` → `NOCARDIA WALLACEI`
    -   `COMOMONAS` → `COMAMONAS`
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

  Condition             `resistance_interval_year_bucket`
  --------------------- -----------------------------------
  Null interval         `missing`
  Interval below zero   `invalid_negative_interval`
  0--365 days           `less_than_1_year`
  366--1,095 days       `1_to_3_years`
  1,096--1,826 days     `3_to_5_years`
  1,827--3,652 days     `5_to_10_years`
  Above 3,652 days      `10_plus_years`

The bucket names are analytical categories. The underlying interval
remains available in days.

### Latest successful run metrics

  Metric                                Result
  -------------------------------- -----------
  Input rows                         2,161,648
  Prefix-affected rows                  16,516
  Correction-affected rows                  73
  Standardized rows                     16,589
  Negative interval rows                     0
  Zero interval rows                         0
  Missing interval rows                      0
  Output rows                        2,161,648
  Persisted Gold rows                2,161,648
  Persisted row-count validation        Passed

Run identifier: `610f8556-5433-4ce4-881f-69d2b11c8382`

`standardized_rows` counts records whose final organism value differs
from the original value. Prefix-affected and correction-affected counts
describe transformation operations and can overlap; they must not be
added together to derive the standardized-row count.

These figures describe the successful run recorded on 13 December 2026.
They are run-specific and should be refreshed when the source snapshot
or transformation changes.

### Proposed analytical metrics

-   Resistance-history observation count.
-   Distinct validated orders represented in the resistance-history
    dataset.
-   Observation count by standardized organism.
-   Observation count by antibiotic.
-   Observation count by organism-antibiotic combination.
-   Resistance interval distribution, including minimum, maximum,
    median, quartiles, and valid-value count.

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

Investigate associations between prior antibiotic exposure and antimicrobial resistance in subsequent culture results.

This analytical dataset combines prior medication and antibiotic classification context with culture susceptibility observations. It supports analysis of resistance and susceptibility outcomes across prior antibiotic exposure categories and intervals.

The dataset uses an explicit exposure-culture observation grain. Multiple exposure observations can be associated with multiple culture observations within the same culture order. This relationship is intentional and has been validated against the source datasets.

### Source datasets

- `silver_culture_cohort`
- `silver_antibiotic_class_exposure`
- `silver_antibiotic_subtype_exposure`
- `silver_prior_medication`

### Grain

**One row represents a distinct prior medication exposure observation associated with a distinct culture observation within the same patient encounter and culture order.**

The composite linkage key is:

- `anon_id`
- `encounter_id`
- `culture_order_id`

The exposure observation identity includes:

- `anon_id`
- `encounter_id`
- `culture_order_id`
- `medication`
- `med_category`
- `antibiotic_class`
- `subtype`
- `subtype_category`
- `days_since_prior_medication`

The culture observation identity includes:

- `anon_id`
- `encounter_id`
- `culture_order_id`
- `culture_time`
- `care_setting`
- `culture_type`
- `was_positive`
- `organism`
- `antibiotic`
- `susceptibility`

Consequently, the Gold dataset represents exposure-culture pairs rather than a culture-observation-only dataset.

A single exposure observation can be associated with multiple culture observations, while a single culture observation can be associated with multiple prior medication exposures.

This design intentionally creates multiple rows for the same culture observation when multiple exposure observations are associated with it. Therefore, Gold row counts must not be interpreted as distinct culture observation counts.

### Validated source relationships

The source relationships were profiled independently before implementation.

| Dataset | Total observations |
|---|---:|
| `silver_prior_medication` | 5,861,770 |
| `silver_antibiotic_class_exposure` | 5,402,486 |
| `silver_antibiotic_subtype_exposure` | 5,402,486 |
| `silver_culture_cohort` | 2,241,050 |

The exposure datasets were compared using their shared observation identity.

Findings:

- All 5,402,486 positive-interval prior medication observations matched the class and subtype exposure datasets.
- The remaining 459,284 prior medication observations had zero-day intervals and were absent from the class and subtype exposure datasets.
- Class and subtype exposure datasets matched exactly, with no multiplicity discrepancies.
- Each observed subtype mapped to exactly one antibiotic class.
- Classification was performed at the observation level rather than assuming that medication names independently establish a unique classification.

The zero-day observations were retained in the Gold dataset.

### Transformation and join implementation

The transformation combines the four Silver datasets using the following approach:

1. Prior medication observations provide the base exposure records.
2. Class and subtype exposure datasets provide antibiotic classification attributes through exact observation-level matching.
3. The culture cohort is joined using the composite identity of `anon_id`, `encounter_id`, and `culture_order_id`.
4. Culture observations are associated with their corresponding exposure observations, producing distinct exposure-culture pairs.
5. Susceptibility eligibility is determined independently of exposure classification.

The classification joins preserve the distinction between antibiotic classes and subtypes. Medication-name-only matching is not used as a substitute for observation-level identity.

The transformation preserves zero-day intervals and categorizes exposure timing as:

- `zero_day_interval`
- `prior_day_exposure`
- `negative_interval`
- `unknown_interval`

The observed source data contained zero-day and positive intervals, with no negative or missing intervals in the profiled prior medication records.

### Join validation and reconciliation

A separate validation compared the expected exposure-culture pair count against the actual Gold output.

Expected pairs were independently calculated for each culture order as:

`Distinct exposure observations × Distinct culture observations`

The expected and actual pair counts were then reconciled at the culture-order level.

**Validation results:**

| Metric | Result |
|---|---:|
| Culture orders compared | 575,344 |
| Expected exposure-culture pairs | 22,374,808 |
| Actual Gold rows | 22,374,808 |
| Matching culture orders | 575,344 |
| Mismatching culture orders | 0 |
| Orders missing from Gold | 0 |
| Unexpected Gold orders | 0 |
| Duplicate exposure-culture pairs | 0 |
| Unmatched Gold rows | 0 |
| Total pair-count difference | 0 |

The validation passed for all 575,344 culture orders.

This confirms that the Gold output has the expected join cardinality for the selected source observation identities. It also confirms that every expected pair is represented without duplicate pairs or unexpected output rows.

### Gold dataset metrics

**Output metrics**

| Metric | Value |
|---|---:|
| Total Gold rows | 22,374,808 |
| Distinct exposure observations | 5,861,770 |
| Distinct culture observations | 1,854,730 |
| Distinct culture orders | 575,344 |
| Distinct exposure-culture pairs | 22,374,808 |
| Duplicate exposure-culture pairs | 0 |

**Exposure-to-culture relationship**

| Metric | Value |
|---|---:|
| Average culture observations per exposure | 3.82 |
| Maximum culture observations per exposure | 75 |
| Exposures associated with multiple culture observations | 1,145,774 |
| Average exposure observations per culture observation | 12.06 |
| Maximum exposure observations per culture observation | 309 |
| Culture observations associated with multiple exposures | 1,530,774 |

**Exposure timing**

Source prior medication observations:

| Timing | Observations |
|---|---:|
| Zero-day interval | 459,284 |
| Positive interval | 5,402,486 |
| Negative interval | 0 |
| Missing interval | 0 |
| Total | 5,861,770 |

The Gold output preserves zero-day observations rather than excluding them from exposure analysis.

**Susceptibility eligibility**

| Metric | Joined rows |
|---|---:|
| Total Gold rows | 22,374,808 |
| Eligible susceptibility rows | 17,636,135 |
| Ineligible rows | 4,738,673 |
| Positive culture rows | 17,673,721 |
| Eligibility mismatches | 0 |

Eligibility requires a positive culture result and non-null organism, antibiotic, and susceptibility values.

These eligibility figures represent joined exposure-culture rows, not distinct culture observations. They must not be used directly as distinct culture denominators.

### Analytical considerations

The dataset supports the following analyses:

- Exposure observation counts by antibiotic class.
- Exposure observation counts by subtype and subtype category.
- Distinct culture orders with recorded prior medication exposure.
- Resistance and susceptibility distributions by antibiotic class.
- Resistance and susceptibility distributions by antibiotic subtype.
- Exposure timing comparisons using validated interval categories.
- Comparisons across care settings, culture types, organisms, and antibiotics.
- Assessment of exposure-to-culture linkage coverage.

Every outcome comparison must distinguish between exposure-culture pair counts and distinct culture observation counts.

For culture-level susceptibility rates, use distinct eligible culture observations rather than raw Gold row counts. For exposure-level associations, use the exposure-culture pair grain and explicitly state the analytical denominator.

The presence of a prior medication record does not establish that the medication caused a subsequent resistance outcome. Findings should be described as associations, not causal effects.

### Limitations and interpretation

- Multiple exposure observations may be associated with the same culture observation. This is intentional and must be accounted for in downstream aggregations.
- The validated join establishes structural consistency and expected pair cardinality, not clinical causality or the clinical appropriateness of every exposure-culture association.
- Zero-day intervals are retained, but their precise clinical meaning should be interpreted in accordance with the source documentation.
- Culture collection timestamps are jittered in the source dataset. Temporal analyses must account for this limitation.
- Susceptibility analyses must exclude observations without complete eligible outcome information and define their denominators explicitly.

## 4.4 `gold_procedure_susceptibility`

### Purpose

Investigate associations between prior clinical procedures and
susceptibility outcomes in subsequent culture observations.

### Source datasets

-   `silver_culture_cohort`
-   `silver_prior_procedure`

### Grain

To be defined after profiling the relationship between procedure
observations and culture observations. The design may use a
culture-observation grain with independently aggregated procedure
attributes or another explicitly justified grain.

### Potential analytical attributes

-   Validated culture and susceptibility outcome attributes.
-   Prior procedure descriptions or standardized procedure categories,
    if supported by the source.
-   Procedure observation counts.
-   Validated procedure-to-culture interval attributes.
-   Linkage status where relationships are incomplete or ambiguous.

### Transformation and join requirements

1.  Profile procedure observations and candidate culture-order
    relationships.
2.  Validate the join key and cardinality.
3.  Determine whether procedure records need to be aggregated before
    joining to culture observations.
4.  Preserve distinct procedure observations unless an evidence-based
    exact-duplicate policy applies.
5.  Validate interval meaning, units, and direction before deriving
    interval categories.
6.  Measure unmatched and ambiguous relationships.
7.  Prevent unintended many-to-many row multiplication.
8.  Describe results as associations, not causal effects.

### Proposed analytical metrics

-   Prior procedure observation counts.
-   Distinct validated culture orders with linked procedure records.
-   Susceptibility outcome distribution by procedure or validated
    procedure category.
-   Outcome distribution by procedure-to-culture interval, where
    interpretable.
-   Matched, unmatched, and ambiguous linkage counts.

The denominator for each outcome distribution must be explicitly
defined. A recorded procedure association does not establish that a
procedure caused a susceptibility outcome.

## 4.5 `gold_prior_infection_resistance`

### Purpose

Investigate whether prior infection history is associated with
resistance observations in subsequent cultures.

### Source datasets

-   `silver_culture_cohort`
-   `silver_prior_infecting_organism`

### Grain

To be defined after profiling the relationship between prior-infection
observations and culture observations. Prior organisms and current
culture organisms must remain distinct attributes.

### Potential analytical attributes

-   Validated current culture and resistance or susceptibility outcome
    attributes.
-   Prior infecting organism.
-   Prior-infection observation count.
-   Validated prior-infection-to-culture interval attributes.
-   Linkage status.

### Transformation and join requirements

1.  Profile prior-infection observations and their relationship to
    culture orders, encounters, and patients.
2.  Validate the join key and cardinality.
3.  Keep prior organism identity separate from the organism identified
    in the subsequent culture.
4.  Preserve distinct prior-infection observations unless an
    evidence-based exact-duplicate policy applies.
5.  Validate interval meaning, units, and direction before deriving
    temporal categories.
6.  Measure unmatched and ambiguous relationships.
7.  Aggregate prior-infection observations to the selected analytical
    grain before joining to culture outcomes when required.
8.  Prevent unintended many-to-many row multiplication.
9.  Describe findings as associations, not causal effects.

### Proposed analytical metrics

-   Prior-infection observation counts by prior organism.
-   Distinct validated culture orders with prior-infection records.
-   Subsequent resistance or susceptibility outcome distributions by
    prior organism.
-   Outcome distributions by validated prior-infection interval
    categories.
-   Matched, unmatched, and ambiguous linkage counts.

The prior organism is historical context; it must not be substituted for
the organism identified in the current culture.

## 4.6 `gold_susceptibility_comparison`

### Purpose

Compare observed susceptibility interpretations with source-provided
implied susceptibility and investigate agreement between the two.

This dataset addresses a different analytical objective from
`gold_antimicrobial_susceptibility_trends`. The trends dataset prepares
observed susceptibility records for temporal analysis; the comparison
dataset evaluates the relationship between observed and implied
susceptibility.

### Source datasets

-   `silver_culture_cohort`
-   `silver_implied_susceptibility`
-   `silver_susceptibility_rules`, where required to interpret or
    validate the source rule relationship

### Grain

To be finalized after matching and cardinality profiling.

The cohort observation should remain identifiable even when no
implied-susceptibility match exists. A comparison output must not
arbitrarily select one candidate when multiple possible implied records
exist.

### Potential analytical attributes

-   Cohort identifiers and culture attributes.
-   Organism and antibiotic.
-   Observed susceptibility.
-   Implied susceptibility.
-   Rule reference or rule attributes, where appropriate.
-   Match status.
-   Eligibility indicators for agreement calculations.

These are proposed Gold attributes, not necessarily existing Silver
columns.

### Proposed match-status values

  -----------------------------------------------------------------------
  Value                               Meaning
  ----------------------------------- -----------------------------------
  `matched`                           A unique, validated
                                      implied-susceptibility match was
                                      established

  `unmatched`                         No corresponding
                                      implied-susceptibility observation
                                      was found

  `ambiguous`                         Multiple possible matches remain

  `not_evaluated`                     Matching was not attempted or could
                                      not be evaluated
  -----------------------------------------------------------------------

These values describe the pipeline's matching outcome, not a clinical
interpretation.

### Transformation and join requirements

1.  Profile the cohort, implied-susceptibility, and rules datasets
    independently.
2.  Validate the relationship between observed and implied records
    before joining.
3.  Do not assume `culture_order_id` alone uniquely identifies a result.
4.  Do not assume `culture_order_id` + `organism` + `antibiotic`
    uniquely identifies an observation.
5.  Determine whether additional fields or a validated composite
    relationship are required.
6.  Preserve observed and implied values in separate columns.
7.  Retain unmatched cohort observations and label their match status.
8.  Do not arbitrarily select one implied record when multiple
    candidates exist.
9.  Measure unmatched and ambiguous records.
10. Normalize susceptibility labels for comparison only under an
    explicit, documented policy.
11. Use the rules dataset only according to its validated relationship
    and documented meaning.

### Proposed metrics

#### A. Match coverage

Report the number and percentage of cohort observations that are
matched, unmatched, ambiguous, and not evaluated.

The denominator must be the explicitly defined cohort population
submitted for matching.

#### B. Observed susceptibility distribution

Report counts by observed susceptibility category, with the eligible
observation denominator stated.

#### C. Implied susceptibility distribution

Report counts by implied susceptibility category using only records
eligible under the documented implied-susceptibility rules.

#### D. Observed/implied agreement

Agreement may be calculated only for records with a validated,
unambiguous match and two interpretable susceptibility values.

``` text
agreement_percentage =
    matched observations with equal normalized interpretations
    / matched observations with two interpretable interpretations
    * 100
```

Report the eligible pair count alongside the percentage.

### Important interpretation limitation

Agreement measures consistency between two recorded or derived
interpretations in the matched data. It does not independently establish
clinical correctness.

## 5. Metric definitions and denominator policy

### 5.1 Required metric metadata

Every published metric must have a documented definition containing:

  -----------------------------------------------------------------------
  Attribute                           Requirement
  ----------------------------------- -----------------------------------
  Metric name                         Stable, descriptive name

  Business definition                 What the metric measures

  Source dataset                      Dataset or datasets used

  Grain                               Unit represented by each input
                                      observation

  Numerator                           Count or value in the numerator, if
                                      applicable

  Denominator                         Eligible population for a
                                      percentage or rate

  Inclusion rules                     Records included in the metric

  Exclusion rules                     Records excluded and why

  Missing-value handling              How null and non-interpretable
                                      values are handled

  Deduplication policy                Any deduplication applied before
                                      calculation

  Validation                          Checks required before publishing

  Interpretation limits               What the metric does not establish
  -----------------------------------------------------------------------

### 5.2 Observation counts versus entity counts

The following are different measures and must be labelled separately:

-   Number of source observations.
-   Number of distinct culture orders.
-   Number of distinct encounters.
-   Number of distinct de-identified patients.
-   Number of distinct organisms.
-   Number of distinct antibiotics.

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

-   Do not calculate a resistance rate using resistance-history row
    counts alone.
-   Do not label resistance-history observation counts as resistance
    prevalence.
-   Any future resistance-rate metric must be based on a validated set
    of tested observations, a defensible definition of a resistant
    result, and a clearly documented denominator.
-   Such a metric must be added only after its analytical basis has been
    verified.

### 5.5 Exact duplicate policy

Exact duplicate removal is distinct from business-key deduplication.

-   An exact duplicate has identical values across all source columns
    being considered.
-   A business-key duplicate shares selected identifiers but may differ
    in other attributes and may represent a distinct observation.

Exact duplicate removal must be assessed and documented separately for
each dataset. It must not be assumed that every repeated business-key
combination is a duplicate.

For each dataset considered for exact duplicate removal, profile and
record:

-   Input row count.
-   Exact duplicate row count.
-   Rows removed, if removal is approved.
-   Output row count.
-   Columns used to define exact equality.
-   Whether removal is enabled.
-   The rationale and validation evidence for the decision.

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

-   Output columns match the approved Gold schema.
-   Required columns exist.
-   Logical data types are correct.
-   Derived fields have documented definitions.
-   No unintended source columns or duplicate column names are
    introduced.

### 7.2 Grain checks

-   `gold_antimicrobial_susceptibility_trends` preserves its eligible
    cohort observation grain.
-   `gold_resistance_history` preserves its source resistance-history
    observation grain.
-   `gold_antibiotic_exposure_resistance` uses its approved, documented
    analytical grain.
-   `gold_procedure_susceptibility` uses its approved, documented
    analytical grain.
-   `gold_prior_infection_resistance` uses its approved, documented
    analytical grain.
-   `gold_susceptibility_comparison` documents its matching grain and
    retains unmatched or ambiguous statuses as designed.

### 7.3 Reconciliation checks

For observation-preserving Gold datasets:

-   Compare source Silver row counts with Gold row counts.
-   Explain any differences caused by approved filtering or
    deduplication.
-   Verify that no rows are lost because of an unintended inner join.
-   Verify that no rows are duplicated because of join fanout.

For analytical datasets involving joins:

-   Compare the number of eligible source observations with the number
    represented in the output.
-   Confirm that each aggregated child dataset contains no more than one
    row per intended join key where that is a design requirement.
-   Verify unmatched and ambiguous record counts.
-   Validate output counts against independently computed source and
    join metrics.

### 7.4 Metric checks

-   Numerators and denominators are non-negative.
-   Numerators do not exceed their applicable denominators for ordinary
    subset-based percentages.
-   Percentages are calculated using the documented eligible population.
-   Missing and uninterpretable values are accounted for.
-   Distinct-order counts use the validated order key.
-   Resistance-history observation counts are not presented as
    resistance rates.
-   Observed and implied susceptibility remain distinguishable.
-   Agreement calculations include only eligible, uniquely matched
    pairs.
-   Exact duplicate removals reconcile with input and output counts.

### 7.5 Run traceability

For every Gold transformation, record:

-   Pipeline run identifier.
-   Execution timestamp.
-   Input dataset names.
-   Input row counts.
-   Output dataset name.
-   Output row count.
-   Transformation version or code revision, where available.
-   Data-quality results.
-   Join validation results, where applicable.
-   Failure details, if the transformation fails.

## 8. PostgreSQL and Parquet serving strategy

### 8.1 Parquet outputs

Write Gold outputs to documented Parquet paths.

Requirements:

-   Use consistent naming conventions.
-   Preserve the intended logical schema.
-   Make writes reproducible for the same input snapshot and
    transformation version.
-   Avoid exposing partially written outputs as successful runs.
-   Record the output location and row count in run metadata.

### 8.2 PostgreSQL outputs

Load selected Gold datasets into PostgreSQL tables for analytical
queries and Superset dashboards.

Requirements:

-   Use stable, documented table names.
-   Define indexes based on actual query patterns.
-   Apply primary-key constraints only where the row grain and key
    uniqueness have been validated.
-   Avoid imposing false uniqueness constraints on source identifiers.
-   Ensure that each published table corresponds to an approved Gold
    transformation.
-   Validate row counts and schema after loading.

Not every Gold Parquet dataset must automatically be loaded into
PostgreSQL. Select serving tables according to dashboard and query
requirements.

### 8.3 Consistency between serving outputs

Parquet and PostgreSQL outputs must derive from the same approved
transformation logic.

After a successful load:

-   Compare output row counts.
-   Compare expected schemas.
-   Validate key metrics on both outputs.
-   Record the publication status of each output.

A successful Parquet write does not imply that the PostgreSQL load
succeeded, and vice versa.

## 9. Dashboard-oriented analytical questions

The Gold layer should support the following descriptive and
observational questions.

### Antimicrobial susceptibility trends

-   How many eligible culture susceptibility observations are present?
-   What is the observed susceptibility distribution by organism and
    antibiotic?
-   How do susceptibility observations vary by culture type and care
    setting?
-   How do observed susceptibility distributions change across study
    years?
-   How many observations have unavailable or uninterpretable
    susceptibility?

### Historical resistance patterns

-   How many resistance-history observations are recorded?
-   Which organisms and antibiotics have the most recorded observations?
-   How many distinct validated culture orders are associated with the
    observations?
-   What is the distribution of the resistance interval field?

### Prior antibiotic exposure and resistance

-   How many antibiotic class, subtype, and prior medication
    observations are recorded?
-   Which classes and subtypes occur most frequently in the recorded
    exposure data?
-   How do subsequent culture resistance or susceptibility outcomes vary
    across eligible exposure groups?
-   What are the interval distributions after interval semantics are
    verified?

### Prior procedures and susceptibility

-   How many culture observations have linked prior procedure records?
-   How do susceptibility outcomes vary across recorded procedures or
    validated procedure categories?
-   What are the outcome patterns across validated procedure-to-culture
    intervals?

### Prior infection history and resistance

-   How many culture observations have linked prior-infection records?
-   Which prior organisms occur most frequently?
-   How do subsequent resistance observations vary by prior organism?
-   What are the outcome patterns across validated prior-infection
    intervals?

### Observed versus implied susceptibility

-   How many cohort observations have a unique implied-susceptibility
    match?
-   How many are unmatched or ambiguous?
-   What is the observed susceptibility distribution?
-   What is the implied susceptibility distribution?
-   Among uniquely matched, interpretable pairs, how often do observed
    and implied interpretations agree?

These questions are descriptive or observational. Any analysis of
associations between prior exposures and susceptibility outcomes
requires an explicit analytical design, validated linkage, and careful
interpretation of limitations.

## 10. Implementation sequence

The two initial observation-level Gold transformations have been
implemented. Continue with the following sequence:

1.  Maintain and validate `gold_antimicrobial_susceptibility_trends` as
    the observation-level source for susceptibility trend analysis.
2.  Maintain and validate `gold_resistance_history` as the
    observation-level source for historical resistance analysis.
3.  Profile exact duplicate records across Silver datasets and document
    dataset-specific decisions before changing deduplication behaviour.
4.  Profile and validate the relationships among culture cohort,
    antibiotic class exposure, antibiotic subtype exposure, and prior
    medication.
5.  Define the grain, schema, and metrics for
    `gold_antibiotic_exposure_resistance`.
6.  Profile and validate the relationship between prior procedures and
    culture outcomes; define `gold_procedure_susceptibility`.
7.  Profile and validate the relationship between prior infecting
    organisms and subsequent culture outcomes; define
    `gold_prior_infection_resistance`.
8.  Profile the relationship and matching cardinality among cohort
    observations, implied susceptibility, and susceptibility rules.
9.  Define and implement `gold_susceptibility_comparison` only after its
    matching and ambiguity rules are established.
10. Add automated schema, grain, reconciliation, and metric tests for
    each transformation.
11. Write approved Gold outputs to Parquet.
12. Select the Gold outputs that need PostgreSQL serving and load them.
13. Validate PostgreSQL tables against the Parquet outputs.
14. Connect Superset to the approved PostgreSQL tables.
15. Document published metrics, dashboard filters, and analytical
    limitations.

Do not start dashboard metric interpretation until the corresponding
Gold schema, grain, and join validation checks pass.

## 11. Outstanding decisions

The following decisions remain subject to validation:

1.  The definitive culture-order business key and whether a stable
    surrogate key is required.
2.  The matching strategy and cardinality for cohort and
    implied-susceptibility observations.
3.  The normalization policy for susceptibility labels and
    non-interpretable values used in comparison.
4.  The exact eligibility rules for susceptibility trend and agreement
    metrics.
5.  The validated linkage strategy for prior antibiotic exposure and
    culture outcomes.
6.  The validated linkage strategy for prior procedures and culture
    outcomes.
7.  The validated linkage strategy for prior infection history and
    subsequent culture outcomes.
8.  The appropriate denominator for any future resistance-rate
    calculation.
9.  Dataset-specific exact duplicate handling decisions across Silver
    transformations.
10. The final schemas and grains for the four proposed analytical
    datasets.
11. The physical Gold output paths, PostgreSQL schemas, and table names.
12. Which Gold Parquet datasets should be exposed through PostgreSQL.

These decisions must be documented before the affected metrics are
treated as final.

## 12. Completion criteria

The Gold layer is ready for analytical use when:

-   Each Gold dataset has an approved schema and documented grain.
-   Source relationships and join keys have been validated.
-   Join fanout is prevented or explicitly justified.
-   Metric definitions, numerators, denominators, and exclusions are
    documented.
-   Missing and uninterpretable values are handled consistently.
-   Observation counts and distinct entity counts are clearly
    distinguished.
-   Exact duplicate policies are explicit and supported by profiling.
-   No resistance rate is published without a defensible denominator.
-   Source and output row counts reconcile with documented
    transformations.
-   Automated data-quality and metric tests pass.
-   Parquet and PostgreSQL outputs are consistent for datasets served
    through PostgreSQL.
-   Pipeline runs and output versions are traceable.
-   Analytical limitations are documented for downstream users.
