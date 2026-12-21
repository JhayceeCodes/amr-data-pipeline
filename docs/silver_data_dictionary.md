# Silver Data Dictionary

## 1. Purpose

The Silver layer contains standardized, validated, and documented datasets derived from the Bronze snapshots of the Stanford Healthcare Antibiotic Resistance Microbiology Dataset (ARMD).

Silver preserves source-level observations for downstream Gold transformations. It standardizes names and data types, applies documented missing-value and validation rules, removes exact duplicate source rows, and accounts for records published or quarantined. It does not perform analytical aggregation.

## 2. Scope and conventions

| Property | Description |
|---|---|
| Input | Bronze CSV snapshots |
| Output | Silver Parquet datasets |
| Processing | PySpark |
| Downstream | Gold transformations, PostgreSQL, Apache Superset |
| Orchestration | Apache Airflow (planned orchestration) |

### 2.1 General rules

1. Bronze remains the source-faithful layer; transformations do not modify Bronze files.
2. Silver uses the standardized column names and logical types documented below.
3. Identifiers retain their documented identifier types; numeric-looking identifiers are not converted without schema validation.
4. Culture timestamps are parsed as timestamps. Source timestamps are jittered and must not be treated as exact event times.
5. Interval fields are cast only after checking source values. Units and direction are documented only where supported by source documentation or validated evidence.
6. Actual nulls, empty strings, whitespace-only strings, and literal strings such as `"Null"` are distinct during profiling and normalization.
7. Observed susceptibility and implied susceptibility remain separate.
8. Candidate grains describe the meaning of a row; they are not guaranteed unique keys.
9. Cross-dataset relationships must be profiled before joining. One-to-many datasets must not be joined together indiscriminately.
10. Validation failures, quarantined records, duplicate removals, and publication counts are recorded in transformation reports.

### 2.2 Exact duplicate policy

All nine Silver transformations apply full-row exact duplicate removal before normalization.

A row is an exact duplicate only when every column value in the source row is identical to another row. One copy is retained. Rows that share selected identifiers or candidate-key values but differ in any other column are retained.

This is not business-key deduplication. Bronze remains unchanged, and each run records the number of exact duplicate rows removed.

### 2.3 Logical data types

| Type | Meaning |
|---|---|
| `STRING` | Text, categories, and identifiers represented as strings |
| `BIGINT` | 64-bit integer identifiers |
| `INT` | Integer-valued interval fields |
| `TIMESTAMP` | Parsed culture timestamp |
| `BOOLEAN` | Validated true/false indicator |

Nullability is data-dependent. A field being required for a transformation's acceptance criteria does not imply that every source row contains a valid value; invalid records may be quarantined.

## 3. Silver dataset inventory

| Silver dataset | Bronze source | Intended row grain |
|---|---|---|
| `silver_culture_cohort` | `microbiology_cultures_cohort.csv` | Culture order × organism × antibiotic result |
| `silver_antibiotic_class_exposure` | `microbiology_cultures_antibiotic_class_exposure.csv` | Culture order × antibiotic-class exposure observation |
| `silver_antibiotic_subtype_exposure` | `microbiology_cultures_antibiotic_subtype_exposure.csv` | Culture order × antibiotic-subtype exposure observation |
| `silver_prior_medication` | `microbiology_cultures_prior_med.csv` | Culture order × prior-medication observation |
| `silver_prior_infecting_organism` | `microbiology_culture_prior_infecting_organism.csv` | Culture order × prior-infection observation |
| `silver_prior_procedure` | `microbiology_cultures_priorprocedures.csv` | Culture order × prior-procedure observation |
| `silver_microbial_resistance` | `microbiology_cultures_microbial_resistance.csv` | Culture order × organism × antibiotic resistance-history observation |
| `silver_implied_susceptibility` | `microbiology_cultures_implied_susceptibility.csv` | Culture order × organism × antibiotic susceptibility observation |
| `silver_susceptibility_rules` | Reference CSV containing `Organism`, `Antibiotic`, `Rule` | Organism × antibiotic rule record |

The intended grain explains what a row represents. It does not establish uniqueness. Repeated candidate-key combinations must be investigated rather than removed as duplicates.

## 4. Standardized column names

Bronze source names are retained unchanged. The following mappings apply where the source column exists.

| Source column | Silver column | Dataset |
|---|---|---|
| `pat_enc_csn_id_coded` | `encounter_id` | Applicable event datasets |
| `order_proc_id_coded` | `culture_order_id` | Applicable event datasets |
| `order_time_jittered_utc` | `culture_time` | Datasets whose output includes the timestamp |
| `ordering_mode` | `care_setting` | Culture cohort |
| `culture_description` | `culture_type` | Culture cohort |
| `medication_name` | `medication` | Applicable medication/exposure datasets |
| `medication_category` | `med_category` | Applicable medication/exposure datasets |
| `time_to_culturetime` | `days_before_culture` | Antibiotic class exposure |
| `medication_time_to_culturetime` or `medication_time_to_cultureTime` | `days_since_prior_medication` | Prior medication / subtype exposure, as applicable |
| `antibiotic_subtype` | `subtype` | Antibiotic subtype exposure |
| `antibiotic_subtype_category` | `subtype_category` | Antibiotic subtype exposure |
| `prior_infecting_organism_days_to_culutre` | `days_since_prior_infection` | Prior infecting organism |
| `procedure_description` | `procedure_name` | Prior procedure |
| `procedure_time_to_culturetime` | `days_since_prior_procedure` | Prior procedure |
| `Organism` | `organism` | Susceptibility rules |
| `Antibiotic` | `antibiotic` | Susceptibility rules |
| `Rule` | `rule` | Susceptibility rules |

The prior-infection source field contains the spelling `culutre`; the subtype source interval field has a casing variation (`cultureTime`). Transformations must handle the actual source names. The class-exposure field remains `antibiotic_class`; it is not renamed to `class`.

The microbial-resistance interval field remains `resistant_time_to_culturetime`.

## 5. Silver dataset schemas

The following are the documented output columns and logical types. They describe the current transformation contracts; nullable values are permitted unless a transformation explicitly requires a valid value for acceptance.

### 5.1 `silver_culture_cohort`

**Source:** `microbiology_cultures_cohort.csv`  
**Grain:** Culture order × organism × antibiotic result.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `culture_time` | `TIMESTAMP` | Parsed, jittered culture timestamp |
| `care_setting` | `STRING` | Source ordering mode / care setting |
| `culture_type` | `STRING` | Culture description or type |
| `was_positive` | `BOOLEAN` | Culture-positive indicator |
| `organism` | `STRING` | Organism reported for the culture |
| `antibiotic` | `STRING` | Antibiotic associated with the result |
| `susceptibility` | `STRING` | Observed susceptibility interpretation |

The current cohort output has these ten columns. Ward indicators (`is_inpatient`, `is_outpatient`, `is_er`, `is_icu`) are not part of this documented output schema.

### 5.2 `silver_antibiotic_class_exposure`

**Source:** `microbiology_cultures_antibiotic_class_exposure.csv`  
**Grain:** Culture order × antibiotic-class exposure observation.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `culture_time` | `TIMESTAMP` | Parsed, jittered culture timestamp |
| `med_category` | `STRING` | Medication category |
| `medication` | `STRING` | Medication name |
| `antibiotic_class` | `STRING` | Antibiotic class |
| `days_before_culture` | `INT` | Integer interval from the source field `time_to_culturetime` |

### 5.3 `silver_antibiotic_subtype_exposure`

**Source:** `microbiology_cultures_antibiotic_subtype_exposure.csv`  
**Grain:** Culture order × antibiotic-subtype exposure observation.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `culture_time` | `TIMESTAMP` | Parsed, jittered culture timestamp |
| `med_category` | `STRING` | Medication category |
| `medication` | `STRING` | Medication name |
| `subtype` | `STRING` | Antibiotic subtype |
| `subtype_category` | `STRING` | Subtype category |
| `days_since_prior_medication` | `INT` | Integer interval from the source medication-time field |

### 5.4 `silver_prior_medication`

**Source:** `microbiology_cultures_prior_med.csv`  
**Grain:** Culture order × prior-medication observation.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `medication` | `STRING` | Medication name |
| `days_since_prior_medication` | `INT` | Integer interval associated with the prior medication |
| `med_category` | `STRING` | Medication category |


### 5.5 `silver_prior_infecting_organism`

**Source:** `microbiology_culture_prior_infecting_organism.csv`  
**Grain:** Culture order × prior-infection observation.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `culture_time` | `TIMESTAMP` | Parsed, jittered culture timestamp |
| `prior_organism` | `STRING` | Previously recorded infecting organism |
| `days_since_prior_infection` | `INT` | Integer interval associated with the prior infection |

### 5.6 `silver_prior_procedure`

**Source:** `microbiology_cultures_priorprocedures.csv`  
**Grain:** Culture order × prior-procedure observation.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `culture_time` | `TIMESTAMP` | Parsed, jittered culture timestamp |
| `procedure_name` | `STRING` | Procedure description |
| `days_since_prior_procedure` | `INT` | Integer interval associated with the prior procedure |

### 5.7 `silver_microbial_resistance`

**Source:** `microbiology_cultures_microbial_resistance.csv`  
**Grain:** Culture order × organism × antibiotic resistance-history observation.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `culture_time` | `TIMESTAMP` | Parsed, jittered culture timestamp |
| `organism` | `STRING` | Organism associated with the resistance observation |
| `antibiotic` | `STRING` | Antibiotic associated with the resistance observation |
| `resistant_time_to_culturetime` | `INT` | Source interval; retain its source name |

The source documentation describes this interval as days between resistance confirmation and culture order. Do not reinterpret the direction or derive a different event date without additional evidence.

### 5.8 `silver_implied_susceptibility`

**Source:** `microbiology_cultures_implied_susceptibility.csv`  
**Grain:** Culture order × organism × antibiotic susceptibility observation.

| Column | Type | Description |
|---|---|---|
| `anon_id` | `STRING` | De-identified patient identifier |
| `encounter_id` | `BIGINT` | Encounter identifier |
| `culture_order_id` | `BIGINT` | Culture order identifier |
| `organism` | `STRING` | Organism associated with the observation |
| `antibiotic` | `STRING` | Antibiotic associated with the observation |
| `susceptibility` | `STRING` | Susceptibility value supplied in this source |
| `implied_susceptibility` | `STRING` | Source-provided implied susceptibility |

Keep `susceptibility` and `implied_susceptibility` distinct. Preserve uninterpretable and non-standard interpretation categories unless a documented rule says otherwise.

### 5.9 `silver_susceptibility_rules`

**Source:** Reference CSV containing `Organism`, `Antibiotic`, and `Rule`.  
**Grain:** Organism × antibiotic rule record.

| Column | Type | Description |
|---|---|---|
| `organism` | `STRING` | Organism to which the rule applies |
| `antibiotic` | `STRING` | Antibiotic to which the rule applies |
| `rule` | `STRING` | Source-defined susceptibility rule |

Validate organism-antibiotic uniqueness before treating that pair as a key. Preserve the source rule meaning.

## 6. Grain and relationship constraints

- `culture_order_id` is not a row-level key for every Silver dataset.
- Candidate combinations such as order + organism + antibiotic or order + medication + class/subtype may repeat.
- Repeated candidate-key groups are retained unless every source-column value is identical.
- Before joining datasets, profile key coverage, identity consistency, repeated groups, unmatched records, and potential fanout.
- Do not join multiple one-to-many exposure datasets at row level without first resolving the resulting grain.
- Observed cohort susceptibility, implied susceptibility, and historical resistance are separate observations and must not be assumed to match one-to-one.
- Do not create persistent surrogate keys from unstable row ordering.

## 7. Data-quality and reconciliation requirements

For each transformation run, record:

- Input row count.
- Exact duplicate rows removed.
- Accepted Silver row count.
- Quarantined row count.
- Required-field and type-validation outcomes.
- Output schema and publication status.
- Run identifier and execution timestamp.

Where the transformation partitions all source rows into exact duplicates, accepted rows, and quarantined rows, reconcile:

`input_rows = duplicate_rows_removed + output_rows + quarantined_rows`

For timestamps and intervals:

- Report parse or cast failures.
- Inspect ranges and unexpected values.
- Do not silently replace invalid values with zero.
- Do not assume every interval has the same meaning, direction, or unit.
- Treat jittered culture timestamps as approximate for temporal analysis.

For text fields, distinguish actual nulls, empty strings, whitespace-only values, and literal null-like strings. Do not normalize distinct clinical interpretation categories into one generic missing value.

## 8. Gold layer relationship

Gold consumes selected Silver datasets and produces analytical outputs.
The current Gold layer contains five implemented datasets:

| Gold dataset                            | Purpose | Status |
|-----------------------------------------|---|---|
| `gold_antibiotic_susceptibility_trends` | Culture susceptibility observations for trend analysis | Implemented |
| `gold_resistance_history`               | Historical microbial resistance observations | Implemented |
| `gold_antibiotic_exposure_resistance`   | Prior antibiotic exposure and resistance associations | Implemented |
| `gold_procedure_susceptibility`         | Prior procedures and susceptibility outcomes | Implemented |
| `gold_prior_infection_resistance`       | Prior infection history and subsequent resistance | Implemented |

The observed-versus-implied susceptibility comparison was considered
during Gold design but is currently deferred. The
`silver_implied_susceptibility` and `silver_susceptibility_rules`
datasets remain part of the Silver layer for potential future use; their
retention does not mean they are currently consumed by a Gold
transformation.

Every Gold dataset defines its own grain, eligibility rules, join
strategy, metric numerator and denominator, and exclusions. Counts of
observations must not be presented as rates without a defensible
denominator. Descriptive associations must not be interpreted as causal
effects.

Refer to the Gold dataset and metrics specification for the current
transformation details, run metrics, and validation requirements.

## 9. Maintenance

When a Silver schema or transformation rule changes:

1. Update this dictionary.
2. Update the corresponding transformation and schema tests.
3. Update profiling and data-quality checks affected by the change.
4. Check downstream Gold compatibility.
5. Record changes that affect output meaning or historical comparability.

The implemented PySpark output schema is the source of truth for physical columns and types. Any intentional difference from this dictionary must be resolved and documented.
