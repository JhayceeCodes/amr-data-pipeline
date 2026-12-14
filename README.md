# AMR Data Pipeline

An end-to-end batch data engineering project that transforms clinical microbiology and antimicrobial resistance data into validated, analysis-ready datasets.

The project uses the **Antibiotic Resistance Microbiology Dataset (ARMD)** to build a reproducible pipeline for exploring antimicrobial susceptibility and resistance patterns alongside prior antibiotic exposure, infection history, and clinical procedure history.

It follows a **Bronze–Silver–Gold medallion architecture**, using PySpark for processing, Parquet for data-lake storage, PostgreSQL as the analytical serving layer, and Apache Superset for visualization.

> **Current status:** Bronze ingestion and all nine Silver transformations are implemented. The initial Gold datasets for antimicrobial susceptibility trends and resistance history are also implemented. Additional Gold datasets, orchestration, warehouse serving, dashboards, and expanded monitoring remain in progress.

## Why this project?

Antimicrobial resistance (AMR) is a major public health challenge. Studying resistance patterns requires more than querying susceptibility results: microbiology observations must be connected carefully with relevant clinical history, standardized consistently, and validated before they can support analysis.

ARMD contains multiple related tables covering culture results, susceptibility observations, antibiotic exposure, prior infections, procedures, and resistance history. These sources have different record grains and relationships. Combining them without understanding their structure can introduce ambiguous matches, duplicate records, and unintended row multiplication.

This project addresses that engineering challenge by building a reproducible batch pipeline that:

- Preserves source data and ingestion metadata.
- Profiles and validates source schemas, records, and relationships.
- Standardizes and validates data with PySpark.
- Separates rejected records into quarantine outputs for investigation.
- Produces analytical datasets with explicit grains and documented inclusion rules.
- Tracks pipeline runs, record counts, validation outcomes, and failures.
- Prepares curated data for downstream querying and visualization.

The analytical work focuses on **observational associations**. It does not treat antibiotic exposure, prior infections, or procedures as proven causes of resistance.

## Analytical objectives

The Gold layer is being developed to support questions such as:

1. **Antimicrobial susceptibility trends:** How do observed susceptibility results vary by organism, antibiotic, culture type, care setting, and study period?
2. **Resistance history:** What historical resistance observations are associated with organisms and antibiotics, and how are they distributed across recorded time intervals?
3. **Prior antibiotic exposure:** How do resistance outcomes vary across prior antibiotic classes, subtypes, medication groups, and exposure intervals?
4. **Prior clinical procedures:** How do susceptibility outcomes differ across groups with different prior procedure histories?
5. **Prior infection history:** How does previously recorded infecting-organism history relate to resistance in subsequent culture observations?
6. **Observed versus implied susceptibility:** Where reliable matching is possible, how do observed susceptibility results compare with source-provided implied susceptibility?

Metrics and denominators are defined during implementation and validation. Test counts accompany rates, missing or uninterpretable results are not silently treated as susceptible, and ambiguous joins are investigated rather than assumed to be one-to-one.

## Data source

The primary source is the **Antibiotic Resistance Microbiology Dataset (ARMD)**.

- Dataset: [Dryad — ARMD](https://doi.org/10.5061/dryad.jq2bvq8kp)
- Research paper: [arXiv:2503.07664](https://arxiv.org/abs/2503.07664)

The pipeline uses eight clinical/event tables and one supporting reference-rules file:

| Source | Role |
|---|---|
| `microbiology_cultures_cohort` | Core culture, organism, antibiotic, and observed susceptibility records |
| `microbiology_cultures_antibiotic_class_exposure` | Prior antibiotic exposure grouped by class |
| `microbiology_cultures_antibiotic_subtype_exposure` | Prior antibiotic exposure grouped by subtype |
| `microbiology_cultures_prior_med` | Prior medication records |
| `microbiology_culture_prior_infecting_organism` | Prior infecting-organism history |
| `microbiology_cultures_priorprocedures` | Prior procedure history |
| `microbiology_cultures_microbial_resistance` | Historical microbial resistance observations |
| `microbiology_cultures_implied_susceptibility` | Source-provided implied susceptibility observations |
| `implied_susceptibility_rules.csv` | Reference rules associated with implied susceptibility |

The cohort is the central source for observed microbiology and susceptibility outcomes. The other tables provide exposure and historical context. The rules file is treated as reference data, not as a clinical event table.

## Architecture

The pipeline uses a medallion architecture to separate raw source preservation, standardized data, and analytical outputs.

![AMR Data Pipeline architecture](images/architecture.png)

### Bronze — Raw source layer

Bronze establishes the ingestion boundary and preserves source data.

- Stages the selected source CSV files.
- Preserves source values and structure.
- Records metadata such as source filename, ingestion timestamp, and file checksum.
- Keeps raw snapshots available for reproducibility and reprocessing.
- Avoids applying analytical transformations to original source records.

### Silver — Standardized and validated layer

Silver turns source snapshots into consistent datasets while retaining the detail needed downstream.

- Reads Bronze datasets with PySpark.
- Standardizes column names and data types.
- Normalizes missing-value representations and selected values where justified.
- Validates required fields and transformation-specific rules.
- Removes full-row exact duplicates according to the defined policy. Records that differ in any source-column value are retained.
- Separates rejected records into quarantine outputs with rejection reasons.
- Writes standardized datasets in Parquet format.
- Records row counts, duplicate counts, validation results, and run metadata.

The Silver layer contains nine datasets:

- `silver_culture_cohort`
- `silver_antibiotic_class_exposure`
- `silver_antibiotic_subtype_exposure`
- `silver_implied_susceptibility`
- `silver_microbial_resistance`
- `silver_prior_infecting_organism`
- `silver_prior_medication`
- `silver_prior_procedure`
- `silver_susceptibility_rules`

### Gold — Analytical layer

Gold prepares datasets for specific analytical questions rather than combining every source into one wide table.

- Defines and preserves the grain of each analytical dataset.
- Applies documented eligibility and inclusion rules.
- Derives analytical attributes and time dimensions where appropriate.
- Keeps observed susceptibility distinct from implied susceptibility.
- Checks join cardinality to prevent unintended row multiplication.
- Tracks output counts and validation results.
- Persists analytical outputs in Parquet, with validated datasets intended for PostgreSQL serving.

Implemented Gold datasets currently include:

- `gold_antimicrobial_susceptibility_trends`
- `gold_resistance_history`

Additional Gold datasets are planned for antibiotic exposure and resistance, procedure and susceptibility, prior infection and resistance, and observed-versus-implied susceptibility comparison.

## Data model

The model represents culture observations and their related clinical-history and resistance observations as separate datasets. A culture order may be associated with multiple organisms, antibiotic results, medication records, exposure records, procedures, or historical observations.

![AMR Data Pipeline data model](images/model.png)

The diagram is a logical model of the selected source data. Relationships and candidate keys are validated against actual records before being relied upon in transformations or joins.

Key modeling principles:

- A culture order identifier is not automatically a unique row-level key across every dataset.
- Different datasets have different grains and must retain those distinctions.
- Repeated observations are not assumed to be duplicates merely because they share selected identifiers.
- Exact duplicate removal compares every source column; records that differ in any column are retained.
- One-to-many relationships are profiled before joins. Event-level tables are not joined directly when doing so would multiply records unexpectedly.
- Surrogate identifiers may be introduced for analytical modeling without replacing source-level identity and lineage.

## Batch data flow

![AMR Data Pipeline batch data flow](images/flow.png)

1. **Ingestion:** Stage selected source files and capture ingestion metadata.
2. **Bronze:** Preserve raw source snapshots.
3. **Silver:** Standardize and validate source datasets with PySpark.
4. **Silver quality gate:** Validate outputs, reconcile record counts, and retain rejected records for investigation.
5. **Gold:** Build analytical datasets at defined grains.
6. **Gold quality gate:** Validate analytical rules, output counts, and relevant relationships.
7. **Warehouse loading:** Load approved analytical datasets into PostgreSQL.
8. **Visualization:** Explore curated datasets through Apache Superset.

Apache Airflow is intended to coordinate task dependencies, scheduling, retries, and failure handling as orchestration is integrated. Pipeline logs and run reports provide execution traceability.

## Technology stack

| Technology | Purpose |
|---|---|
| Python | Ingestion, pipeline utilities, validation, and execution support |
| Apache Spark / PySpark | DataFrame transformations and analytical processing |
| Parquet | Columnar storage for the data layers |
| Apache Airflow | Planned workflow orchestration and scheduling |
| PostgreSQL | Planned analytical serving and warehouse layer |
| Apache Superset | Planned dashboards and visual exploration |
| pytest | Automated tests for transformations and validation logic |
| Ruff | Python linting and formatting |
| Linux utilities | Initial inspection of CPU, memory, disk, and process usage |
| Prometheus and Grafana | Planned metrics collection and monitoring dashboards |

The initial implementation is designed for local batch processing. Streaming ingestion, distributed Spark clusters, cloud storage, and Kubernetes are outside the initial scope.

## Data quality, testing, and observability

Data quality is applied throughout the pipeline rather than treated as a final cleanup step.

Checks include:

- **Schema validation:** expected columns and compatible data types.
- **Required-field validation:** missing values in fields required by each transformation.
- **Duplicate handling:** explicit full-row exact duplicate policy and duplicate-removal metrics.
- **Record integrity:** candidate-key profiling and uniqueness checks.
- **Relationship integrity:** key coverage, join cardinality, and fan-out checks.
- **Value validation:** categorical values, null representations, and interval conversions.
- **Quarantine:** rejected records retained with reasons for investigation.
- **Reconciliation:** input, duplicate, accepted, and quarantined row counts are checked.
- **Transformation tests:** unit tests cover transformation behavior and edge cases.

Each Silver run records operational information such as a run identifier, timestamps, transformation name, input and output counts, quarantine counts, validation results, publication status, and errors where applicable.

Pipeline and system monitoring will be expanded alongside orchestration. Prometheus and Grafana are planned extensions.

## Getting started

### Prerequisites

- Linux or another supported Python environment.
- A Python version compatible with the project configuration.
- [uv](https://docs.astral.sh/uv/) for dependency and environment management.
- Access to the ARMD source files.

### Install dependencies

Clone the repository and enter the project directory:

```bash
git clone <repository-url>
cd amr-data-pipeline
uv sync
```

Place the selected source files in the location expected by the project's Bronze ingestion configuration. Refer to the project configuration and ingestion scripts for the exact input paths.

### Run the tests

```bash
uv run pytest
```

### Run the Silver transformations

From the repository root, run the transformation scripts individually:

```bash
uv run python scripts/transformations/transform_silver_cohort.py
uv run python scripts/transformations/transform_silver_antibiotic_class_exposure.py
uv run python scripts/transformations/transform_silver_antibiotic_subtype_exposure.py
uv run python scripts/transformations/transform_silver_implied_susceptibility.py
uv run python scripts/transformations/transform_silver_microbial_resistance.py
uv run python scripts/transformations/transform_silver_prior_infecting_organism.py
uv run python scripts/transformations/transform_silver_prior_medication.py
uv run python scripts/transformations/transform_silver_prior_procedure.py
uv run python scripts/transformations/transform_silver_susceptibility_rules.py
```

Run them from the project root so configured relative paths resolve correctly. The scripts execute independently; inspect their run reports and output locations after each run.

These commands cover the Silver transformation runners. Bronze ingestion and Gold execution should be run using their corresponding project scripts and configuration.

## Analytical and scientific considerations

This is a data engineering and exploratory analysis project, not a clinical decision-support system.

- Observational associations are not evidence of causation.
- Resistance rates must use eligible tested results as the denominator, with excluded categories documented.
- Counts should accompany percentages so small denominators remain visible.
- Missing, unavailable, and uninterpretable susceptibility values must not be treated as susceptible.
- Observed and implied susceptibility remain distinguishable.
- Historical resistance observations are not automatically equivalent to current culture susceptibility results.
- Source time intervals are interpreted only according to validated definitions and direction.
- Dataset joins are validated for ambiguous matches and unintended row multiplication.
- Source-data limitations are documented alongside analytical outputs.

The initial version does not perform real-time or streaming ingestion, causal inference, clinical decision-making, or automatic susceptibility inference beyond validated source rules.

## Project roadmap

- [x] Define project scope and medallion architecture.
- [x] Profile the selected ARMD source tables.
- [x] Implement the Bronze and Silver processing foundation.
- [x] Implement the nine Silver transformations.
- [x] Add Silver validation, quarantine, run reporting, and automated tests.
- [x] Implement the initial Gold susceptibility-trends dataset.
- [x] Implement the Gold resistance-history dataset.
- [ ] Complete the remaining Gold analytical datasets.
- [ ] Add Gold quality gates and end-to-end reconciliation.
- [ ] Load approved Gold datasets into PostgreSQL.
- [ ] Orchestrate the batch workflow with Apache Airflow.
- [ ] Build Apache Superset dashboards.
- [ ] Expand pipeline and system monitoring.
- [ ] Reconcile selected analytical outputs with the existing AMR analytics baseline.

## Project limitations

The first implementation prioritizes a working, testable local batch pipeline. The following are outside the initial scope:

- Real-time or streaming ingestion.
- Distributed Spark clusters.
- Cloud-based data storage.
- Kubernetes-based deployment.
- Production-grade high availability.
- Causal inference or clinical decision-making.
- Unvalidated automatic susceptibility inference.

These capabilities may be considered later if project requirements justify them.

## Contributing

This is an evolving data engineering project. Suggestions, issue reports, and discussions about data modeling, transformation correctness, testing, and pipeline design are welcome.

When proposing changes to transformation logic, include the reasoning behind the change and update the relevant tests and data-quality checks.

## Disclaimer

This project is intended for data engineering, research, and exploratory analysis using the ARMD dataset. It is not intended to guide patient treatment, replace clinical judgment, or provide clinical recommendations.
