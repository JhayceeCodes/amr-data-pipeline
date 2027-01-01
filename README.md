# AMR Data Pipeline

An end-to-end batch data engineering project that transforms clinical microbiology and antimicrobial resistance data into validated, analysis-ready datasets.

The project uses the **Antibiotic Resistance Microbiology Dataset (ARMD)** to build a reproducible pipeline for exploring antimicrobial susceptibility and resistance patterns alongside prior antibiotic exposure, infection history, and clinical procedure history.

It follows a **Bronze–Silver–Gold medallion architecture**, using PySpark for processing, Parquet for data-lake storage, PostgreSQL as the analytical serving layer, and Apache Superset for visualization.

> **Current implementation status:** Bronze ingestion, all nine Silver transformations, and all five Gold transformations are implemented. Apache Airflow orchestration is implemented. Source acquisition supports local files and an optional Dryad API path; actual Dryad downloads remain subject to account download eligibility.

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

The five implemented Gold datasets support the following analytical objectives:

1. **Antimicrobial susceptibility trends:** How do observed susceptibility results vary by organism, antibiotic, culture type, care setting, and study period?
2. **Resistance history:** What historical resistance observations are associated with organisms and antibiotics, and how are they distributed across recorded time intervals?
3. **Prior antibiotic exposure:** How do resistance outcomes vary across prior antibiotic classes, subtypes, medication groups, and exposure intervals?
4. **Prior clinical procedures:** How do susceptibility outcomes vary across groups with different prior procedure histories?
5. **Prior infection history:** How does previously recorded infecting-organism history relate to resistance in subsequent culture observations?

> **Scope note — deferred sixth objective:** An observed-versus-implied susceptibility comparison was investigated but is currently **pended until further notice**. Profiling identified unresolved matching-cardinality issues and limited coverage and ambiguity in the source susceptibility-rules reference. To avoid unsupported matching or inference logic and keep the project scope focused, this objective is not included in the current Gold implementation. The implied-susceptibility and susceptibility-rules datasets remain available in Silver for possible future use.

Metrics and denominators are defined during implementation and validation. Test counts accompany rates, missing or uninterpretable results are not silently treated as susceptible, and ambiguous joins are investigated rather than assumed to be one-to-one.

## Data source

The primary source is the **Antibiotic Resistance Microbiology Dataset (ARMD)**.

- Dataset: [Dryad — ARMD](https://doi.org/10.5061/dryad.jq2bvq8kp)
- Research paper: [arXiv:2503.07664](https://arxiv.org/abs/2503.07664)

The pipeline uses eight clinical/event tables and one supporting reference-rules file. The optional Dryad integration targets the documented dataset version; remote file downloads may be restricted by Dryad account eligibility:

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

The pipeline uses a medallion architecture to separate raw source preservation, standardized data, and analytical outputs. Apache Airflow coordinates the source acquisition, Bronze, Silver, Gold, and serving workflow through a DAG.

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

The five implemented Gold datasets are:

- `gold_antibiotic_susceptibility_trends`
- `gold_resistance_history`
- `gold_antibiotic_exposure_resistance`
- `gold_procedure_susceptibility`
- `gold_prior_infection_resistance`

The observed-versus-implied susceptibility comparison is deferred and is
not part of the current Gold layer.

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

## Batch processing flow

The workflow is orchestrated with Apache Airflow. Its stages include:

1. **Source acquisition:** Validate the local source files or, when
   configured, authenticate with Dryad and download the required ARMD
   files.
2. **Bronze ingestion:** Ingest source CSV files and preserve source
   snapshots and ingestion metadata.
3. **Silver transformations:** Standardize and validate the nine Silver
   datasets, publishing Parquet outputs and quarantine/report artifacts.
4. **Gold transformations:** Build the five analytical Gold datasets
   from their required Silver inputs.
5. **Warehouse and serving:** Load selected Gold outputs into PostgreSQL
   for querying and visualization in Apache Superset.

Individual ingestion and transformation runners remain available for
development, targeted reruns, and troubleshooting.

## Technology stack

| Technology | Purpose |
|---|---|
| Python | Ingestion, pipeline utilities, validation, and execution support |
| Apache Spark / PySpark | DataFrame transformations and analytical processing |
| Parquet | Columnar storage for the data layers |
| Apache Airflow | Workflow orchestration, scheduling, dependencies, and retries |
| PostgreSQL | Analytical serving and warehouse layer |
| Apache Superset | Dashboarding and visual exploration |
| pytest | Automated tests for transformations and validation logic |
| Ruff | Python linting and formatting |
| Linux utilities | Initial inspection of CPU, memory, disk, and process usage |
| Prometheus and Grafana | Potential extension for metrics collection and monitoring dashboards |

The initial implementation is designed for local batch processing. Streaming ingestion, distributed Spark clusters, cloud storage, and Kubernetes are outside the initial scope.



### PostgreSQL JDBC Driver

The project bundles PostgreSQL JDBC driver 42.7.7
under `jars/` for Spark-to-PostgreSQL connectivity.

The Docker image copies this driver into `/opt/spark-jars/`
so Spark does not need to download it at runtime.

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
- Access to the selected ARMD source CSV files.

### 1. Clone the repository and install dependencies

```bash
git clone https://github.com/JhayceeCodes/amr-data-pipeline.git
cd amr-data-pipeline
uv sync
```

### 2. Configure environment variables

Create a local `.env` file from the example:

```bash
cp .env.example .env
```

Review the values before running the pipeline. In particular:

- Set `ARMD_SOURCE=local` to use files already present in `data/source/`.
- Set `ARMD_SOURCE=dryad` to use the Dryad API integration.
- For Dryad mode, set `DRYAD_CLIENT_ID` and `DRYAD_CLIENT_SECRET`
  using credentials issued by Dryad.
- Keep `.env` out of version control. Do not commit API credentials,
  database passwords, Airflow secrets, or other sensitive values.

The project uses `DRYAD_VERSION_ID` to identify the Dryad API version.
The DOI identifies the dataset but is not a substitute for the API
version identifier.


### 3. Prepare or acquire the source datasets

The project supports two source modes:

- `ARMD_SOURCE=local` (default): use CSV files already downloaded from
  the [Dryad ARMD dataset](https://doi.org/10.5061/dryad.jq2bvq8kp).
- `ARMD_SOURCE=dryad`: use the Dryad API integration to authenticate,
  retrieve the selected version's file manifest, and download the
  required files.

Dryad API credentials are required only for `dryad` mode. Dryad may
restrict downloads for newly created accounts; successful authentication
and metadata access do not guarantee that file downloads are currently
permitted.

Place the downloaded source files in:

```text
data/
└── source/
    ├── microbiology_cultures_cohort.csv
    ├── microbiology_cultures_antibiotic_class_exposure.csv
    ├── microbiology_cultures_antibiotic_subtype_exposure.csv
    ├── microbiology_cultures_prior_med.csv
    ├── microbiology_culture_prior_infecting_organism.csv
    ├── microbiology_cultures_priorprocedures.csv
    ├── microbiology_cultures_microbial_resistance.csv
    ├── microbiology_cultures_implied_susceptibility.csv
    └── implied_susceptibility_rules.csv
```

Use the source filenames expected by the ingestion configuration. The
full pipeline expects the nine files listed above. If running only a
subset of transformations, provide their required source files and
reference inputs.

For local mode, place the files in `data/source/` as shown above.
Validate the local source set with:

```bash
uv run python scripts/ingestion/acquire_source_data.py
```

For Dryad mode, set `ARMD_SOURCE=dryad` in `.env` and run the same
command. The runner authenticates, retrieves the configured version's
manifest, selects the required files, downloads them, and validates
their sizes and SHA-256 checksums. You can also select individual files
or force a re-download:

```bash
uv run python scripts/ingestion/acquire_source_data.py --file microbiology_cultures_cohort.csv
uv run python scripts/ingestion/acquire_source_data.py --force
```

A successful local validation or Dryad metadata request is not proof
that every remote file was downloaded. Confirm that the required files
exist in `data/source/` before proceeding.

### 4. Run Bronze ingestion

Run the Bronze ingestion script from the repository root after placing
the downloaded CSV files in the configured source directory
(`data/source/`).

To ingest **all CSV files** in the source directory:

```bash
uv run python scripts/ingestion/ingest_bronze.py
```

To ingest **selected CSV files**, pass their filenames as positional
arguments. Pass filenames only, not paths:

```bash
uv run python scripts/ingestion/ingest_bronze.py dataset_one.csv dataset_two.csv
```

With no filenames supplied, the script discovers and ingests every
`*.csv` file in `SOURCE_DIR`. When filenames are supplied, it resolves
each one relative to `SOURCE_DIR`. The script continues processing
other datasets if an individual ingestion fails, then exits with a
failure summary if any datasets failed.

### 5. Run the Silver transformations

After the required source datasets have been ingested into Bronze, run
the corresponding Silver transformation runners from the repository
root. The current runners are:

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

Run only the transformations whose required Bronze inputs are available.
Inspect the run reports and output locations after execution.

### 6. Run the Gold transformations

Once the required Silver datasets have been published successfully, run
the five Gold transformation runners:

```bash
uv run python scripts/transformations/transform_gold_antibiotic_susceptibility_trends.py
uv run python scripts/transformations/transform_gold_resistance_history.py
uv run python scripts/transformations/transform_gold_antibiotic_exposure_resistance.py
uv run python scripts/transformations/transform_gold_procedure_susceptibility.py
uv run python scripts/transformations/transform_gold_prior_infection_resistance.py
```

Each Gold runner depends on its corresponding Silver inputs. Review its
run report and confirm successful publication and validation before
using the output for analysis.

### 7. Run the tests

```bash
uv run pytest
```

### Run the orchestrated pipeline with Airflow

The repository includes a Docker Compose-based Airflow environment.
Before starting it, ensure Docker Engine and the Docker Compose plugin
are installed and running, and review the Airflow and warehouse values
in `.env`.

From the repository root:

```bash
docker compose up --build -d
docker compose ps
```

Open the Airflow UI at `http://localhost:8080` (unless
`AIRFLOW_WEBSERVER_PORT` is configured to another host port). Sign in
with the administrator credentials configured in `.env`, locate the
AMR pipeline DAG, and trigger a run. Inspect task states and logs in
Airflow to diagnose failures.

The Airflow worker must be able to access the project code, source data,
pipeline data directories, and the configured PostgreSQL endpoint.
Check the Compose configuration and environment values if a task cannot
resolve a mounted path or connect to the warehouse.

To stop the Compose environment:

```bash
docker compose down
```

To stop it and remove the Compose-managed volumes as well (destructive
to persisted service data):

```bash
docker compose down --volumes
```

Use the individual runner commands above for targeted development and
troubleshooting. The Airflow DAG is the recommended entry point for a
complete orchestrated pipeline run.

### What a Successful Pipeline Run Looks Like
![Successful Pipeline Run](images/successful_dag_run.png)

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

The current implementation does not perform real-time or streaming ingestion, causal inference, or clinical decision-making. Dryad API acquisition is supported, but remote download availability depends on Dryad account eligibility.

## Project structure

The repository is organized around the medallion layers, reusable
transformation logic, execution scripts, tests, and project
documentation.

```text
amr-data-pipeline/
├── data/
│   ├── source/                 # Downloaded ARMD source CSV files
│   ├── bronze/                 # Ingested source snapshots
│   ├── silver/                 # Standardized Silver Parquet datasets
│   ├── gold/                   # Analytical Gold Parquet datasets
│   └── profiling/              # Data profiling outputs and reports
├── scripts/
│   ├── ingestion/              # Source acquisition and Bronze ingestion runners
│   ├── profiling/              # Source and Silver profiling scripts
│   └── transformations/        # Silver and Gold transformation runners
├── src/
│   └── amr_pipeline/
│       ├── transformations/
│       │   ├── silver/         # Silver transformation implementations
│       │   └── gold/           # Gold transformation implementations
│       ├── runners/            # Shared transformation runner utilities
│       └── ...                 # Shared pipeline utilities
├── dags/                       # Airflow DAG definitions
├── tests/
│   ├── unit/                    # Unit tests for transformations, runners, and utilities
│   └── ...                      # Shared fixtures and additional test modules
├── docs/                       # Project documentation
├── pyproject.toml              # Project metadata and dependencies
├── uv.lock                     # Locked dependency versions
└── README.md
```

This is a conceptual guide to the main project areas. Individual files
and subdirectories may evolve as the pipeline develops.

### Key directories

| Path | Purpose |
|---|---|
| `data/source/` | Manually downloaded source datasets from Dryad |
| `data/bronze/` | Raw ingested snapshots and ingestion metadata |
| `data/silver/` | Standardized and validated Parquet datasets |
| `data/gold/` | Five implemented analytical Parquet datasets and run reports |
| `data/profiling/` | Profiling results used to understand source quality and relationships |
| `scripts/ingestion/` | Scripts for wildcard or individual Bronze ingestion |
| `scripts/profiling/` | Reusable profiling entry points |
| `scripts/transformations/` | Silver and Gold runner scripts |
| `src/amr_pipeline/transformations/` | Transformation implementation modules |
| `src/amr_pipeline/runners/` | Shared execution, validation, and publication logic |
| `tests/` | Automated tests for transformation and pipeline behaviour |
| `docs/` | Data dictionaries, specifications, and supporting documentation |

## Project limitations

The first implementation prioritizes a working, testable local batch pipeline. The following are outside the initial scope:

- Real-time or streaming ingestion.
- Distributed Spark clusters.
- Cloud-based data storage.
- Kubernetes-based deployment.
- Production-grade high availability.
- Automated pipeline alerting and notifications.
- Causal inference or clinical decision-making.
- Unvalidated automatic susceptibility inference.

These capabilities may be considered later if project requirements justify them.

## Documentation

The `docs/` directory contains the detailed technical specifications
that complement this README:

| Document | Description |
|---|---|
| `project_design.md` | Project scope, architecture, design decisions, and implementation context |
| `source_profiling_report.md` | Source-level profiling findings and relationship analysis |
| `transformation_and_dq_rules.md` | Transformation rules and data-quality expectations |
| `silver_data_dictionary.md` | Silver dataset schemas, column definitions, and grains |
| `gold_dataset_and_metrics.md` | Gold dataset grains, schemas, metrics, and analytical limitations |
| `data_quality_report.md` | Investigated data-quality findings and handling decisions |

The README provides the project overview and execution guide. Refer
to the relevant specification for detailed transformation contracts
and metric definitions.

## Contributing

This is an evolving data engineering project. Suggestions, issue reports, and discussions about data modeling, transformation correctness, testing, and pipeline design are welcome.

When proposing changes to transformation logic, include the reasoning behind the change and update the relevant tests and data-quality checks.

## Disclaimer

This project is intended for data engineering, research, and exploratory analysis using the ARMD dataset. It is not intended to guide patient treatment, replace clinical judgment, or provide clinical recommendations.
