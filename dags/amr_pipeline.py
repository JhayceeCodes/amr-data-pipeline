
"""Orchestrate the AMR data pipeline."""

from datetime import datetime, timedelta

from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.bash import BashOperator



BRONZE_INGESTIONS = {
    "ingest_cohort": "microbiology_cultures_cohort.csv",
    "ingest_microbial_resistance": (
        "microbiology_cultures_microbial_resistance.csv"
    ),
    "ingest_prior_infecting_organism": (
        "microbiology_culture_prior_infecting_organism.csv"
    ),
    "ingest_prior_medication": (
        "microbiology_cultures_prior_med.csv"
    ),
    "ingest_prior_procedure": (
        "microbiology_cultures_priorprocedures.csv"
    ),
    "ingest_antibiotic_class_exposure": (
        "microbiology_cultures_antibiotic_class_exposure.csv"
    ),
    "ingest_antibiotic_subtype_exposure": (
        "microbiology_cultures_antibiotic_subtype_exposure.csv"
    ),
    "ingest_implied_susceptibility": (
        "microbiology_cultures_implied_susceptibility.csv"
    ),
    "ingest_susceptibility_rules": (
        "implied_susceptibility_rules.csv"
    ),
}


SILVER_TRANSFORMATIONS = {
    "transform_silver_cohort": (
        "transform_silver_culture_cohort.py",
        "ingest_cohort",
    ),
    "transform_silver_microbial_resistance": (
        "transform_silver_microbial_resistance.py",
        "ingest_microbial_resistance",
    ),
    "transform_silver_prior_infecting_organism": (
        "transform_silver_prior_infecting_organism.py",
        "ingest_prior_infecting_organism",
    ),
    "transform_silver_prior_medication": (
        "transform_silver_prior_medication.py",
        "ingest_prior_medication",
    ),
    "transform_silver_prior_procedure": (
        "transform_silver_prior_procedure.py",
        "ingest_prior_procedure",
    ),
    "transform_silver_antibiotic_class_exposure": (
        "transform_silver_antibiotic_class_exposure.py",
        "ingest_antibiotic_class_exposure",
    ),
    "transform_silver_antibiotic_subtype_exposure": (
        "transform_silver_antibiotic_subtype_exposure.py",
        "ingest_antibiotic_subtype_exposure",
    ),
    "transform_silver_implied_susceptibility": (
        "transform_silver_implied_susceptibility.py",
        "ingest_implied_susceptibility",
    ),
    "transform_silver_susceptibility_rules": (
        "transform_silver_susceptibility_rules.py",
        "ingest_susceptibility_rules",
    ),
}


GOLD_TRANSFORMATIONS = {
    "transform_gold_resistance_history": (
        "transform_gold_resistance_history.py",
        ["transform_silver_microbial_resistance"],
    ),
    "transform_gold_antibiotic_susceptibility_trends": (
        "transform_gold_antibiotic_susceptibility_trends.py",
        ["transform_silver_cohort"],
    ),
    "transform_gold_procedure_susceptibility": (
        "transform_gold_procedure_susceptibility.py",
        [
            "transform_silver_cohort",
            "transform_silver_prior_procedure",
        ],
    ),
    "transform_gold_prior_infection_resistance": (
        "transform_gold_prior_infection_resistance.py",
        [
            "transform_silver_cohort",
            "transform_silver_prior_infecting_organism",
        ],
    ),
    "transform_gold_antibiotic_exposure_resistance": (
        "transform_gold_antibiotic_exposure_resistance.py",
        [
            "transform_silver_cohort",
            "transform_silver_prior_medication",
            "transform_silver_antibiotic_class_exposure",
            "transform_silver_antibiotic_subtype_exposure",
        ],
    ),
}


GOLD_WAREHOUSE_LOADS = {
    "load_gold_resistance_history": (
        "load_gold_resistance_history.py",
        "transform_gold_resistance_history",
    ),
    "load_gold_antibiotic_susceptibility_trends": (
        "load_gold_antibiotic_susceptibility_trends.py",
        "transform_gold_antibiotic_susceptibility_trends",
    ),
    "load_gold_procedure_susceptibility": (
        "load_gold_procedure_susceptibility.py",
        "transform_gold_procedure_susceptibility",
    ),
    "load_gold_prior_infection_resistance": (
        "load_gold_prior_infection_resistance.py",
        "transform_gold_prior_infection_resistance",
    ),
    "load_gold_antibiotic_exposure_resistance": (
        "load_gold_antibiotic_exposure_resistance.py",
        "transform_gold_antibiotic_exposure_resistance",
    ),
}

# PS: Explicitly define timezone when scheduling DAGs.
with DAG(
    dag_id="amr_pipeline",
    description="End-to-end AMR data engineering pipeline",
    start_date=datetime(2026, 12, 23),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["amr", "data-engineering"],
) as dag:

    # Bronze ingestion
    ingestion_tasks = {}

    with TaskGroup(group_id="bronze_ingestion"):
        acquire_source = BashOperator(
            task_id="acquire_source_data",
            bash_command=(
                "set -euo pipefail\n"
                "/opt/amr-venv/bin/python "
                "scripts/ingestion/acquire_source_data.py"
            ),
            cwd="/opt/amr",
        )

        for task_id, filename in BRONZE_INGESTIONS.items():
            ingestion_task = BashOperator(
                task_id=task_id,
                bash_command=(
                    "set -euo pipefail\n"
                    "/opt/amr-venv/bin/python "
                    f"scripts/ingestion/ingest_bronze.py {filename}"
                ),
                cwd="/opt/amr",
            )

            ingestion_tasks[task_id] = ingestion_task
            acquire_source >> ingestion_task

    # Silver transformations
    silver_tasks = {}

    with TaskGroup(group_id="silver_transformations"):
        for task_id, (script_name, ingestion_task_id) in (
            SILVER_TRANSFORMATIONS.items()
        ):
            silver_task = BashOperator(
                task_id=task_id,
                bash_command=(
                    "set -euo pipefail\n"
                    "/opt/amr-venv/bin/python "
                    f"scripts/transformations/{script_name}"
                ),
                cwd="/opt/amr",
            )

            silver_tasks[task_id] = silver_task

            ingestion_tasks[ingestion_task_id] >> silver_task

    # Gold transformations
    gold_tasks = {}

    with TaskGroup(group_id="gold_transformations"):
        for task_id, (script_name, silver_dependencies) in (
            GOLD_TRANSFORMATIONS.items()
        ):
            gold_task = BashOperator(
                task_id=task_id,
                bash_command=(
                    "set -euo pipefail\n"
                    "/opt/amr-venv/bin/python "
                    f"scripts/transformations/{script_name}"
                ),
                cwd="/opt/amr",
            )

            gold_tasks[task_id] = gold_task

            # Connect each Gold task to its required Silver tasks.
            for silver_task_id in silver_dependencies:
                silver_tasks[silver_task_id] >> gold_task


    # PostgreSQL warehouse loading
    loading_tasks = {}

    with TaskGroup(group_id="warehouse_loading"):

        initialize_warehouse = BashOperator(
            task_id="initialize_warehouse",
            bash_command=(
                "set -euo pipefail\n"
                "/opt/amr-venv/bin/python "
                "-m amr_pipeline.migrations.runner"
            ),
            cwd="/opt/amr",
        )

        for task_id, (script_name, gold_task_id) in (
                GOLD_WAREHOUSE_LOADS.items()
        ):
            loading_task = BashOperator(
                task_id=task_id,
                bash_command=(
                    "set -euo pipefail\n"
                    "/opt/amr-venv/bin/python "
                    f"scripts/loading/{script_name}"
                ),
                cwd="/opt/amr",
            )

            loading_tasks[task_id] = loading_task

            initialize_warehouse >> loading_task
            gold_tasks[gold_task_id] >> loading_task