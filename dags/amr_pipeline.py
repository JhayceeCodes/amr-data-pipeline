"""Orchestrate the AMR data pipeline."""

from datetime import datetime, timedelta

from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.bash import BashOperator


INGESTION_DATASETS = {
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


with DAG(
    dag_id="amr_pipeline",
    description="End-to-end AMR data engineering pipeline",
    start_date=datetime(2026, 12, 23),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["amr", "data-engineering"],
) as dag:
    ingestion_tasks = {}

    with TaskGroup(group_id="bronze_ingestion") as bronze_ingestion:

        for task_id, filename in INGESTION_DATASETS.items():
            ingestion_task = BashOperator(
                task_id=task_id,
                bash_command=f"""
                    set -euo pipefail

                    cd /opt/amr

                    /opt/amr-venv/bin/python \
                        scripts/ingestion/ingest_bronze.py \
                        {filename}
                """,
            )

            ingestion_tasks[task_id] = ingestion_task

    silver_tasks = {}

    with TaskGroup(
            group_id="silver_transformations"
    ) as silver_transformations:

        for task_id, (script_name, ingestion_task_id) in (
                SILVER_TRANSFORMATIONS.items()
        ):
            silver_task = BashOperator(
                task_id=task_id,
                bash_command=f"""
                    set -euo pipefail

                    cd /opt/amr

                    /opt/amr-venv/bin/python \
                        scripts/transformations/{script_name}
                """,
            )

            silver_tasks[task_id] = silver_task

            ingestion_tasks[ingestion_task_id] >> silver_task
