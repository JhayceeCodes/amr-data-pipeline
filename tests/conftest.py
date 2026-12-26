"""Shared pytest fixtures for the AMR data pipeline tests."""

import pytest
from pyspark.sql import SparkSession

from amr_pipeline.spark import create_spark_session


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Provide a shared local Spark session for the test suite."""
    session = create_spark_session("AMR-Pytest")

    yield session

    session.stop()


@pytest.fixture
def matching_output_fingerprints() -> dict[str, str]:
    return {
        "silver_output": "b" * 64,
        "quarantine_output": "c" * 64,
    }