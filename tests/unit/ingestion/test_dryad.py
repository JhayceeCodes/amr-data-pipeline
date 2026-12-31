
"""Tests for Dryad API authentication and metadata retrieval."""

import os

import pytest
from dotenv import load_dotenv

from amr_pipeline.ingestion.dryad import (
    REQUIRED_FILES,
    get_access_token,
    get_dataset_files,
    get_required_files,
)


# Load local environment variables for development tests.
load_dotenv()

DRYAD_VERSION_ID = int(
    os.getenv("DRYAD_VERSION_ID", "403223")
)

DRYAD_CREDENTIALS_AVAILABLE = bool(
    os.getenv("DRYAD_CLIENT_ID")
    and os.getenv("DRYAD_CLIENT_SECRET")
)


pytestmark = pytest.mark.skipif(
    not DRYAD_CREDENTIALS_AVAILABLE,
    reason="Dryad API credentials are not configured.",
)


@pytest.fixture(scope="module")
def access_token() -> tuple[str, int]:
    """Obtain an access token for the test module."""
    return get_access_token()


@pytest.fixture(scope="module")
def dataset_manifest(access_token: tuple[str, int]) -> list[dict]:
    """Retrieve the Dryad dataset file manifest."""
    token, _ = access_token

    return get_dataset_files(
        access_token=token,
        version_id=DRYAD_VERSION_ID,
    )


def test_dryad_authentication(
    access_token: tuple[str, int],
) -> None:
    """Verify that Dryad authentication returns a valid token."""
    token, expires_in = access_token

    assert isinstance(token, str)
    assert token
    assert isinstance(expires_in, int)
    assert expires_in > 0


def test_dryad_metadata_retrieval(
    dataset_manifest: list[dict],
) -> None:
    """Verify that the dataset manifest is retrieved successfully."""
    assert isinstance(dataset_manifest, list)
    assert dataset_manifest

    for file_metadata in dataset_manifest:
        assert "path" in file_metadata
        assert "size" in file_metadata
        assert "digest" in file_metadata
        assert "digestType" in file_metadata


def test_dryad_required_files(
    dataset_manifest: list[dict],
) -> None:
    """Verify that all required AMR files exist in the manifest."""
    required_files = get_required_files(dataset_manifest)

    assert len(required_files) == len(REQUIRED_FILES)
    assert set(required_files) == set(REQUIRED_FILES)

    for filename, metadata in required_files.items():
        assert metadata["path"] == filename
        assert metadata["size"] > 0
        assert metadata["digestType"].lower() == "sha-256"
        assert len(metadata["digest"]) == 64
        assert "_links" in metadata
        assert "stash:download" in metadata["_links"]
