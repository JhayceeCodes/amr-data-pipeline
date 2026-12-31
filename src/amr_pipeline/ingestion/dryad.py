
"""Dryad API integration for AMR source data acquisition."""

import hashlib
import os
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from amr_pipeline.utils.checksums import calculate_sha256


REQUIRED_FILES = [
    "implied_susceptibility_rules.csv",
    "microbiology_cultures_implied_susceptibility.csv",
    "microbiology_culture_prior_infecting_organism.csv",
    "microbiology_cultures_microbial_resistance.csv",
    "microbiology_cultures_antibiotic_class_exposure.csv",
    "microbiology_cultures_antibiotic_subtype_exposure.csv",
    "microbiology_cultures_cohort.csv",
    "microbiology_cultures_prior_med.csv",
    "microbiology_cultures_priorprocedures.csv",
]

DRYAD_BASE_URL = "https://datadryad.org"
DRYAD_TOKEN_URL = f"{DRYAD_BASE_URL}/oauth/token"

CHUNK_SIZE = 1024 * 1024
REQUEST_TIMEOUT = 30
DOWNLOAD_TIMEOUT = (30, 120)


def get_access_token() -> tuple[str, int]:
    """Obtain an OAuth2 access token from Dryad."""
    client_id = os.getenv("DRYAD_CLIENT_ID")
    client_secret = os.getenv("DRYAD_CLIENT_SECRET")

    if not client_id or not client_secret:
        raise RuntimeError(
            "DRYAD_CLIENT_ID and DRYAD_CLIENT_SECRET must be configured."
        )

    response = requests.post(
        DRYAD_TOKEN_URL,
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "grant_type": "client_credentials",
        },
        headers={"Accept": "application/json"},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()

    try:
        token_data = response.json()
    except ValueError as exc:
        raise RuntimeError(
            "Dryad returned an invalid JSON token response."
        ) from exc

    access_token = token_data.get("access_token")
    expires_in = token_data.get("expires_in")

    if not access_token or not expires_in:
        raise RuntimeError("Dryad returned an invalid token response.")

    return access_token, int(expires_in)


def get_dataset_files(
    access_token: str,
    version_id: int,
) -> list[dict]:
    """Retrieve files associated with a Dryad dataset version."""
    url = f"{DRYAD_BASE_URL}/api/v2/versions/{version_id}/files"

    response = requests.get(
        url,
        headers={
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
        },
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()

    try:
        data = response.json()
        files = data["_embedded"]["stash:files"]
    except (ValueError, KeyError, TypeError) as exc:
        raise RuntimeError(
            "Dryad returned an invalid dataset file manifest."
        ) from exc

    if not isinstance(files, list):
        raise RuntimeError("Dryad dataset manifest does not contain a file list.")

    return files


def get_required_files(files: list[dict]) -> dict[str, dict]:
    """Match required source filenames against the Dryad manifest."""
    available_files = {
        file["path"]: file
        for file in files
        if isinstance(file, dict) and isinstance(file.get("path"), str)
    }

    missing_files = set(REQUIRED_FILES) - available_files.keys()

    if missing_files:
        raise RuntimeError(
            f"Required files missing from Dryad: {sorted(missing_files)}"
        )

    return {
        filename: available_files[filename]
        for filename in REQUIRED_FILES
    }


def create_download_session() -> requests.Session:
    """Create an HTTP session with retries for transient server errors."""
    retry_strategy = Retry(
        total=3,
        connect=3,
        read=3,
        status=3,
        backoff_factor=2,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )

    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)

    return session


def download_file(
    access_token: str,
    metadata: dict,
    destination: Path,
    force: bool = False,
) -> str:
    """
    Download and verify one Dryad file.

    The file is streamed to a temporary path and published only after
    its expected size and SHA-256 checksum have been verified.

    Returns:
        "downloaded" or "skipped".

    Raises:
        RuntimeError: If Dryad rejects the download.
        ValueError: If file metadata or downloaded content is invalid.
        requests.RequestException: For other HTTP/network failures.
    """
    filename = metadata["path"]
    expected_size = int(metadata["size"])
    expected_digest = metadata["digest"].lower()
    digest_type = metadata["digestType"]

    if digest_type.lower() != "sha-256":
        raise ValueError(
            f"Unsupported checksum type for {filename}: {digest_type}"
        )

    if expected_size < 0:
        raise ValueError(f"Invalid expected file size for {filename}.")

    if len(expected_digest) != 64:
        raise ValueError(f"Invalid SHA-256 digest for {filename}.")

    try:
        bytes.fromhex(expected_digest)
    except ValueError as exc:
        raise ValueError(
            f"Invalid SHA-256 digest for {filename}."
        ) from exc

    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)

    final_path = destination / filename
    temp_path = destination / f".{filename}.part"

    # Avoid overwriting an existing valid file unnecessarily.
    if final_path.is_symlink():
        raise ValueError(
            f"Symbolic links are not supported: {final_path}"
        )

    if final_path.exists() and not force:
        if (
            final_path.is_file()
            and final_path.stat().st_size == expected_size
            and calculate_sha256(final_path) == expected_digest
        ):
            return "skipped"

    download_href = metadata["_links"]["stash:download"]["href"]

    if download_href.startswith("https://"):
        download_url = download_href
    else:
        download_url = f"{DRYAD_BASE_URL}{download_href}"

    session = create_download_session()

    try:
        with session.get(
            download_url,
            headers={
                "Authorization": f"Bearer {access_token}",
            },
            stream=True,
            timeout=DOWNLOAD_TIMEOUT,
        ) as response:

            try:
                response.raise_for_status()
            except requests.HTTPError as exc:
                if response.status_code == 429:
                    try:
                        error_details = response.json()
                    except ValueError:
                        error_details = response.text

                    raise RuntimeError(
                        "Dryad rejected the download request (HTTP 429). "
                        "This may indicate an account download restriction. "
                        f"Response: {error_details}"
                    ) from exc

                raise

            sha256 = hashlib.sha256()
            downloaded_size = 0

            with temp_path.open("wb") as file:
                for chunk in response.iter_content(
                    chunk_size=CHUNK_SIZE
                ):
                    if not chunk:
                        continue

                    file.write(chunk)
                    sha256.update(chunk)
                    downloaded_size += len(chunk)

        if downloaded_size != expected_size:
            raise ValueError(
                f"Size mismatch for {filename}: "
                f"expected {expected_size}, got {downloaded_size}"
            )

        actual_digest = sha256.hexdigest()

        if actual_digest != expected_digest:
            raise ValueError(
                f"SHA-256 mismatch for {filename}: "
                f"expected {expected_digest}, got {actual_digest}"
            )

        # Publish the file only after successful verification.
        os.replace(temp_path, final_path)

        return "downloaded"

    finally:
        session.close()

        if temp_path.exists():
            temp_path.unlink()
