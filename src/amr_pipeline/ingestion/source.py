
"""Source data acquisition and validation for the AMR pipeline."""

import logging
import os
from pathlib import Path
from collections.abc import Iterable

from amr_pipeline.config import PROJECT_ROOT
from amr_pipeline.ingestion.dryad import (
    REQUIRED_FILES,
    download_file,
    get_access_token,
    get_dataset_files,
    get_required_files,
)

logger = logging.getLogger(__name__)

SOURCE_DIR = PROJECT_ROOT / "data" / "source"

# This is the Dryad API version ID, not the human-readable version number.
DEFAULT_DRYAD_VERSION_ID = 403223


def validate_local_files(
    filenames: Iterable[str] | None = None,
) -> list[Path]:
    """Verify that the selected source CSV files exist locally."""

    selected_files = list(filenames or REQUIRED_FILES)
    missing_files: list[str] = []
    invalid_files: list[str] = []
    available_paths: list[Path] = []

    for filename in selected_files:
        if filename not in REQUIRED_FILES:
            raise ValueError(f"Unsupported source filename: {filename}")

        file_path = SOURCE_DIR / filename

        if file_path.is_symlink():
            invalid_files.append(f"{filename} (symbolic link)")
        elif not file_path.is_file():
            missing_files.append(filename)
        elif file_path.stat().st_size == 0:
            invalid_files.append(f"{filename} (empty file)")
        else:
            available_paths.append(file_path)

    if missing_files or invalid_files:
        details = []

        if missing_files:
            details.append(f"Missing files: {missing_files}")

        if invalid_files:
            details.append(f"Invalid files: {invalid_files}")

        raise FileNotFoundError(
            "Source data validation failed. " + "; ".join(details)
        )

    logger.info(
        "Local source validation passed: %d file(s).",
        len(available_paths),
    )

    return available_paths


def acquire_from_dryad(
    filenames: Iterable[str] | None = None,
    force: bool = False,
) -> dict[str, str]:
    """Download and verify selected source files from Dryad.

    Every selected file is attempted independently. The function raises
    an aggregated error if any required download fails.
    """

    selected_files = list(filenames or REQUIRED_FILES)

    unknown_files = set(selected_files) - set(REQUIRED_FILES)

    if unknown_files:
        raise ValueError(
            f"Unsupported source filenames: {sorted(unknown_files)}"
        )

    version_id = int(
        os.getenv(
            "DRYAD_VERSION_ID",
            str(DEFAULT_DRYAD_VERSION_ID),
        )
    )

    logger.info(
        "Starting Dryad acquisition for %d file(s).",
        len(selected_files),
    )

    access_token, expires_in = get_access_token()

    logger.info(
        "Dryad authentication successful. Token lifetime: %d seconds.",
        expires_in,
    )

    manifest_files = get_dataset_files(
        access_token=access_token,
        version_id=version_id,
    )

    required_manifest = get_required_files(manifest_files)

    results: dict[str, str] = {}
    failures: dict[str, str] = {}

    for filename in selected_files:
        metadata = required_manifest[filename]

        try:
            result = download_file(
                access_token=access_token,
                metadata=metadata,
                destination=SOURCE_DIR,
                force=force,
            )

            results[filename] = result

            logger.info(
                "Dryad acquisition %s: %s",
                result,
                filename,
            )

        except Exception as exc:
            failures[filename] = str(exc)

            logger.exception(
                "Failed to acquire source file: %s",
                filename,
            )

    if failures:
        failure_summary = "\n".join(
            f"- {filename}: {reason}"
            for filename, reason in failures.items()
        )

        raise RuntimeError(
            "Dryad source acquisition failed for "
            f"{len(failures)} file(s):\n{failure_summary}"
        )

    logger.info(
        "Dryad acquisition completed successfully. "
        "Downloaded: %d; skipped: %d.",
        sum(result == "downloaded" for result in results.values()),
        sum(result == "skipped" for result in results.values()),
    )

    return results


def acquire_source_data(
    filenames: Iterable[str] | None = None,
    force: bool = False,
    source: str | None = None,
) -> dict[str, str]:
    """Acquire and validate source files using the configured source."""

    selected_source = (
        source or os.getenv("ARMD_SOURCE", "local")
    ).strip().lower()

    selected_files = list(filenames or REQUIRED_FILES)

    if not selected_files:
        raise ValueError("At least one source file must be selected.")

    logger.info(
        "Source acquisition started. Source: %s",
        selected_source,
    )

    if selected_source == "local":
        if force:
            raise ValueError(
                "--force is only applicable when ARMD_SOURCE=dryad."
            )

        paths = validate_local_files(selected_files)

        results = {
            path.name: "available"
            for path in paths
        }

    elif selected_source == "dryad":
        results = acquire_from_dryad(
            filenames=selected_files,
            force=force,
        )

        # Verify the final files independently of the download result.
        validate_local_files(selected_files)

    else:
        raise ValueError(
            f"Unsupported ARMD_SOURCE value: {selected_source!r}. "
            "Expected 'local' or 'dryad'."
        )

    logger.info(
        "Source acquisition completed successfully for %d file(s).",
        len(results),
    )

    return results
