
"""Helpers for staging Silver transformation outputs."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame


@dataclass(frozen=True, slots=True)
class StagedOutputs:
    """Locations of the staged Silver and quarantine datasets."""

    run_id: str
    staging_path: Path
    silver_path: Path
    quarantine_path: Path


def create_staging_paths(
    staging_root: Path,
    run_id: str,
) -> StagedOutputs:
    """Create the run-specific staging directory and return output paths.

    The directory layout is:

        <staging_root>/
            <run_id>/
                silver/
                quarantine/

    Existing run directories are rejected to avoid overwriting staged data.
    """

    if not run_id or not run_id.strip():
        raise ValueError("run_id must be a non-empty string.")

    staging_root = Path(staging_root)
    staging_path = staging_root / run_id

    staging_path.mkdir(parents=True, exist_ok=False)

    return StagedOutputs(
        run_id=run_id,
        staging_path=staging_path,
        silver_path=staging_path / "silver",
        quarantine_path=staging_path / "quarantine",
    )


def write_staged_outputs(
    silver_df: DataFrame,
    quarantine_df: DataFrame,
    staged_outputs: StagedOutputs,
) -> None:
    """Persist Silver and quarantine DataFrames as Parquet datasets.

    Both outputs are written in error-if-exists mode. This prevents an
    accidental overwrite if a staging path already contains data.

    The function does not remove partially written output if either write
    fails. Preserving it makes the failed run easier to investigate.
    """

    if silver_df is None:
        raise ValueError("silver_df cannot be None.")

    if quarantine_df is None:
        raise ValueError("quarantine_df cannot be None.")

    if staged_outputs.silver_path.exists():
        raise FileExistsError(
            f"Staged Silver output already exists: "
            f"{staged_outputs.silver_path}"
        )

    if staged_outputs.quarantine_path.exists():
        raise FileExistsError(
            f"Staged quarantine output already exists: "
            f"{staged_outputs.quarantine_path}"
        )

    silver_df.write.mode("errorifexists").parquet(
        str(staged_outputs.silver_path)
    )

    quarantine_df.write.mode("errorifexists").parquet(
        str(staged_outputs.quarantine_path)
    )
