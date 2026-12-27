"""Helpers for staging Gold transformation outputs."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame


@dataclass(frozen=True, slots=True)
class StagedOutput:
    """Location of a staged Gold transformation output."""

    run_id: str
    staging_path: Path
    gold_path: Path


def create_staging_path(
    staging_root: Path,
    run_id: str,
) -> StagedOutput:
    """Create a run-specific staging directory.

    Directory layout:

        <staging_root>/
            <run_id>/
                gold/

    Existing run directories are rejected to prevent accidental
    overwriting of staged data.
    """

    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("run_id must be a non-empty string.")

    if Path(run_id).name != run_id or run_id in {".", ".."}:
        raise ValueError(
            "run_id must be a single directory name without path separators."
        )

    staging_root = Path(staging_root)
    staging_path = staging_root / run_id

    staging_path.mkdir(
        parents=True,
        exist_ok=False,
    )

    return StagedOutput(
        run_id=run_id,
        staging_path=staging_path,
        gold_path=staging_path / "gold",
    )


def write_staged_output(
    gold_df: DataFrame,
    staged_output: StagedOutput,
) -> None:
    """Persist a Gold DataFrame as a staged Parquet dataset.

    The output is written in error-if-exists mode.

    A partially written output is deliberately preserved if Spark
    raises an exception. This allows the failed run to be investigated.
    """

    if gold_df is None:
        raise ValueError("gold_df cannot be None.")

    if not isinstance(staged_output, StagedOutput):
        raise TypeError(
            "staged_output must be a StagedOutput instance."
        )

    if not staged_output.staging_path.is_dir():
        raise FileNotFoundError(
            "Staging directory does not exist: "
            f"{staged_output.staging_path}"
        )

    if staged_output.gold_path.exists():
        raise FileExistsError(
            "Staged Gold output already exists: "
            f"{staged_output.gold_path}"
        )

    gold_df.write.mode("errorifexists").parquet(
        str(staged_output.gold_path)
    )