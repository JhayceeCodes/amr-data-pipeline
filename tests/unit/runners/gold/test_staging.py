from pathlib import Path
from unittest.mock import Mock

import pytest

from amr_pipeline.runners.gold.staging import (
    StagedOutput,
    create_staging_path,
    write_staged_output,
)


def test_create_staging_path_successfully(
    tmp_path: Path,
) -> None:
    staging_root = tmp_path / "_staging"

    staged = create_staging_path(
        staging_root=staging_root,
        run_id="run-001",
    )

    assert staged.run_id == "run-001"
    assert staged.staging_path == staging_root / "run-001"
    assert staged.gold_path == staged.staging_path / "gold"

    assert staged.staging_path.is_dir()
    assert not staged.gold_path.exists()


def test_create_staging_path_creates_parent_directories(
    tmp_path: Path,
) -> None:
    staging_root = tmp_path / "data" / "gold" / "_staging"

    staged = create_staging_path(
        staging_root=staging_root,
        run_id="run-001",
    )

    assert staged.staging_path.is_dir()


@pytest.mark.parametrize(
    "run_id",
    [
        "",
        " ",
        ".",
        "..",
        "../outside",
        "nested/run-001",
    ],
)
def test_create_staging_path_rejects_invalid_run_id(
    tmp_path: Path,
    run_id: str,
) -> None:
    with pytest.raises(ValueError, match="run_id"):
        create_staging_path(
            staging_root=tmp_path / "_staging",
            run_id=run_id,
        )


def test_create_staging_path_rejects_existing_run_directory(
    tmp_path: Path,
) -> None:
    staging_root = tmp_path / "_staging"
    existing_path = staging_root / "run-001"

    existing_path.mkdir(parents=True)

    with pytest.raises(FileExistsError):
        create_staging_path(
            staging_root=staging_root,
            run_id="run-001",
        )


def test_write_staged_output_successfully(
    tmp_path: Path,
) -> None:
    staged = create_staging_path(
        staging_root=tmp_path / "_staging",
        run_id="run-001",
    )

    parquet_writer = Mock()
    parquet_writer.mode.return_value = parquet_writer

    dataframe = Mock()
    dataframe.write = parquet_writer

    write_staged_output(
        gold_df=dataframe,
        staged_output=staged,
    )

    parquet_writer.mode.assert_called_once_with("errorifexists")

    parquet_writer.parquet.assert_called_once_with(
        str(staged.gold_path)
    )


def test_write_staged_output_rejects_none_dataframe(
    tmp_path: Path,
) -> None:
    staged = create_staging_path(
        staging_root=tmp_path / "_staging",
        run_id="run-001",
    )

    with pytest.raises(ValueError, match="gold_df"):
        write_staged_output(
            gold_df=None,
            staged_output=staged,
        )


def test_write_staged_output_rejects_invalid_staged_output(
    tmp_path: Path,
) -> None:
    with pytest.raises(TypeError, match="StagedOutput"):
        write_staged_output(
            gold_df=Mock(),
            staged_output=tmp_path / "invalid",
        )


def test_write_staged_output_requires_existing_staging_directory(
    tmp_path: Path,
) -> None:
    staged = StagedOutput(
        run_id="run-001",
        staging_path=tmp_path / "_staging" / "run-001",
        gold_path=tmp_path / "_staging" / "run-001" / "gold",
    )

    with pytest.raises(FileNotFoundError, match="Staging directory"):
        write_staged_output(
            gold_df=Mock(),
            staged_output=staged,
        )


def test_write_staged_output_rejects_existing_gold_path(
    tmp_path: Path,
) -> None:
    staged = create_staging_path(
        staging_root=tmp_path / "_staging",
        run_id="run-001",
    )

    staged.gold_path.mkdir()

    with pytest.raises(FileExistsError, match="already exists"):
        write_staged_output(
            gold_df=Mock(),
            staged_output=staged,
        )


def test_write_staged_output_preserves_staging_on_write_failure(
    tmp_path: Path,
) -> None:
    staged = create_staging_path(
        staging_root=tmp_path / "_staging",
        run_id="run-001",
    )

    parquet_writer = Mock()
    parquet_writer.mode.return_value = parquet_writer
    parquet_writer.parquet.side_effect = RuntimeError("Spark write failed")

    dataframe = Mock()
    dataframe.write = parquet_writer

    with pytest.raises(RuntimeError, match="Spark write failed"):
        write_staged_output(
            gold_df=dataframe,
            staged_output=staged,
        )

    assert staged.staging_path.is_dir()