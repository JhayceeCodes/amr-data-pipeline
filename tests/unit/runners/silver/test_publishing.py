
from pathlib import Path

import pytest, shutil

from amr_pipeline.runners.silver.publishing import (
    publish_staged_outputs,
)
from amr_pipeline.runners.silver.staging import StagedOutputs


@pytest.fixture
def staged_outputs(tmp_path: Path) -> StagedOutputs:
    staging_path = tmp_path / "_staging" / "run-001"
    silver_path = staging_path / "silver"
    quarantine_path = staging_path / "quarantine"

    silver_path.mkdir(parents=True)
    quarantine_path.mkdir(parents=True)

    (silver_path / "part-000.parquet").write_text("silver")
    (quarantine_path / "part-000.parquet").write_text("quarantine")

    return StagedOutputs(
        run_id="run-001",
        staging_path=staging_path,
        silver_path=silver_path,
        quarantine_path=quarantine_path,
    )


def test_publish_staged_outputs_successfully(
    tmp_path: Path,
    staged_outputs: StagedOutputs,
) -> None:
    silver_path = tmp_path / "silver"
    quarantine_path = tmp_path / "quarantine"

    result = publish_staged_outputs(
        staged_outputs=staged_outputs,
        silver_path=silver_path,
        quarantine_path=quarantine_path,
    )

    assert result.status == "success"
    assert result.passed is True
    assert result.silver_published is True
    assert result.quarantine_published is True

    assert silver_path.is_dir()
    assert quarantine_path.is_dir()

    assert not staged_outputs.silver_path.exists()
    assert not staged_outputs.quarantine_path.exists()


def test_existing_silver_destination_prevents_publication(
    tmp_path: Path,
    staged_outputs: StagedOutputs,
) -> None:
    silver_path = tmp_path / "silver"
    quarantine_path = tmp_path / "quarantine"

    silver_path.mkdir()

    with pytest.raises(FileExistsError):
        publish_staged_outputs(
            staged_outputs=staged_outputs,
            silver_path=silver_path,
            quarantine_path=quarantine_path,
        )

    assert silver_path.is_dir()
    assert not quarantine_path.exists()

    assert staged_outputs.silver_path.is_dir()
    assert staged_outputs.quarantine_path.is_dir()


def test_existing_quarantine_destination_prevents_publication(
    tmp_path: Path,
    staged_outputs: StagedOutputs,
) -> None:
    silver_path = tmp_path / "silver"
    quarantine_path = tmp_path / "quarantine"

    quarantine_path.mkdir()

    with pytest.raises(FileExistsError):
        publish_staged_outputs(
            staged_outputs=staged_outputs,
            silver_path=silver_path,
            quarantine_path=quarantine_path,
        )

    assert not silver_path.exists()
    assert quarantine_path.is_dir()

    assert staged_outputs.silver_path.is_dir()
    assert staged_outputs.quarantine_path.is_dir()


def test_same_destination_paths_are_rejected(
    staged_outputs: StagedOutputs,
    tmp_path: Path,
) -> None:
    destination = tmp_path / "output"

    with pytest.raises(ValueError, match="different locations"):
        publish_staged_outputs(
            staged_outputs=staged_outputs,
            silver_path=destination,
            quarantine_path=destination,
        )


def test_missing_staged_silver_output_is_rejected(
    staged_outputs: StagedOutputs,
    tmp_path: Path,
) -> None:
    shutil.rmtree(staged_outputs.silver_path)

    with pytest.raises(
        FileNotFoundError,
        match="Staged Silver output",
    ):
        publish_staged_outputs(
            staged_outputs=staged_outputs,
            silver_path=tmp_path / "silver",
            quarantine_path=tmp_path / "quarantine",
        )


def test_missing_staged_quarantine_output_is_rejected(
    staged_outputs: StagedOutputs,
    tmp_path: Path,
) -> None:
    shutil.rmtree(staged_outputs.quarantine_path)

    with pytest.raises(
        FileNotFoundError,
        match="Staged quarantine output",
    ):
        publish_staged_outputs(
            staged_outputs=staged_outputs,
            silver_path=tmp_path / "silver",
            quarantine_path=tmp_path / "quarantine",
        )


def test_partial_publication_is_reported(
    tmp_path: Path,
    staged_outputs: StagedOutputs,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_rename = Path.rename

    def controlled_rename(
        self: Path,
        target: Path,
    ) -> Path:
        if self == staged_outputs.quarantine_path:
            raise OSError("Simulated quarantine publication failure")

        return original_rename(self, target)

    monkeypatch.setattr(Path, "rename", controlled_rename)

    silver_path = tmp_path / "silver"
    quarantine_path = tmp_path / "quarantine"

    result = publish_staged_outputs(
        staged_outputs=staged_outputs,
        silver_path=silver_path,
        quarantine_path=quarantine_path,
    )

    assert result.status == "partial"
    assert result.passed is False
    assert result.silver_published is True
    assert result.quarantine_published is False

    assert silver_path.is_dir()
    assert not quarantine_path.exists()

    # The unpublished staged quarantine output must be preserved.
    assert staged_outputs.quarantine_path.is_dir()
