from pathlib import Path

import pytest

from amr_pipeline.runners.gold.publishing import (
    PublicationResult,
    publish_staged_output,
)
from amr_pipeline.runners.gold.staging import (
    StagedOutput,
    create_staging_path,
)


@pytest.fixture
def staged_output(tmp_path: Path) -> StagedOutput:
    staged = create_staging_path(
        staging_root=tmp_path / "_staging",
        run_id="run-001",
    )

    staged.gold_path.mkdir()

    (staged.gold_path / "part-00000.parquet").write_text(
        "test-data",
        encoding="utf-8",
    )

    return staged


def test_publish_staged_output_successfully(
    staged_output: StagedOutput,
    tmp_path: Path,
) -> None:
    gold_path = tmp_path / "gold" / "gold_test"

    result = publish_staged_output(
        staged_output=staged_output,
        gold_path=gold_path,
    )

    assert isinstance(result, PublicationResult)
    assert result.gold_published is True
    assert result.status == "success"
    assert result.error is None
    assert result.passed is True

    assert result.published_output is True
    assert result.published_outputs == {"gold": True}

    assert gold_path.is_dir()
    assert (
        gold_path / "part-00000.parquet"
    ).read_text(encoding="utf-8") == "test-data"

    assert not staged_output.gold_path.exists()


def test_publish_staged_output_creates_parent_directory(
    staged_output: StagedOutput,
    tmp_path: Path,
) -> None:
    gold_path = tmp_path / "nested" / "gold" / "dataset"

    result = publish_staged_output(
        staged_output=staged_output,
        gold_path=gold_path,
    )

    assert result.passed is True
    assert gold_path.is_dir()


def test_publish_staged_output_rejects_existing_destination(
    staged_output: StagedOutput,
    tmp_path: Path,
) -> None:
    gold_path = tmp_path / "gold" / "dataset"
    gold_path.mkdir(parents=True)

    with pytest.raises(FileExistsError, match="Refusing to overwrite"):
        publish_staged_output(
            staged_output=staged_output,
            gold_path=gold_path,
        )

    # Existing data must remain intact.
    assert gold_path.is_dir()

    # Staged output must also remain intact.
    assert staged_output.gold_path.is_dir()


def test_publish_staged_output_rejects_missing_staged_dataset(
    tmp_path: Path,
) -> None:
    staging_path = tmp_path / "_staging" / "run-001"
    staging_path.mkdir(parents=True)

    staged = StagedOutput(
        run_id="run-001",
        staging_path=staging_path,
        gold_path=staging_path / "gold",
    )

    with pytest.raises(FileNotFoundError, match="Staged Gold output"):
        publish_staged_output(
            staged_output=staged,
            gold_path=tmp_path / "gold" / "dataset",
        )


def test_publish_staged_output_rejects_invalid_staged_output(
    tmp_path: Path,
) -> None:
    with pytest.raises(TypeError, match="StagedOutput"):
        publish_staged_output(
            staged_output=tmp_path / "invalid",
            gold_path=tmp_path / "gold" / "dataset",
        )


def test_publish_staged_output_rejects_same_source_and_destination(
    staged_output: StagedOutput,
) -> None:
    with pytest.raises(ValueError, match="different locations"):
        publish_staged_output(
            staged_output=staged_output,
            gold_path=staged_output.gold_path,
        )


def test_publish_staged_output_reports_publication_failure(
    staged_output: StagedOutput,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gold_path = tmp_path / "gold" / "dataset"

    original_rename = Path.rename

    def fail_rename(
        self: Path,
        target: Path,
    ) -> Path:
        if self == staged_output.gold_path:
            raise OSError("Simulated rename failure")

        return original_rename(self, target)

    monkeypatch.setattr(
        Path,
        "rename",
        fail_rename,
    )

    result = publish_staged_output(
        staged_output=staged_output,
        gold_path=gold_path,
    )

    assert result.gold_published is False
    assert result.status == "failed"
    assert "OSError" in result.error
    assert result.passed is False

    # Failed publication must preserve staged data.
    assert staged_output.gold_path.is_dir()
    assert not gold_path.exists()


def test_publication_result_properties() -> None:
    result = PublicationResult(
        gold_published=True,
        status="success",
    )

    assert result.passed is True
    assert result.published_output is True
    assert result.published_outputs == {"gold": True}