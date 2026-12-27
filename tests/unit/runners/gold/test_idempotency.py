import json

from pathlib import Path

import pytest

from amr_pipeline.runners.gold.idempotency import (
    check_gold_idempotency,
)


@pytest.fixture
def idempotency_paths(tmp_path: Path) -> dict:
    project_root = tmp_path

    source_paths = {
        "cohort": project_root / "data/silver/cohort",
        "procedure": project_root / "data/silver/procedure",
    }

    for name, path in source_paths.items():
        path.mkdir(parents=True)
        (path / "part.parquet").write_text(
            f"{name}-source",
            encoding="utf-8",
        )

    gold_path = project_root / "data/gold/gold_test"
    gold_path.mkdir(parents=True)
    (gold_path / "part.parquet").write_text(
        "gold-output",
        encoding="utf-8",
    )

    runs_dir = project_root / "data/gold/runs"
    runs_dir.mkdir(parents=True)

    return {
        "project_root": project_root,
        "source_paths": source_paths,
        "gold_path": gold_path,
        "runs_dir": runs_dir,
    }


def _write_successful_report(
    paths: dict,
    *,
    run_id: str = "previous-run",
    transformation_version: str = "1.0.0",
    transformation: str = "gold_test",
) -> dict:
    from amr_pipeline.utils.checksums import calculate_path_sha256

    source_fingerprints = {
        name: calculate_path_sha256(path)
        for name, path in paths["source_paths"].items()
    }

    fingerprints = {
        "sources": source_fingerprints,
        "gold_output": calculate_path_sha256(paths["gold_path"]),
    }

    report = {
        "run_id": run_id,
        "transformation": transformation,
        "transformation_version": transformation_version,
        "status": "success",
        "completed_at_utc": "2026-12-27T10:00:00+00:00",
        "source_paths": {
            name: path.relative_to(paths["project_root"]).as_posix()
            for name, path in paths["source_paths"].items()
        },
        "gold_path": paths["gold_path"].relative_to(
            paths["project_root"]
        ).as_posix(),
        "fingerprints": fingerprints,
    }

    report_path = paths["runs_dir"] / f"{run_id}.json"
    report_path.write_text(
        json.dumps(report),
        encoding="utf-8",
    )

    return report


def _check(paths: dict, **overrides):
    arguments = {
        "transformation": "gold_test",
        "transformation_version": "1.0.0",
        "source_paths": paths["source_paths"],
        "gold_path": paths["gold_path"],
        "runs_dir": paths["runs_dir"],
        "project_root": paths["project_root"],
    }
    arguments.update(overrides)

    return check_gold_idempotency(**arguments)


def test_check_gold_idempotency_reuses_matching_run(
    idempotency_paths: dict,
) -> None:
    _write_successful_report(idempotency_paths)

    result = _check(idempotency_paths)

    assert result.reusable is True
    assert result.reused_from_run_id == "previous-run"
    assert result.matched_report_path is not None
    assert set(result.fingerprints["sources"]) == {
        "cohort",
        "procedure",
    }
    assert result.fingerprints["gold_output"]


def test_check_gold_idempotency_rejects_changed_source(
    idempotency_paths: dict,
) -> None:
    _write_successful_report(idempotency_paths)

    source = idempotency_paths["source_paths"]["cohort"]
    (source / "part.parquet").write_text(
        "changed-source",
        encoding="utf-8",
    )

    result = _check(idempotency_paths)

    assert result.reusable is False
    assert "fingerprints differ" in result.reason


def test_check_gold_idempotency_rejects_changed_gold_output(
    idempotency_paths: dict,
) -> None:
    _write_successful_report(idempotency_paths)

    gold_path = idempotency_paths["gold_path"]
    (gold_path / "part.parquet").write_text(
        "modified-output",
        encoding="utf-8",
    )

    result = _check(idempotency_paths)

    assert result.reusable is False
    assert "fingerprints differ" in result.reason


def test_check_gold_idempotency_rejects_changed_transformation_version(
    idempotency_paths: dict,
) -> None:
    _write_successful_report(idempotency_paths)

    result = _check(
        idempotency_paths,
        transformation_version="2.0.0",
    )

    assert result.reusable is False
    assert "version differs" in result.reason


def test_check_gold_idempotency_rejects_changed_source_path(
    idempotency_paths: dict,
    tmp_path: Path,
) -> None:
    _write_successful_report(idempotency_paths)

    alternate_source = tmp_path / "alternate_cohort"
    alternate_source.mkdir()
    (alternate_source / "part.parquet").write_text(
        "cohort-source",
        encoding="utf-8",
    )

    result = _check(
        idempotency_paths,
        source_paths={
            "cohort": alternate_source,
            "procedure": idempotency_paths["source_paths"]["procedure"],
        },
    )

    assert result.reusable is False
    assert "source paths differ" in result.reason


def test_check_gold_idempotency_rejects_changed_source_names(
    idempotency_paths: dict,
) -> None:
    _write_successful_report(idempotency_paths)

    result = _check(
        idempotency_paths,
        source_paths={
            "cohort": idempotency_paths["source_paths"]["cohort"],
            "different_name": idempotency_paths["source_paths"]["procedure"],
        },
    )

    assert result.reusable is False
    assert "source dataset names differ" in result.reason


def test_check_gold_idempotency_requires_existing_gold_output(
    idempotency_paths: dict,
) -> None:
    import shutil

    _write_successful_report(idempotency_paths)
    shutil.rmtree(idempotency_paths["gold_path"])

    result = _check(idempotency_paths)

    assert result.reusable is False
    assert "Gold output does not exist" in result.reason


def test_check_gold_idempotency_requires_existing_sources(
    idempotency_paths: dict,
) -> None:
    import shutil

    _write_successful_report(idempotency_paths)
    shutil.rmtree(idempotency_paths["source_paths"]["cohort"])

    result = _check(idempotency_paths)

    assert result.reusable is False
    assert "does not exist" in result.reason


def test_check_gold_idempotency_ignores_failed_reports(
    idempotency_paths: dict,
) -> None:
    report = _write_successful_report(idempotency_paths)
    report["status"] = "failed"

    (idempotency_paths["runs_dir"] / "previous-run.json").write_text(
        json.dumps(report),
        encoding="utf-8",
    )

    result = _check(idempotency_paths)

    assert result.reusable is False
    assert "No previous successful" in result.reason


def test_check_gold_idempotency_ignores_invalid_json_reports(
    idempotency_paths: dict,
) -> None:
    (idempotency_paths["runs_dir"] / "invalid.json").write_text(
        "{invalid json",
        encoding="utf-8",
    )

    result = _check(idempotency_paths)

    assert result.reusable is False
    assert "No previous successful" in result.reason


def test_check_gold_idempotency_rejects_invalid_configuration(
    idempotency_paths: dict,
) -> None:
    with pytest.raises(ValueError, match="transformation"):
        _check(
            idempotency_paths,
            transformation=" ",
        )

    with pytest.raises(ValueError, match="source_paths"):
        _check(
            idempotency_paths,
            source_paths={},
        )


def test_check_gold_idempotency_does_not_modify_datasets(
    idempotency_paths: dict,
) -> None:
    _write_successful_report(idempotency_paths)

    source_file = (
        idempotency_paths["source_paths"]["cohort"] / "part.parquet"
    )
    gold_file = idempotency_paths["gold_path"] / "part.parquet"

    source_before = source_file.read_bytes()
    gold_before = gold_file.read_bytes()

    _check(idempotency_paths)

    assert source_file.read_bytes() == source_before
    assert gold_file.read_bytes() == gold_before