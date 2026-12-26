
"""Tests for file and directory checksum utilities."""

from pathlib import Path

import pytest

from amr_pipeline.utils.checksums import (
    calculate_directory_sha256,
    calculate_path_sha256,
    calculate_sha256,
)


def test_calculate_sha256_returns_expected_checksum(
    tmp_path: Path,
) -> None:
    file_path = tmp_path / "sample.txt"
    file_path.write_bytes(b"hello world")

    assert calculate_sha256(file_path) == (
        "b94d27b9934d3e08a52e52d7da7dabfac484efe"
        "37a5380ee9088f7ace2efcde9"
    )


def test_calculate_sha256_changes_when_file_changes(
    tmp_path: Path,
) -> None:
    file_path = tmp_path / "sample.txt"

    file_path.write_text("first version", encoding="utf-8")
    first_checksum = calculate_sha256(file_path)

    file_path.write_text("second version", encoding="utf-8")
    second_checksum = calculate_sha256(file_path)

    assert first_checksum != second_checksum


def test_calculate_sha256_rejects_missing_file(
    tmp_path: Path,
) -> None:
    with pytest.raises(FileNotFoundError):
        calculate_sha256(tmp_path / "missing.txt")


def test_calculate_sha256_rejects_directory(
    tmp_path: Path,
) -> None:
    with pytest.raises(FileNotFoundError):
        calculate_sha256(tmp_path)


def test_directory_checksum_is_deterministic(
    tmp_path: Path,
) -> None:
    dataset = tmp_path / "dataset"
    dataset.mkdir()

    (dataset / "part-001.parquet").write_bytes(b"first")
    (dataset / "part-002.parquet").write_bytes(b"second")

    first_checksum = calculate_directory_sha256(dataset)
    second_checksum = calculate_directory_sha256(dataset)

    assert first_checksum == second_checksum


def test_directory_checksum_changes_when_file_content_changes(
    tmp_path: Path,
) -> None:
    dataset = tmp_path / "dataset"
    dataset.mkdir()

    file_path = dataset / "part-001.parquet"
    file_path.write_bytes(b"first")

    first_checksum = calculate_directory_sha256(dataset)

    file_path.write_bytes(b"second")

    second_checksum = calculate_directory_sha256(dataset)

    assert first_checksum != second_checksum


def test_directory_checksum_changes_when_file_is_added(
    tmp_path: Path,
) -> None:
    dataset = tmp_path / "dataset"
    dataset.mkdir()

    (dataset / "part-001.parquet").write_bytes(b"first")

    first_checksum = calculate_directory_sha256(dataset)

    (dataset / "part-002.parquet").write_bytes(b"second")

    second_checksum = calculate_directory_sha256(dataset)

    assert first_checksum != second_checksum


def test_directory_checksum_changes_when_file_is_removed(
    tmp_path: Path,
) -> None:
    dataset = tmp_path / "dataset"
    dataset.mkdir()

    first_file = dataset / "part-001.parquet"
    second_file = dataset / "part-002.parquet"

    first_file.write_bytes(b"first")
    second_file.write_bytes(b"second")

    first_checksum = calculate_directory_sha256(dataset)

    second_file.unlink()

    second_checksum = calculate_directory_sha256(dataset)

    assert first_checksum != second_checksum


def test_directory_checksum_changes_when_file_is_renamed(
    tmp_path: Path,
) -> None:
    dataset = tmp_path / "dataset"
    dataset.mkdir()

    original = dataset / "part-001.parquet"
    original.write_bytes(b"data")

    first_checksum = calculate_directory_sha256(dataset)

    original.rename(dataset / "part-002.parquet")

    second_checksum = calculate_directory_sha256(dataset)

    assert first_checksum != second_checksum


def test_identical_directories_have_identical_checksums(
    tmp_path: Path,
) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"

    first.mkdir()
    second.mkdir()

    (first / "part-001.parquet").write_bytes(b"first")
    (first / "part-002.parquet").write_bytes(b"second")

    (second / "part-001.parquet").write_bytes(b"first")
    (second / "part-002.parquet").write_bytes(b"second")

    assert calculate_directory_sha256(first) == (
        calculate_directory_sha256(second)
    )


def test_empty_directories_have_identical_checksums(
    tmp_path: Path,
) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"

    first.mkdir()
    second.mkdir()

    assert calculate_directory_sha256(first) == (
        calculate_directory_sha256(second)
    )


def test_calculate_path_sha256_supports_files(
    tmp_path: Path,
) -> None:
    file_path = tmp_path / "sample.txt"
    file_path.write_bytes(b"hello")

    assert calculate_path_sha256(file_path) == (
        calculate_sha256(file_path)
    )


def test_calculate_path_sha256_supports_directories(
    tmp_path: Path,
) -> None:
    directory = tmp_path / "dataset"
    directory.mkdir()

    (directory / "part-001.parquet").write_bytes(b"hello")

    assert calculate_path_sha256(directory) == (
        calculate_directory_sha256(directory)
    )


def test_directory_checksum_rejects_missing_directory(
    tmp_path: Path,
) -> None:
    with pytest.raises(NotADirectoryError):
        calculate_directory_sha256(tmp_path / "missing")


def test_calculate_path_sha256_rejects_missing_path(
    tmp_path: Path,
) -> None:
    with pytest.raises(FileNotFoundError):
        calculate_path_sha256(tmp_path / "missing")


def test_directory_checksum_rejects_symbolic_links(
    tmp_path: Path,
) -> None:
    dataset = tmp_path / "dataset"
    dataset.mkdir()

    target = tmp_path / "target.txt"
    target.write_text("data", encoding="utf-8")

    link = dataset / "linked.txt"

    try:
        link.symlink_to(target)
    except (NotImplementedError, OSError):
        pytest.skip("Symbolic links are unavailable on this platform.")

    with pytest.raises(ValueError, match="Symbolic links"):
        calculate_directory_sha256(dataset)
