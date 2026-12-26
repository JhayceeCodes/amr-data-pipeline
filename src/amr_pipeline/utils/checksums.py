
"""SHA-256 utilities for files and directory datasets."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path


CHUNK_SIZE = 1024 * 1024


def calculate_sha256(path: Path) -> str:
    """Calculate the SHA-256 checksum of a single file.

    Reads the file incrementally to avoid loading large files into memory.
    """

    path = Path(path)

    if path.is_symlink():
        raise ValueError(f"Symbolic links are not supported: {path}")

    if not path.is_file():
        raise FileNotFoundError(f"File does not exist: {path}")

    digest = hashlib.sha256()

    with path.open("rb") as source:
        for chunk in iter(
            lambda: source.read(CHUNK_SIZE),
            b"",
        ):
            digest.update(chunk)

    return digest.hexdigest()


def calculate_directory_sha256(path: Path) -> str:
    """Calculate a deterministic SHA-256 fingerprint for a directory.

    The fingerprint incorporates:
        - Each file's relative path.
        - Each file's size.
        - Each file's SHA-256 checksum.

    Absolute paths, modification timestamps and directory traversal
    order do not affect the result.

    Symbolic links are rejected to avoid ambiguous directory contents.
    """

    path = Path(path)

    if path.is_symlink():
        raise ValueError(
            f"Symbolic links are not supported: {path}"
        )

    if not path.is_dir():
        raise NotADirectoryError(
            f"Directory does not exist: {path}"
        )

    digest = hashlib.sha256()

    # Domain separation and fingerprint format version.
    digest.update(b"amr-directory-sha256-v1\0")

    files: list[Path] = []

    for root, directories, filenames in os.walk(
        path,
        followlinks=False,
    ):
        root_path = Path(root)

        # Sort traversal entries for deterministic processing.
        directories.sort()
        filenames.sort()

        for directory in directories:
            directory_path = root_path / directory

            if directory_path.is_symlink():
                raise ValueError(
                    "Symbolic links are not supported: "
                    f"{directory_path}"
                )

        for filename in filenames:
            file_path = root_path / filename

            if file_path.is_symlink():
                raise ValueError(
                    f"Symbolic links are not supported: {file_path}"
                )

            if not file_path.is_file():
                raise ValueError(
                    f"Unexpected filesystem entry: {file_path}"
                )

            files.append(file_path)

    # Sort using paths relative to the dataset directory.
    files.sort(
        key=lambda file_path: file_path.relative_to(path).as_posix()
    )

    for file_path in files:
        relative_path = file_path.relative_to(path).as_posix()
        relative_path_bytes = relative_path.encode("utf-8")

        file_size = file_path.stat().st_size
        file_checksum = calculate_sha256(file_path)

        # Length-prefix the path to avoid ambiguous concatenation.
        digest.update(len(relative_path_bytes).to_bytes(8, "big"))
        digest.update(relative_path_bytes)

        digest.update(file_size.to_bytes(8, "big"))
        digest.update(bytes.fromhex(file_checksum))

    return digest.hexdigest()


def calculate_path_sha256(path: Path) -> str:
    """Calculate the fingerprint of a file or directory."""

    path = Path(path)

    if path.is_symlink():
        raise ValueError(
            f"Symbolic links are not supported: {path}"
        )

    if path.is_file():
        return calculate_sha256(path)

    if path.is_dir():
        return calculate_directory_sha256(path)

    raise FileNotFoundError(
        f"Path does not exist or is not a regular file/directory: {path}"
    )
