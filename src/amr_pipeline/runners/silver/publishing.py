
"""Publishing helpers for validated Silver transformation outputs."""

from __future__ import annotations

import logging

from dataclasses import dataclass
from pathlib import Path

from amr_pipeline.runners.silver.staging import StagedOutputs


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PublicationResult:
    """Outcome of publishing the two staged Silver outputs."""

    silver_published: bool
    quarantine_published: bool
    status: str
    error: str | None = None

    @property
    def published_outputs(self) -> dict[str, bool]:
        """Return publication states in run-report format."""

        return {
            "silver": self.silver_published,
            "quarantine": self.quarantine_published,
        }

    @property
    def passed(self) -> bool:
        """Whether both outputs were successfully published."""

        return self.silver_published and self.quarantine_published


def publish_staged_outputs(
    staged_outputs: StagedOutputs,
    silver_path: Path,
    quarantine_path: Path,
) -> PublicationResult:
    """Publish staged Silver and quarantine directories.

    Both final destinations are checked before either rename is attempted.

    The two directory renames are separate filesystem operations. If the
    first succeeds and the second fails, the result is marked as partial.
    Already-published data is not automatically removed.

    Staging data is preserved if publication fails.
    """

    silver_path = Path(silver_path)
    quarantine_path = Path(quarantine_path)

    if silver_path == quarantine_path:
        raise ValueError(
            "silver_path and quarantine_path must be different locations."
        )

    if not staged_outputs.silver_path.is_dir():
        raise FileNotFoundError(
            "Staged Silver output does not exist: "
            f"{staged_outputs.silver_path}"
        )

    if not staged_outputs.quarantine_path.is_dir():
        raise FileNotFoundError(
            "Staged quarantine output does not exist: "
            f"{staged_outputs.quarantine_path}"
        )

    # Check both destinations before publishing either output.
    existing_destinations = [
        path
        for path in (silver_path, quarantine_path)
        if path.exists()
    ]

    if existing_destinations:
        paths = ", ".join(str(path) for path in existing_destinations)
        raise FileExistsError(
            f"Refusing to overwrite existing Silver output(s): {paths}"
        )

    silver_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)

    silver_published = False
    quarantine_published = False

    try:
        logger.info(
            "Publishing staged Silver output: %s -> %s",
            staged_outputs.silver_path,
            silver_path,
        )

        staged_outputs.silver_path.rename(silver_path)
        silver_published = True

        logger.info(
            "Publishing staged quarantine output: %s -> %s",
            staged_outputs.quarantine_path,
            quarantine_path,
        )

        staged_outputs.quarantine_path.rename(quarantine_path)
        quarantine_published = True

    except Exception as exc:
        if silver_published or quarantine_published:
            status = "partial"
        else:
            status = "failed"

        logger.exception(
            "Failed to publish Silver outputs. "
            "Publication status: %s.",
            status,
        )

        return PublicationResult(
            silver_published=silver_published,
            quarantine_published=quarantine_published,
            status=status,
            error=f"{type(exc).__name__}: {exc}",
        )

    logger.info("Both Silver outputs were published successfully.")

    return PublicationResult(
        silver_published=True,
        quarantine_published=True,
        status="success",
    )
