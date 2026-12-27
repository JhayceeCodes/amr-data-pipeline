"""Publishing helpers for validated Gold transformation outputs."""

from __future__ import annotations

import logging

from dataclasses import dataclass
from pathlib import Path

from amr_pipeline.runners.gold.staging import StagedOutput


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PublicationResult:
    """Outcome of publishing a staged Gold output."""

    gold_published: bool
    status: str
    error: str | None = None

    @property
    def published_output(self) -> bool:
        """Whether the Gold dataset was published."""

        return self.gold_published

    @property
    def published_outputs(self) -> dict[str, bool]:
        """Return publication state in run-report format."""

        return {
            "gold": self.gold_published,
        }

    @property
    def passed(self) -> bool:
        """Whether publication completed successfully."""

        return self.gold_published and self.status == "success"


def publish_staged_output(
    staged_output: StagedOutput,
    gold_path: Path,
) -> PublicationResult:
    """Publish a validated staged Gold dataset.

    Existing Gold destinations are never overwritten.

    Publication uses a directory rename. Staging and destination should
    reside on the same filesystem to retain atomic rename behaviour.

    Staging data is preserved if publication fails.
    """

    if not isinstance(staged_output, StagedOutput):
        raise TypeError(
            "staged_output must be a StagedOutput instance."
        )

    gold_path = Path(gold_path)

    staged_path = staged_output.gold_path

    if staged_path.resolve() == gold_path.resolve():
        raise ValueError(
            "Staged Gold output and final Gold destination "
            "must be different locations."
        )

    if not staged_path.is_dir():
        raise FileNotFoundError(
            f"Staged Gold output does not exist: {staged_path}"
        )

    if gold_path.exists():
        raise FileExistsError(
            f"Refusing to overwrite existing Gold output: {gold_path}"
        )

    gold_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    try:
        logger.info(
            "Publishing staged Gold output: %s -> %s",
            staged_path,
            gold_path,
        )

        staged_path.rename(gold_path)

    except Exception as exc:
        logger.exception(
            "Failed to publish Gold output: %s",
            gold_path,
        )

        return PublicationResult(
            gold_published=False,
            status="failed",
            error=f"{type(exc).__name__}: {exc}",
        )

    logger.info(
        "Gold output published successfully: %s",
        gold_path,
    )

    return PublicationResult(
        gold_published=True,
        status="success",
    )