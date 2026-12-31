
"""Run source data acquisition for the AMR pipeline."""

import argparse
import logging
import sys

from dotenv import load_dotenv

from amr_pipeline.ingestion.dryad import REQUIRED_FILES
from amr_pipeline.ingestion.source import acquire_source_data
from amr_pipeline.logging_config import configure_logging


def parse_arguments() -> argparse.Namespace:
    """Parse source acquisition command-line arguments."""

    parser = argparse.ArgumentParser(
        description="Acquire and validate AMR source CSV files."
    )

    parser.add_argument(
        "--file",
        action="append",
        choices=REQUIRED_FILES,
        dest="filenames",
        help=(
            "Source CSV filename to acquire. "
            "Can be supplied multiple times. "
            "If omitted, all required files are processed."
        ),
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Force redownload of selected files in Dryad mode.",
    )

    return parser.parse_args()


def main() -> int:
    """Execute source acquisition."""

    load_dotenv()
    configure_logging()

    logger = logging.getLogger(__name__)
    args = parse_arguments()

    try:
        results = acquire_source_data(
            filenames=args.filenames,
            force=args.force,
        )

        for filename, status in results.items():
            logger.info("%s: %s", filename, status)

        logger.info("Source acquisition runner completed successfully.")

        return 0

    except Exception:
        logger.exception("Source acquisition runner failed.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
