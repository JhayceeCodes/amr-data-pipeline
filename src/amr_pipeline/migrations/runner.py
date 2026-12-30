"""PostgreSQL warehouse migration runner."""

import hashlib
import logging
import re

from dataclasses import dataclass
from pathlib import Path

from amr_pipeline.postgres import get_postgres_connection


logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).parent / "versions"

MIGRATION_PATTERN = re.compile(
    r"^(?P<version>\d+)_(?P<name>[a-z0-9_]+)\.sql$"
)

MIGRATION_LOCK_KEY = "amr_pipeline_warehouse_migrations"


@dataclass(frozen=True)
class Migration:
    """Represent a database migration."""

    version: str
    name: str
    path: Path
    checksum: str

    @property
    def filename(self) -> str:
        return self.path.name


def calculate_checksum(content: str) -> str:
    """Calculate the SHA-256 checksum of migration content."""

    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def discover_migrations() -> list[Migration]:
    """Discover and validate available SQL migrations."""

    if not MIGRATIONS_DIR.exists():
        raise FileNotFoundError(
            f"Migration directory not found: {MIGRATIONS_DIR}"
        )

    migrations = []

    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        match = MIGRATION_PATTERN.fullmatch(path.name)

        if not match:
            raise ValueError(
                f"Invalid migration filename: {path.name}. "
                "Expected format: 001_migration_name.sql"
            )

        content = path.read_text(encoding="utf-8").strip()

        if not content:
            raise ValueError(
                f"Migration file is empty: {path.name}"
            )

        migration = Migration(
            version=match.group("version"),
            name=match.group("name"),
            path=path,
            checksum=calculate_checksum(content),
        )

        migrations.append(migration)

    versions = [migration.version for migration in migrations]

    if len(versions) != len(set(versions)):
        raise ValueError(
            "Duplicate migration versions detected."
        )

    return migrations

def get_applied_migrations(conn) -> dict[str, dict]:
    """Retrieve previously applied migrations."""

    rows = conn.execute(
        """
        SELECT
            version,
            migration_name,
            checksum
        FROM ops.schema_migrations
        ORDER BY version;
        """
    ).fetchall()

    return {
        row[0]: {
            "name": row[1],
            "checksum": row[2].strip(),
        }
        for row in rows
    }


def apply_migrations() -> list[str]:
    """
    Apply pending warehouse migrations.

    Returns:
        List of successfully applied migration versions.
    """

    migrations = discover_migrations()

    if not migrations:
        logger.info("No migration files found.")
        return []

    applied_versions = []

    with get_postgres_connection() as conn:

        # Prevent concurrent migration execution.
        conn.execute(
            """
            SELECT pg_advisory_xact_lock(
                hashtextextended(%s, 0)
            );
            """,
            (MIGRATION_LOCK_KEY,),
        )

        # Ensure the migration history table exists.
        conn.execute(
            """
            CREATE SCHEMA IF NOT EXISTS ops;

            CREATE TABLE IF NOT EXISTS ops.schema_migrations (
                version VARCHAR(20) PRIMARY KEY,
                migration_name TEXT NOT NULL,
                checksum CHAR(64) NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """,
            prepare=False,
        )

        applied = get_applied_migrations(conn)

        for migration in migrations:

            existing = applied.get(migration.version)

            # Validate previously applied migrations.
            if existing:

                if existing["name"] != migration.name:
                    raise RuntimeError(
                        f"Migration name changed: "
                        f"{migration.version}"
                    )

                if existing["checksum"] != migration.checksum:
                    raise RuntimeError(
                        f"Checksum mismatch for migration "
                        f"{migration.filename}. "
                        "An already-applied migration was modified."
                    )

                logger.info(
                    "Migration already applied | version=%s",
                    migration.version,
                )

                continue

            logger.info(
                "Applying migration | version=%s | name=%s",
                migration.version,
                migration.name,
            )

            migration_sql = migration.path.read_text(
                encoding="utf-8"
            )

            # Execute migration SQL without server-side preparation.
            # This permits multiple SQL statements in one migration.
            conn.execute(
                migration_sql,
                prepare=False,
            )

            # Record the migration in the same transaction.
            conn.execute(
                """
                INSERT INTO ops.schema_migrations (
                    version,
                    migration_name,
                    checksum
                )
                VALUES (%s, %s, %s);
                """,
                (
                    migration.version,
                    migration.name,
                    migration.checksum,
                ),
            )

            applied_versions.append(migration.version)

            logger.info(
                "Migration applied successfully | version=%s",
                migration.version,
            )

    # The connection context commits the transaction here.
    logger.info(
        "Warehouse migrations completed | applied=%d",
        len(applied_versions),
    )

    return applied_versions


def main() -> None:
    """Run warehouse migrations from the command line."""

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        ),
    )

    apply_migrations()


if __name__ == "__main__":
    main()
