"""PostgreSQL connection configuration."""

import os
import psycopg
from urllib.parse import unquote, urlparse

from dotenv import load_dotenv

load_dotenv()


def get_postgres_config() -> tuple[str, dict[str, str]]:
    """Parse PostgreSQL DSN into JDBC URL and connection properties."""

    dsn = os.getenv("POSTGRES_DSN")

    if not dsn:
        raise ValueError("POSTGRES_DSN environment variable is not set.")

    parsed = urlparse(dsn)

    if parsed.scheme not in {"postgresql", "postgres"}:
        raise ValueError("Invalid PostgreSQL DSN scheme.")

    if not parsed.hostname or not parsed.path.lstrip("/"):
        raise ValueError("Invalid PostgreSQL DSN.")

    database = parsed.path.lstrip("/")

    jdbc_url = (
        f"jdbc:postgresql://{parsed.hostname}:"
        f"{parsed.port or 5432}/{database}"
    )

    properties = {
        "user": unquote(parsed.username or ""),
        "password": unquote(parsed.password or ""),
        "driver": "org.postgresql.Driver",
    }

    return jdbc_url, properties


def get_postgres_dsn() -> str:
    """Retrieve the PostgreSQL DSN from environment variables."""

    dsn = os.getenv("POSTGRES_DSN")

    if not dsn:
        raise ValueError(
            "POSTGRES_DSN environment variable is not set."
        )

    return dsn



def get_postgres_connection() -> psycopg.Connection:
    """Create and return a native PostgreSQL connection."""

    return psycopg.connect(
        get_postgres_dsn(),
        connect_timeout=10,
    )
