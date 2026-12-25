import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()  # Load environment variables from .env file


@dataclass(frozen=True)
class PostgresConnectionSettings:
    host: str
    port: str
    database: str


def postgres_connection_settings() -> PostgresConnectionSettings:
    """Read the shared PostgreSQL endpoint settings."""
    return PostgresConnectionSettings(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "elt_lakehouse"),
    )


def required_postgres_env(name: str) -> str:
    """Return a required, non-empty PostgreSQL credential."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is required.")
    return value
