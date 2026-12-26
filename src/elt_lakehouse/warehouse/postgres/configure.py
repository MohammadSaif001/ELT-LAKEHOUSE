from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql

from elt_lakehouse.config.postgres import (
    postgres_connection_settings,
    required_postgres_env,
)
from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.common.paths import POSTGRES_DIR

logger = get_logger(__name__)
load_dotenv()


def create_postgres_connection(
    port: str,
    host: str,
    user: str,
    password: str,
    database: str,
) -> psycopg.Connection:
    """
    Create a connection to the PostgreSQL database.

    Args:
        port (str): The port number for the PostgreSQL server.
        host (str): The hostname or IP address of the PostgreSQL server.
        user (str): The username to connect to the PostgreSQL server.
        password (str): The password for the specified user.
        database (str): The name of the database to connect to.

    Returns:
        psycopg.Connection: A connection object to the PostgreSQL database.
    """
    try:
        logger.info(
            "Connecting to PostgreSQL: host=%s port=%s database=%s user=%s",
            host,
            port,
            database,
            user,
        )
        connection = psycopg.connect(
            host=host,
            port=port,
            user=user,
            password=password,
            dbname=database,
        )
        logger.info("PostgreSQL connection established: database=%s", database)
        return connection
    except psycopg.Error:
        logger.exception(
            "PostgreSQL connection failed: host=%s port=%s database=%s",
            host,
            port,
            database,
        )
        raise


def apply_postgres_schema(
    connection: psycopg.Connection, sql_files: list[Path]
) -> None:
    """
    Apply PostgreSQL schema scripts in one transaction.

    Args:
        connection (psycopg.Connection): A connection to the PostgreSQL database.
        sql_files (list[Path]): Paths to SQL files containing schema definitions.
    """
    try:
        logger.info("PostgreSQL setup started: sql_file_count=%d", len(sql_files))
        with connection.cursor() as cursor:
            for sql_file in sql_files:
                logger.info("Executing PostgreSQL SQL file: path=%s", sql_file)
                with sql_file.open(encoding="utf-8") as file:
                    sql_script = file.read()
                    cursor.execute(sql_script)
                logger.info("PostgreSQL SQL file completed: path=%s", sql_file)
        connection.commit()
        logger.info("PostgreSQL setup committed successfully")
    except Exception:
        connection.rollback()
        logger.exception("PostgreSQL setup failed; transaction rolled back.")
        raise


def configure_login_role(
    connection: psycopg.Connection, role_name: str, password: str
) -> None:
    """Create or rotate an application login role using a safely quoted password."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role_name,))
        role_exists = cursor.fetchone() is not None
        operation = "ALTER" if role_exists else "CREATE"
        statement = sql.SQL("{} ROLE {} LOGIN PASSWORD {}").format(
            sql.SQL(operation),
            sql.Identifier(role_name),
            sql.Literal(password),
        )
        cursor.execute(statement)


def configure_postgres_from_environment() -> None:
    """
    Configure PostgreSQL using environment-based connection parameters.
    """
    endpoint = postgres_connection_settings()
    sql_files = [
        POSTGRES_DIR / "setup.sql",
        POSTGRES_DIR / "create_tables.sql",
        POSTGRES_DIR / "create_indexes.sql",
        POSTGRES_DIR / "grants.sql",
    ]

    with create_postgres_connection(
        port=endpoint.port,
        host=endpoint.host,
        user=required_postgres_env("POSTGRES_ADMIN_USER"),
        password=required_postgres_env("POSTGRES_ADMIN_PASSWORD"),
        database=endpoint.database,
    ) as connection:
        configure_login_role(
            connection,
            "gold_loader",
            required_postgres_env("POSTGRES_PASSWORD"),
        )
        configure_login_role(
            connection,
            "gold_reader",
            required_postgres_env("POSTGRES_READER_PASSWORD"),
        )
        apply_postgres_schema(connection=connection, sql_files=sql_files)


if __name__ == "__main__":
    configure_postgres_from_environment()
