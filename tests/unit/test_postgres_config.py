from unittest.mock import MagicMock

import pytest

from elt_lakehouse.config.postgres import (
    postgres_connection_settings,
    required_postgres_env,
)
from elt_lakehouse.warehouse.postgres.configure import configure_login_role


def test_postgres_connection_settings_use_shared_environment_names(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "db.example")
    monkeypatch.setenv("POSTGRES_PORT", "6543")
    monkeypatch.setenv("POSTGRES_DB", "warehouse")
    monkeypatch.delenv("POSTGRES_HOSTNAME", raising=False)
    monkeypatch.delenv("POSTGRES_DATABASE", raising=False)

    settings = postgres_connection_settings()

    assert (settings.host, settings.port, settings.database) == (
        "db.example",
        "6543",
        "warehouse",
    )


def test_required_postgres_env_rejects_missing_or_empty(monkeypatch):
    monkeypatch.delenv("POSTGRES_ADMIN_PASSWORD", raising=False)
    with pytest.raises(RuntimeError, match="POSTGRES_ADMIN_PASSWORD"):
        required_postgres_env("POSTGRES_ADMIN_PASSWORD")

    monkeypatch.setenv("POSTGRES_ADMIN_PASSWORD", "")
    with pytest.raises(RuntimeError, match="POSTGRES_ADMIN_PASSWORD"):
        required_postgres_env("POSTGRES_ADMIN_PASSWORD")


@pytest.mark.parametrize(
    ("role_exists", "expected_sql"),
    [
        (False, "CREATE ROLE"),
        (True, "ALTER ROLE"),
    ],
)
def test_configure_login_role_creates_or_rotates_with_escaped_password(
    role_exists, expected_sql
):
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    cursor.fetchone.return_value = (1,) if role_exists else None
    password = "quoted'password"

    configure_login_role(connection, "gold_loader", password)

    assert cursor.execute.call_args_list[0].args == (
        "SELECT 1 FROM pg_roles WHERE rolname = %s",
        ("gold_loader",),
    )
    statement = cursor.execute.call_args_list[1].args[0]
    rendered = statement.as_string(None)
    assert rendered.startswith(expected_sql)
    assert "gold_loader" in rendered
    assert "quoted''password" in rendered
