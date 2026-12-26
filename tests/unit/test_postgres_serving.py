"""Unit tests for Gold -> PostgreSQL serving (no Spark or Postgres needed)."""

import sys
import types
from unittest.mock import MagicMock

import pytest

try:  # use the real pyspark when installed, a stub otherwise
    import pyspark.sql
except ImportError:
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    sql.DataFrame = object
    sql.SparkSession = object
    pyspark.sql = sql
    sys.modules.update({"pyspark": pyspark, "pyspark.sql": sql})

try:
    import py4j.protocol
except ImportError:
    py4j = types.ModuleType("py4j")
    protocol = types.ModuleType("py4j.protocol")
    protocol.Py4JError = Exception
    py4j.protocol = protocol
    sys.modules.update({"py4j": py4j, "py4j.protocol": protocol})

from elt_lakehouse.ingestion.core import writer
from elt_lakehouse.serving import postgres_writer as pw


class _Recorder:
    """Stands in for df.write: records .option() calls and the final mode/save."""

    def __init__(self):
        self.options, self.saved_mode = {}, None

    def format(self, _):
        return self

    def option(self, key, value):
        self.options[key] = value
        return self

    def mode(self, mode):
        self.saved_mode = mode
        return self

    def save(self):
        return None


def _df(rows=5):
    df = MagicMock()
    df.columns = ["a", "b"]
    df.count.return_value = rows
    df.write = _Recorder()
    return df


def test_write_postgres_truncates_on_overwrite(monkeypatch):
    monkeypatch.setenv("POSTGRES_USER", "gold_loader")
    monkeypatch.setenv("POSTGRES_PASSWORD", "x")
    df = _df()
    writer.write_postgres(df, "dim_customer", mode="overwrite", schema="gold")
    opts = df.write.options
    assert opts["truncate"] == "true"  # keeps PKs, indexes and grants
    assert opts["dbtable"] == "gold.dim_customer"
    assert "rewriteBatchedInserts=true" in opts["url"]
    assert opts["numPartitions"] == "4"


def test_write_postgres_append_does_not_truncate(monkeypatch):
    monkeypatch.setenv("POSTGRES_USER", "gold_loader")
    monkeypatch.setenv("POSTGRES_PASSWORD", "x")
    df = _df()
    writer.write_postgres(df, "t", mode="append")
    assert df.write.options["truncate"] == "false"


def test_write_postgres_requires_password(monkeypatch):
    monkeypatch.setenv("POSTGRES_USER", "gold_loader")
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    with pytest.raises(RuntimeError, match="POSTGRES_PASSWORD"):
        writer.write_postgres(_df(), "t")


@pytest.fixture
def fake_io(monkeypatch):
    calls = []
    fake_conn = MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    fake_conn.__exit__.return_value = False

    monkeypatch.setattr(pw, "_open_psycopg_connection", lambda: fake_conn)
    monkeypatch.setattr(pw, "_ensure_audit_table", lambda conn, schema: None)
    monkeypatch.setattr(
        pw,
        "_prepare_staging_table",
        lambda conn, schema, table_name, staging_table: calls.append(
            ("stage", table_name, staging_table)
        ),
    )
    monkeypatch.setattr(
        pw,
        "_merge_staging_into_target",
        lambda conn, schema, table_name, staging_table, columns, *, source_rows, tracking: (
            calls.append(
                (
                    "merge",
                    table_name,
                    staging_table,
                )
            )
            or source_rows
        ),
    )
    monkeypatch.setattr(
        pw, "read_delta", lambda spark, path: calls.append(("read", path)) or _df(5)
    )
    monkeypatch.setattr(
        pw, "write_postgres", lambda df, table, **kw: calls.append(("write", table, kw))
    )
    monkeypatch.setattr(pw, "missing_tables", lambda spark, tables, schema: [])
    return calls


def test_publish_table_reads_delta_and_verifies(fake_io):
    assert pw.publish_table(MagicMock(), "dim_seller") == 5
    assert fake_io[0][0] == "read" and fake_io[0][1].endswith("dim_seller")
    assert fake_io[1] == ("stage", "dim_seller", "dim_seller__staging")
    assert fake_io[2][0] == "write"
    assert fake_io[2][1] == "dim_seller__staging"
    assert fake_io[2][2]["mode"] == "append"
    assert fake_io[2][2]["truncate"] is False
    assert fake_io[3] == (
        "merge",
        "dim_seller",
        "dim_seller__staging",
    )


def test_publish_table_row_count_mismatch_raises(fake_io, monkeypatch):
    monkeypatch.setattr(pw, "_merge_staging_into_target", lambda *a, **k: 4)
    with pytest.raises(RuntimeError, match="mismatch"):
        pw.publish_table(MagicMock(), "dim_seller")


def test_publish_gold_dimensions_before_facts(fake_io):
    result = pw.publish_gold_tables(MagicMock())
    merged = [c[1] for c in fake_io if c[0] == "merge"]
    assert merged == list(result)
    assert merged.index("dim_customer") < merged.index("fact_orders")
    assert len(merged) == 9


def test_publish_gold_attempts_all_then_reports_failures(fake_io, monkeypatch):
    def flaky(df, table, **kw):
        if table == "dim_date__staging":
            raise ConnectionError("db down")
        fake_io.append(("write", table, kw))

    monkeypatch.setattr(pw, "write_postgres", flaky)
    with pytest.raises(RuntimeError, match="dim_date"):
        pw.publish_gold_tables(MagicMock())
    assert len([c for c in fake_io if c[0] == "write"]) == 8  # the rest still ran


def test_publish_gold_only_and_unknown(fake_io):
    assert list(pw.publish_gold_tables(MagicMock(), only=["fact_orders"])) == [
        "fact_orders"
    ]
    with pytest.raises(ValueError):
        pw.publish_gold_tables(MagicMock(), only=["nope"])


def test_publish_gold_fails_before_writing_when_tables_missing(fake_io, monkeypatch):
    monkeypatch.setattr(
        pw, "missing_tables", lambda spark, tables, schema: ["fact_orders"]
    )
    with pytest.raises(RuntimeError, match="fact_orders.*create_tables|missing"):
        pw.publish_gold_tables(MagicMock())
    assert [c for c in fake_io if c[0] == "write"] == []  # nothing was written


def test_preflight_checks_only_selected_tables(fake_io, monkeypatch):
    seen = {}
    monkeypatch.setattr(
        pw,
        "missing_tables",
        lambda spark, tables, schema: seen.setdefault("tables", tables) and [],
    )
    pw.publish_gold_tables(MagicMock(), only=["dim_seller"])
    assert seen["tables"] == ["dim_seller"]


def test_missing_tables_reports_absent(monkeypatch):
    monkeypatch.setenv("POSTGRES_USER", "gold_loader")
    monkeypatch.setenv("POSTGRES_PASSWORD", "x")

    class _Reader:
        def format(self, _):
            return self

        def option(self, *_):
            return self

        def load(self):
            return self

        def collect(self):
            return [{"table_name": "dim_date"}, {"table_name": "dim_seller"}]

    spark = MagicMock()
    spark.read = _Reader()
    assert pw.missing_tables(
        spark, ["dim_date", "dim_seller", "fact_orders"], "gold"
    ) == ["fact_orders"]
