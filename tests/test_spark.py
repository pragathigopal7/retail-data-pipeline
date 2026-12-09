"""Spark engine tests: both engines must build identical tables from the same bronze.

Skipped unless pyspark and a Java runtime are available (`pip install -e ".[spark]"`).
"""

import os
import shutil
from decimal import Decimal

import duckdb
import pytest

from retail_pipeline.cli import main
from retail_pipeline.generator import generate_events, write_jsonl
from retail_pipeline.ingest import ingest
from retail_pipeline.quality import failed, run_checks
from retail_pipeline.sources import FileSource
from retail_pipeline.transform import run_models

pytestmark = pytest.mark.spark

# Primary key of each table, used to line rows up between engines.
TABLE_KEYS = {
    "silver_order_events": "event_id",
    "silver_orders": "order_id",
    "silver_order_items": "order_id, sku",
    "gold_daily_store_sales": "order_date, store_id, channel",
    "gold_category_revenue": "order_date, category",
    "gold_customer_rfm": "customer_id",
    "gold_fulfillment_sla": "store_id",
}


@pytest.fixture(scope="module")
def engine():
    """The spark_transform module, imported only when pyspark and Java are present."""
    pytest.importorskip("pyspark")
    if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
        pytest.skip("spark tests need a Java runtime")
    from retail_pipeline import spark_transform

    return spark_transform


@pytest.fixture(scope="module")
def spark(engine):
    session = engine.get_spark("local[2]")
    yield session
    session.stop()


def build_lake(tmp_path, orders: int = 800, seed: int = 3):
    path = tmp_path / "events.jsonl"
    write_jsonl(str(path), generate_events(orders, seed=seed))
    lake = tmp_path / "lake"
    ingest(FileSource(path, lake / "_checkpoints"), lake)
    return lake


def snapshot(lake) -> dict[str, tuple[list[str], list[tuple]]]:
    """Every model table as (columns, rows sorted by key), read from the warehouse.

    Decimal widths differ by engine (DuckDB widens SUM to DECIMAL(38,2), Spark to
    DECIMAL(22,2)), so values are compared, not types.
    """
    con = duckdb.connect(str(lake / "warehouse.duckdb"), read_only=True)
    try:
        tables = {}
        for table, key in TABLE_KEYS.items():
            cur = con.execute(f"SELECT * FROM {table} ORDER BY {key}")
            columns = [d[0] for d in cur.description]
            rows = [
                tuple(float(v) if isinstance(v, Decimal) else v for v in row)
                for row in cur.fetchall()
            ]
            tables[table] = (columns, rows)
        return tables
    finally:
        con.close()


def test_spark_matches_duckdb_on_every_table(tmp_path, engine, spark):
    lake = build_lake(tmp_path)
    duckdb_counts = run_models(lake)
    expected = snapshot(lake)

    spark_counts = engine.run_models_spark(lake, spark=spark)
    actual = snapshot(lake)

    assert spark_counts == duckdb_counts
    for table in TABLE_KEYS:
        exp_cols, exp_rows = expected[table]
        act_cols, act_rows = actual[table]
        assert act_cols == exp_cols, table
        mismatched = [(e, a) for e, a in zip(exp_rows, act_rows) if e != a]
        assert not mismatched, f"{table}: {len(mismatched)} rows differ, first {mismatched[0]}"


def test_quality_gates_pass_on_spark_output(tmp_path, engine, spark):
    lake = build_lake(tmp_path)
    engine.run_models_spark(lake, spark=spark)
    results = run_checks(lake)
    assert not failed(results), [str(r) for r in results]
    # Gold is written as Parquet in the lake for other engines to read.
    gold = lake / "gold" / "daily_store_sales.parquet"
    assert gold.is_dir() and list(gold.glob("*.parquet"))


def test_switching_engines_on_one_lake(tmp_path, engine, spark):
    # Spark writes gold as a directory of parts, DuckDB as one file. Either can follow the other.
    lake = build_lake(tmp_path, orders=200)
    engine.run_models_spark(lake, spark=spark)
    run_models(lake)
    assert (lake / "gold" / "daily_store_sales.parquet").is_file()
    engine.run_models_spark(lake, spark=spark)
    assert (lake / "gold" / "daily_store_sales.parquet").is_dir()


def test_cli_run_with_spark_engine(tmp_path, spark, capsys):
    lake = tmp_path / "lake"
    code = main(["--lake", str(lake), "run", "--orders", "300", "--engine", "spark"])
    out = capsys.readouterr().out
    assert code == 0
    assert "transform (spark):" in out
    # The CLI reused the active session rather than stopping it on the way out.
    assert spark.range(3).count() == 3
