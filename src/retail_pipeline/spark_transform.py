"""Spark engine for the silver and gold models.

The same seven models as the SQL files in `sql/`, written with the PySpark
DataFrame API. Spark reads the bronze Parquet written by ingest and writes
silver and gold back to the lake as Parquet. The DuckDB warehouse is then
loaded from those files, so the quality gates and ad hoc queries run unchanged
whichever engine built the tables. `tests/test_spark.py` builds every model on
both engines from the same bronze data and requires identical results.

Needs the optional extra (`pip install -e ".[spark]"`) and a Java 17+ runtime.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .transform import GOLD_PREFIX, connect

log = logging.getLogger(__name__)

CLOSED_STATUSES = ("CANCELLED", "REFUNDED")
STATUS_RANK = {
    "PLACED": 1,
    "PAID": 2,
    "SHIPPED": 3,
    "DELIVERED": 4,
    "CANCELLED": 5,
    "REFUNDED": 6,
}
# unit_price is serialized as a JSON string to keep it exact; cast after parsing.
ITEMS_SCHEMA = "array<struct<sku:string,category:string,quantity:int,unit_price:string>>"


def get_spark(master: str | None = None) -> SparkSession:
    """Local session by default; SPARK_MASTER overrides the master URL."""
    spark = (
        SparkSession.builder.appName("retail-data-pipeline")
        .master(master or os.environ.get("SPARK_MASTER", "local[*]"))
        # Bucket dates in UTC, like bronze event_date partitions and the DuckDB engine.
        .config("spark.sql.session.timeZone", "UTC")
        # Write timestamps as INT64 micros (the Parquet standard) instead of legacy INT96.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# helpers -----------------------------------------------------------------------


def _order_date() -> Column:
    return F.to_date(F.coalesce("placed_at", "first_event_at"))


def _is_open() -> Column:
    return ~F.col("current_status").isin(*CLOSED_STATUSES)


def _first_ts(status: str) -> Column:
    return F.min(F.when(F.col("status") == status, F.col("event_ts")))


def _round_half_up(col: Column, digits: int) -> Column:
    """Round on the exact decimal value, as the SQL models do.

    Averages, quantiles and ratios are DOUBLE, where 35.65 is stored as 35.6499...
    Casting to DECIMAL before rounding gives the same answer on every engine.
    """
    return F.round(col.cast("decimal(18,6)"), digits)


def _boundaries_crossed(unit: str, start: str, end: str) -> Column:
    """Number of `unit` boundaries between two timestamps.

    Matches DuckDB's date_diff, which counts boundaries crossed rather than
    whole units elapsed (11:59 to 12:01 is one hour, not zero).
    """
    seconds = F.unix_seconds(F.date_trunc(unit, F.col(end))) - F.unix_seconds(
        F.date_trunc(unit, F.col(start))
    )
    return (seconds / {"minute": 60, "hour": 3600}[unit]).cast("long")


# silver ------------------------------------------------------------------------


def silver_order_events(bronze: DataFrame) -> DataFrame:
    # Kafka delivery is at least once; keep the first copy of each event we ingested.
    first_copy = Window.partitionBy("event_id").orderBy("ingested_at", "source_offset")
    return bronze.withColumn("rn", F.row_number().over(first_copy)).filter("rn = 1").drop("rn")


def silver_orders(events: DataFrame) -> DataFrame:
    rank = F.create_map(*[F.lit(v) for pair in STATUS_RANK.items() for v in pair])
    return (
        events.withColumn("status_rank", rank[F.col("status")])
        .groupBy("order_id")
        .agg(
            F.any_value("customer_id").alias("customer_id"),
            F.any_value("store_id").alias("store_id"),
            F.any_value("channel").alias("channel"),
            F.any_value("currency").alias("currency"),
            # Event time decides, not arrival time, so a late PAID never overwrites
            # DELIVERED. Ties on event_ts fall back to lifecycle rank.
            F.max_by("status", F.struct("event_ts", "status_rank")).alias("current_status"),
            _first_ts("PLACED").alias("placed_at"),
            _first_ts("PAID").alias("paid_at"),
            _first_ts("SHIPPED").alias("shipped_at"),
            _first_ts("DELIVERED").alias("delivered_at"),
            F.min("event_ts").alias("first_event_at"),
            F.max("event_ts").alias("last_event_at"),
            F.min_by("order_total", "event_ts").alias("order_total"),
            F.min_by("items_json", "event_ts").alias("items_json"),
            F.count(F.lit(1)).alias("event_count"),
        )
    )


def silver_order_items(orders: DataFrame) -> DataFrame:
    item = F.col("item")
    return orders.select(
        "order_id",
        "store_id",
        "current_status",
        _order_date().alias("order_date"),
        F.explode(F.from_json("items_json", ITEMS_SCHEMA)).alias("item"),
    ).select(
        "order_id",
        "store_id",
        "current_status",
        "order_date",
        item.sku.alias("sku"),
        item.category.alias("category"),
        item.quantity.alias("quantity"),
        item.unit_price.cast("decimal(10,2)").alias("unit_price"),
        (item.quantity * item.unit_price.cast("decimal(10,2)")).alias("line_total"),
    )


# gold --------------------------------------------------------------------------


def gold_daily_store_sales(orders: DataFrame) -> DataFrame:
    status = F.col("current_status")
    return (
        orders.groupBy(_order_date().alias("order_date"), "store_id", "channel")
        .agg(
            F.count(F.lit(1)).alias("orders"),
            F.sum("order_total").alias("gross_revenue"),
            F.sum(F.when(_is_open(), F.col("order_total"))).alias("net_revenue"),
            _round_half_up(F.avg("order_total"), 2).alias("avg_order_value"),
            F.count_if(status == "CANCELLED").alias("cancelled_orders"),
            F.count_if(status == "REFUNDED").alias("refunded_orders"),
        )
        .orderBy("order_date", "store_id", "channel")
    )


def gold_category_revenue(items: DataFrame) -> DataFrame:
    return (
        items.filter(_is_open())
        .groupBy("order_date", "category")
        .agg(
            F.sum("quantity").alias("units"),
            F.sum("line_total").alias("gross_revenue"),
            F.countDistinct("order_id").alias("orders"),
        )
        .orderBy("order_date", F.desc("gross_revenue"))
    )


def gold_customer_rfm(orders: DataFrame) -> DataFrame:
    # Recency is measured from the latest event anywhere in the data.
    as_of = orders.agg(F.max("last_event_at").alias("as_of"))
    base = (
        orders.filter(_is_open())
        .groupBy("customer_id")
        .agg(
            F.max(F.coalesce("placed_at", "first_event_at")).alias("last_order_at"),
            F.count(F.lit(1)).alias("frequency"),
            F.sum("order_total").alias("monetary"),
        )
        .crossJoin(F.broadcast(as_of))
        .select(
            "customer_id",
            F.datediff(F.to_date("as_of"), F.to_date("last_order_at")).alias("recency_days"),
            "frequency",
            "monetary",
        )
    )

    # Scoring ranks every customer, so these windows are deliberately global.
    # customer_id breaks ties so scores are deterministic on both engines.
    def quintile(col: str) -> Column:
        return F.ntile(5).over(Window.orderBy(col, "customer_id"))

    r, f = F.col("r_score"), F.col("f_score")
    return base.withColumns(
        {
            "r_score": 6 - quintile("recency_days"),
            "f_score": quintile("frequency"),
            "m_score": quintile("monetary"),
        }
    ).withColumn(
        "segment",
        F.when((r >= 4) & (f >= 4), "champion")
        .when(r >= 4, "recent")
        .when(f >= 4, "loyal_lapsing")
        .when(r <= 2, "at_risk")
        .otherwise("regular"),
    )


def gold_fulfillment_sla(orders: DataFrame) -> DataFrame:
    hours = _boundaries_crossed("minute", "placed_at", "delivered_at") / 60.0
    within_72h = _boundaries_crossed("hour", "placed_at", "delivered_at") <= 72
    return (
        orders.filter(F.col("placed_at").isNotNull() & F.col("delivered_at").isNotNull())
        .groupBy("store_id")
        .agg(
            F.count(F.lit(1)).alias("delivered_orders"),
            _round_half_up(F.percentile(hours, 0.5), 1).alias("p50_hours"),
            _round_half_up(F.percentile(hours, 0.9), 1).alias("p90_hours"),
            _round_half_up(100.0 * F.count_if(within_72h) / F.count(F.lit(1)), 1).alias(
                "pct_within_72h"
            ),
        )
        .orderBy("store_id")
    )


# runner ------------------------------------------------------------------------

# (table, builder, input tables), in dependency order like the numbered SQL files.
MODELS: list[tuple[str, Callable[..., DataFrame], tuple[str, ...]]] = [
    ("silver_order_events", silver_order_events, ("bronze_order_events",)),
    ("silver_orders", silver_orders, ("silver_order_events",)),
    ("silver_order_items", silver_order_items, ("silver_orders",)),
    ("gold_daily_store_sales", gold_daily_store_sales, ("silver_orders",)),
    ("gold_category_revenue", gold_category_revenue, ("silver_order_items",)),
    ("gold_customer_rfm", gold_customer_rfm, ("silver_orders",)),
    ("gold_fulfillment_sla", gold_fulfillment_sla, ("silver_orders",)),
]


def table_path(lake_dir: str | Path, table: str) -> Path:
    """Silver goes to lake/silver/<table>.parquet, gold to lake/gold/<name>.parquet."""
    if table.startswith(GOLD_PREFIX):
        return Path(lake_dir) / "gold" / f"{table.removeprefix(GOLD_PREFIX)}.parquet"
    return Path(lake_dir) / "silver" / f"{table}.parquet"


def load_warehouse(lake_dir: str | Path, tables: list[str]) -> None:
    """Load Spark's Parquet output into the DuckDB warehouse for checks and queries."""
    con = connect(lake_dir)
    try:
        for table in tables:
            files = (table_path(lake_dir, table) / "*.parquet").as_posix()
            con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM read_parquet('{files}')")
    finally:
        con.close()


def run_models_spark(lake_dir: str | Path, spark: SparkSession | None = None) -> dict[str, int]:
    """Build every model on Spark and return row counts per table."""
    active = SparkSession.getActiveSession()
    session = spark or active or get_spark()
    try:
        bronze = Path(lake_dir) / "bronze" / "order_events"
        frames = {"bronze_order_events": session.read.parquet(str(bronze))}
        counts: dict[str, int] = {}
        for table, build, inputs in MODELS:
            started = time.perf_counter()
            df = build(*(frames[name] for name in inputs))
            if table.startswith(GOLD_PREFIX):
                df = df.coalesce(1)  # gold tables are small; one file each is easier to consume
            out = str(table_path(lake_dir, table))
            df.write.mode("overwrite").parquet(out)
            # Read back from Parquet so downstream models start from the materialized table.
            frames[table] = session.read.parquet(out)
            counts[table] = frames[table].count()
            log.info(
                "built %s (%d rows) in %.2fs", table, counts[table], time.perf_counter() - started
            )
        load_warehouse(lake_dir, list(counts))
        return counts
    finally:
        if spark is None and active is None:
            session.stop()
