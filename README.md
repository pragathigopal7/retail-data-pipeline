# retail-data-pipeline

[![ci](https://github.com/pragathigopal7/retail-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/pragathigopal7/retail-data-pipeline/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.10%20%7C%203.12-blue)
![ruff](https://img.shields.io/badge/lint-ruff-261230)
[![license](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A streaming retail orders pipeline that takes raw order events from Kafka, enforces a schema contract at the edge, and builds a medallion lakehouse (bronze, silver, gold) on Parquet with DuckDB or PySpark as the engine, plus data quality gates that block bad data from reaching analytics.

**Stack:** Python · Kafka (Redpanda) · Pydantic · DuckDB · PySpark · Parquet / PyArrow · SQL · Docker Compose · GitHub Actions

**At a glance (5,000-order run):** 19,365 events processed, 406 malformed events (2.1%) quarantined in the dead-letter queue with their rejection reason, 7 silver and gold models built (row for row identical on DuckDB and Spark), and 8 quality gates evaluated before the warehouse is trusted. Runs locally with no infrastructure in a few seconds.

The event generator deliberately injects the problems real streams have, so the pipeline has something to prove:

| Problem in the stream | How the pipeline handles it |
|---|---|
| Duplicate deliveries (at-least-once Kafka semantics) | Deduplicated by `event_id` in silver |
| Late and out-of-order events | Order state is resolved by **event time**, never arrival time, so a late `PAID` cannot overwrite `DELIVERED` |
| Malformed payloads (missing fields, bad enums, naive timestamps, negative quantities) | Rejected by a Pydantic contract and routed to a dead-letter queue with the reason |
| A producer that suddenly sends garbage | DLQ ratio budget fails the run before gold tables are trusted |
| Crash mid-run | Offsets are committed only after a batch is durably written; re-runs resume from the checkpoint |

## Architecture

```mermaid
flowchart LR
    G[Order service<br/>synthetic generator] -->|JSON, keyed by order_id| K[(Kafka / Redpanda<br/>retail.orders.v1)]
    G -.->|file replay| F[JSONL]
    K --> I[Ingest<br/>Pydantic contract]
    F --> I
    I -->|valid| B[(Bronze<br/>Parquet, partitioned by event_date)]
    I -->|invalid + reason| D[(Dead letter queue)]
    B -->|DuckDB or PySpark| S[Silver models<br/>dedup, current order state, line items]
    S --> GO[Gold models<br/>daily sales, category revenue,<br/>customer RFM, fulfillment SLA]
    GO --> Q{Quality gates}
    D --> Q
    Q -->|pass| W[(DuckDB warehouse<br/>+ gold Parquet)]
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | `order_events` | Validated events with source offset and ingest time, Hive partitioned by `event_date` |
| Silver | `silver_order_events`, `silver_orders`, `silver_order_items` | Dedup, one row per order with lifecycle timestamps and current status, exploded line items |
| Gold | `gold_daily_store_sales`, `gold_category_revenue`, `gold_customer_rfm`, `gold_fulfillment_sla` | Business-facing aggregates, also exported as Parquet for any engine |

Transforms are plain SQL files in [`src/retail_pipeline/sql/`](src/retail_pipeline/sql), run in order, so they read like dbt models without the extra tooling. The same models also run on PySpark ([On Spark](#on-spark)), with a parity test that holds both engines to identical output.

## Quickstart

No infrastructure needed for file mode:

```bash
pip install -e ".[dev]"
retail-pipeline run --orders 5000
```

```
wrote 19365 events to lake/landing/events.jsonl
ingest: read=19365 valid=18959 dlq=406 batches=39
  dlq reason customer_id: 88
  dlq reason event_ts: 86
  ...
transform (duckdb):
  silver_order_events             18435 rows
  silver_orders                    5000 rows
  ...
[PASS] silver_order_events.event_id is unique: 0 rows
[PASS] line items reconcile to order total: 0 rows
[WARN] delivered orders were shipped first: 93 rows
[PASS] dead letter ratio within budget: 0.021 ratio
```

Add `--report lake/quality.json` to `run` or `check` to also write every gate's status, observed value and threshold as JSON, ready for CI artifacts or a metrics exporter.

The `WARN` is expected: it flags orders whose `SHIPPED` event was malformed and sent to the DLQ, which is exactly the kind of gap an on-call engineer would want surfaced.

### Quality gates

Each gate is a SQL query in [`quality.py`](src/retail_pipeline/quality.py). Blocking gates fail the run; warnings are reported without blocking.

| Gate | Severity | Passes when |
|---|---|---|
| `silver_order_events.event_id` is unique | Blocking | 0 duplicate events |
| `silver_orders.order_id` is unique | Blocking | 0 duplicate orders |
| Order totals are positive | Blocking | 0 orders with total ≤ 0 |
| Line items reconcile to order total | Blocking | Line totals match the order within $0.01 |
| Gold net revenue never exceeds gross | Blocking | 0 violating store-days |
| Dead-letter ratio within budget | Blocking | DLQ ratio ≤ 5% (set with `--max-dlq-ratio`) |
| Delivered orders were shipped first | Warning | 0 orders delivered without a valid ship event |
| Orders missing their `PLACED` event | Warning | Ratio ≤ 5% |

### With Kafka (Redpanda)

```bash
pip install -e ".[dev,kafka]"
make kafka-demo        # starts Redpanda + console, produces, ingests, transforms, checks
open http://localhost:8080   # Redpanda console to browse the topic
make kafka-down
```

The producer keys messages by `order_id` so all events for one order land in the same partition, and enables idempotent produce. The consumer disables auto commit and commits only after bronze and DLQ writes succeed.

### On Spark

The silver and gold models are also written with the PySpark DataFrame API in [`spark_transform.py`](src/retail_pipeline/spark_transform.py). Spark reads the bronze Parquet, writes silver and gold back to the lake as Parquet, and the DuckDB warehouse is loaded from those files, so the quality gates and the queries below work the same whichever engine built the tables.

```bash
pip install -e ".[dev,spark]"                  # needs a Java 17+ runtime
retail-pipeline run --orders 5000 --engine spark
retail-pipeline transform --engine spark       # or rebuild an existing lake
make test-spark                                # engine parity tests
```

It runs in local mode by default; `SPARK_MASTER` overrides the master URL, as long as the executors can see the lake directory.

The parity test builds every model on both engines from the same bronze data and requires every row of all seven tables to match. Getting there meant pinning down semantics that differ between engines:

* **Current status:** `ARG_MAX(status, (event_ts, status_rank))` becomes `max_by` over `struct(event_ts, status_rank)`, which Spark compares field by field the same way.
* **Time zones:** both engines pin the session to UTC, so order dates line up with the bronze `event_date` partitions instead of following the machine's local time.
* **Date math:** DuckDB's `date_diff` counts unit boundaries crossed rather than whole units elapsed, so the Spark version truncates both timestamps before subtracting.
* **Rounding:** averages, quantiles and ratios are cast to DECIMAL before `ROUND` on both engines. As a DOUBLE, 35.65 is stored as 35.6499..., which DuckDB rounds down and Spark rounds up.
* **Ties:** RFM quintiles break ties on `customer_id`, so scores are deterministic from run to run as well as across engines.

## Querying the results

```python
import duckdb
con = duckdb.connect("lake/warehouse.duckdb")
con.sql("SELECT * FROM gold_fulfillment_sla").show()
con.sql("SELECT segment, COUNT(*), AVG(monetary) FROM gold_customer_rfm GROUP BY 1").show()
```

Sample fulfillment output (5,000 orders):

| store_id | delivered_orders | p50_hours | p90_hours | pct_within_72h |
|---|---|---|---|---|
| ST-0101 | 752 | 35.5 | 53.2 | 100.0 |
| ST-0207 | 822 | 36.1 | 52.1 | 100.0 |
| ST-0315 | 732 | 35.7 | 51.8 | 100.0 |

## Project layout

```
src/retail_pipeline/
  cli.py              retail-pipeline command (run, generate, produce, ingest, transform, check)
  schemas.py          event contract (Pydantic)
  generator.py        synthetic order lifecycles with injected faults
  sources.py          FileSource / KafkaSource with checkpointed offsets, Kafka producer
  ingest.py           validation, bronze Parquet writes, dead letter queue
  transform.py        runs the SQL models in DuckDB, exports gold Parquet
  spark_transform.py  the same models on the PySpark DataFrame API
  quality.py          blocking and warning data quality checks
  sql/                silver and gold models
tests/                contract, dedup, late events, checkpointing, end to end gates, engine parity
```

## Tests

```bash
make test lint
```

The suite covers the schema contract, generator determinism, DLQ routing, checkpoint resume, deduplication, late event handling, revenue exclusion for cancelled orders, and an end-to-end run where every blocking gate must pass. CI runs it on Python 3.10 and 3.12 plus a full 5,000-order pipeline run, and uploads the JSON quality report as a build artifact. A separate Spark job installs Java 17 and PySpark, runs the engine parity tests (skipped locally unless the `spark` extra is installed), and repeats the 5,000-order run on Spark.

## Design notes

* **Why validate at ingest instead of in silver?** A contract at the edge means bronze is always queryable with a known schema, and bad producers show up immediately as DLQ volume rather than as subtle nulls three tables later.
* **Why event time for state?** Mobile clients and retries make arrival order unreliable. Resolving status with `ARG_MAX(status, (event_ts, lifecycle_rank))` makes the result independent of delivery order.
* **Why DuckDB?** It gives warehouse style SQL over Parquet with zero infrastructure. The bronze and gold layers are plain Parquet, so the same models port directly to Spark (included, with a parity test), Trino, or Snowflake external tables.
* **Why does the Spark path still load DuckDB?** Spark does the compute and writes Parquet; DuckDB serves the warehouse. That keeps a single implementation of the quality gates, so a gate cannot pass on one engine and fail on the other because the check itself was ported differently.

## Possible extensions

* Swap the batch transform for incremental models keyed on `ingested_at`
* Register schemas in a schema registry and evolve to `schema_version` 2
* Orchestrate with Airflow or Dagster and push the JSON quality report to a metrics backend

## License

MIT
