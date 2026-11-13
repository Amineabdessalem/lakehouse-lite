# lakehouse-lite

[![CI](https://github.com/Amineabdessalem/lakehouse-lite/actions/workflows/ci.yml/badge.svg)](https://github.com/Amineabdessalem/lakehouse-lite/actions/workflows/ci.yml)

A lakehouse that fits on a laptop: **bronze → silver → gold** on DuckDB and
Parquet, with idempotent ingestion, incremental merges, a quarantine for bad
rows and data-quality checks. No cluster and no services, just files and SQL.

It is a working model of the patterns behind Delta Lake, Iceberg and dbt
pipelines, small enough to read in one sitting.

## Quick start

```bash
pip install -e ".[dev]"
lakehouse generate --days 14        # synthetic, deliberately messy order events
lakehouse run                       # landing -> bronze -> silver -> gold
lakehouse check                     # data-quality checks (exit 1 on failure)
lakehouse sql "SELECT * FROM order_funnel"
```

## Layers

| Layer | Contents | How it is written |
|---|---|---|
| landing | one JSON-lines file per day from the source system | by the producer (`lakehouse generate`) |
| bronze | raw events as Parquet, plus `_source_file`, `_batch`, `_ingested_at` | append-only; a SHA-256 manifest skips files already loaded |
| silver | `orders`: one row per order, latest state wins; `quarantine`: rejected rows with a reason | incremental merge of only the new bronze batches |
| gold | `daily_revenue` (EUR), `customer_ltv`, `order_funnel` | rebuilt from silver each run |

## What the synthetic data throws at it

The generator emits order lifecycles (`created → paid → shipped`, some
`refunded`) spread across days, plus about 3% broken events: exact
duplicate deliveries, missing customer ids, an unknown currency, negative
amounts and events that arrive 1 to 3 days late.

## Findings from a 14-day run

`lakehouse generate --days 14 && lakehouse run`, 500 orders a day:

| | |
|---|---|
| raw events in bronze | 19,643 |
| orders in silver | 6,996 (2.8 events per order) |
| quarantined rows | 291 (1.5%): 123 missing customer, 92 unknown currency, 76 negative amount |
| landing JSON → silver + gold Parquet | 3.1 MB → 0.67 MB |
| re-run with no new files | 0.14 s, nothing reloaded |

Three things are worth calling out:

1. **"Latest event wins" needs the event time, not the arrival time.** About
   1% of events arrive late. Ordering by arrival would roll a `shipped`
   order back to `paid`; ordering by `updated_at` across the merged history
   keeps it correct (`test_late_event_does_not_roll_back_status`).
2. **Incremental must equal full.** Loading the 14 days one at a time and
   loading them all at once produce the same silver table, row for row. A test
   (`test_incremental_equals_full_load`) checks this, because it is the
   property that silently breaks first in real pipelines.
3. **Quarantine, don't drop.** Rejected rows keep their source file and
   reason, so the 1.5% can be explained and replayed once fixed. The
   quarantine rate is itself monitored with a warning-level check.

## Data-quality checks

`lakehouse check` runs SQL assertions that each return a count of offending
rows: unique and non-null keys, non-negative amounts, gold revenue
reconciling with silver, and a quarantine-rate budget (warning only). Add
your own with `Check(name, sql, severity)`.

## Development

```bash
pip install -e ".[dev]"
pytest -q
ruff check src tests
```

## Roadmap

See [ROADMAP.md](ROADMAP.md).

## License

MIT
