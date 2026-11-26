"""Bronze -> silver -> gold on DuckDB, stored as Parquet.

* **bronze**: raw events, append-only, one Parquet file per landing file. A
  manifest of content hashes makes ingestion idempotent: re-running never
  double-loads a file, and a file whose content changed is loaded again.
* **silver**: one row per order with its latest state. Each run merges only
  the new bronze batches (incremental), and rows that break the contract go
  to a quarantine table with the reason instead of silently disappearing.
* **gold**: business tables rebuilt from silver (daily revenue in EUR per
  country, customer lifetime value, order funnel).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import duckdb

# Dated FX table: (valid_from, currency, EUR per unit). An order uses the latest rate whose
# valid_from is on or before the order's day. The rates are demo values, not market data;
# replace or extend this list with a real rate feed.
FX_RATES: list[tuple[str, str, float]] = [
    ("2000-01-01", "EUR", 1.0),
    ("2000-01-01", "USD", 0.92),
    ("2000-01-01", "GBP", 1.17),
    ("2000-01-01", "TND", 0.30),
    ("2026-01-03", "USD", 0.95),  # demo change so history shows up in the data
]
FX_TO_EUR = {c: r for d, c, r in FX_RATES}  # latest rate per currency, kept for reference
VALID_STATUS = ("created", "paid", "shipped", "refunded")


@dataclass
class RunStats:
    files_ingested: int
    files_skipped: int
    bronze_rows: int
    silver_upserts: int
    quarantined: int


def _hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Lakehouse:
    def __init__(self, root: Path):
        self.root = Path(root)
        for layer in ("bronze", "silver", "gold"):
            (self.root / layer).mkdir(parents=True, exist_ok=True)
        self.manifest_path = self.root / "bronze" / "_manifest.json"
        self.db = duckdb.connect()

    # -- bronze -------------------------------------------------------------
    def _manifest(self) -> dict[str, str]:
        if self.manifest_path.exists():
            return json.loads(self.manifest_path.read_text())
        return {}

    def ingest(self, landing: Path) -> tuple[list[str], int]:
        """Copy new or changed landing files to bronze. Returns (batch ids, skipped)."""
        manifest = self._manifest()
        batches, skipped = [], 0
        for src in sorted(Path(landing).glob("*.jsonl")):
            digest = _hash(src)
            if manifest.get(src.name) == digest:
                skipped += 1
                continue
            batch = f"{src.stem}-{digest[:12]}"
            out = self.root / "bronze" / f"{batch}.parquet"
            self.db.execute(
                f"""COPY (
                    SELECT *, '{src.name}' AS _source_file, '{batch}' AS _batch, now() AS _ingested_at
                    FROM read_json(?, format='newline_delimited', columns={{
                        'order_id': 'VARCHAR', 'customer_id': 'VARCHAR', 'country': 'VARCHAR',
                        'currency': 'VARCHAR', 'amount': 'DOUBLE', 'status': 'VARCHAR',
                        'updated_at': 'VARCHAR'}})
                ) TO '{out}' (FORMAT parquet)""",
                [str(src)],
            )
            manifest[src.name] = digest
            batches.append(batch)
        self.manifest_path.write_text(json.dumps(manifest, indent=1, sort_keys=True))
        return batches, skipped

    # -- silver -------------------------------------------------------------
    def _contract_sql(self) -> str:
        currencies = ", ".join(f"'{c}'" for c in FX_TO_EUR)
        statuses = ", ".join(f"'{s}'" for s in VALID_STATUS)
        return f"""
            CASE
              WHEN order_id IS NULL THEN 'missing order_id'
              WHEN customer_id IS NULL THEN 'missing customer_id'
              WHEN currency NOT IN ({currencies}) THEN 'unknown currency ' || coalesce(currency, 'NULL')
              WHEN amount IS NULL OR amount < 0 THEN 'invalid amount'
              WHEN status NOT IN ({statuses}) THEN 'unknown status'
              WHEN try_cast(updated_at AS TIMESTAMPTZ) IS NULL THEN 'bad timestamp'
            END"""

    def merge_silver(self, batches: list[str]) -> tuple[int, int]:
        """Merge new bronze batches into silver.orders. Returns (rows upserted, rows quarantined)."""
        silver = self.root / "silver" / "orders.parquet"
        quarantine = self.root / "silver" / "quarantine.parquet"
        if not batches:
            return 0, 0
        files = [str(self.root / "bronze" / f"{b}.parquet") for b in batches]
        db = self.db
        db.execute("CREATE OR REPLACE TEMP TABLE batch AS SELECT * FROM read_parquet(?)", [files])
        db.execute(f"CREATE OR REPLACE TEMP TABLE checked AS SELECT *, {self._contract_sql()} AS _error FROM batch")
        bad = db.execute("SELECT count(*) FROM checked WHERE _error IS NOT NULL").fetchone()[0]
        old_q = f"SELECT * FROM read_parquet('{quarantine}')" if quarantine.exists() else None
        new_q = "SELECT * EXCLUDE (_error), _error AS reason FROM checked WHERE _error IS NOT NULL"
        db.execute(f"COPY ({new_q}{' UNION ALL BY NAME ' + old_q if old_q else ''}) TO '{quarantine}' (FORMAT parquet)")

        # Latest event per order wins; ties (exact duplicates) collapse to one row.
        db.execute("""
            CREATE OR REPLACE TEMP TABLE incoming AS
            SELECT order_id, customer_id, country, currency, amount, status,
                   timezone('UTC', cast(updated_at AS TIMESTAMPTZ)) AS updated_at, _batch  -- stored as UTC
            FROM checked WHERE _error IS NULL
            QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY cast(updated_at AS TIMESTAMPTZ) DESC, _batch DESC) = 1
        """)
        upserts = db.execute("SELECT count(*) FROM incoming").fetchone()[0]
        if silver.exists():
            # A late event older than what silver already has must not roll an order back.
            db.execute(f"""
                CREATE OR REPLACE TEMP TABLE merged AS
                SELECT * FROM (
                    SELECT * FROM read_parquet('{silver}')
                    UNION ALL BY NAME SELECT * FROM incoming
                ) QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _batch DESC) = 1
            """)
        else:
            db.execute("CREATE OR REPLACE TEMP TABLE merged AS SELECT * FROM incoming")
        tmp = silver.with_suffix(".tmp.parquet")
        db.execute(f"COPY merged TO '{tmp}' (FORMAT parquet)")
        tmp.replace(silver)
        return upserts, bad

    # -- gold ---------------------------------------------------------------
    def register_views(self) -> None:
        """Expose every silver and gold table as a view; ``orders`` gains ``amount_eur``."""
        for layer in ("silver", "gold"):
            for f in (self.root / layer).glob("*.parquet"):
                self.db.execute(f"CREATE OR REPLACE TEMP VIEW {f.stem} AS SELECT * FROM read_parquet('{f}')")
        silver = self.root / "silver" / "orders.parquet"
        if silver.exists():
            values = ", ".join(f"(DATE '{d}', '{c}', {r})" for d, c, r in FX_RATES)
            self.db.execute(
                f"CREATE OR REPLACE TEMP TABLE fx_rates AS "
                f"SELECT * FROM (VALUES {values}) t(valid_from, currency, to_eur)"
            )
            self.db.execute(f"""
                CREATE OR REPLACE TEMP VIEW orders AS
                SELECT o.*, round(o.amount * fx.to_eur, 2) AS amount_eur
                FROM read_parquet('{silver}') o
                LEFT JOIN LATERAL (
                    SELECT to_eur FROM fx_rates
                    WHERE fx_rates.currency = o.currency AND fx_rates.valid_from <= cast(o.updated_at AS DATE)
                    ORDER BY valid_from DESC LIMIT 1
                ) fx ON true
            """)
        if not (self.root / "silver" / "quarantine.parquet").exists():
            self.db.execute("CREATE OR REPLACE TEMP VIEW quarantine AS SELECT NULL::VARCHAR AS reason WHERE false")

    def build_gold(self) -> None:
        self.register_views()
        gold = self.root / "gold"
        queries = {
            "daily_revenue": """
                SELECT cast(updated_at AS DATE) AS day, country,
                       count(*) AS orders, round(sum(amount_eur), 2) AS revenue_eur
                FROM orders WHERE status IN ('paid', 'shipped')
                GROUP BY ALL ORDER BY day, country""",
            "customer_ltv": """
                SELECT customer_id, count(*) AS orders,
                       round(sum(amount_eur) FILTER (WHERE status IN ('paid', 'shipped')), 2) AS ltv_eur,
                       count(*) FILTER (WHERE status = 'refunded') AS refunds
                FROM orders GROUP BY ALL ORDER BY ltv_eur DESC NULLS LAST""",
            "order_funnel": """
                SELECT status, count(*) AS orders,
                       round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct
                FROM orders GROUP BY ALL ORDER BY orders DESC""",
        }
        for name, sql in queries.items():
            self.db.execute(f"COPY ({sql}) TO '{gold / (name + '.parquet')}' (FORMAT parquet)")

    def run(self, landing: Path) -> RunStats:
        batches, skipped = self.ingest(landing)
        bronze_rows = 0
        if batches:
            files = [str(self.root / "bronze" / f"{b}.parquet") for b in batches]
            bronze_rows = self.db.execute("SELECT count(*) FROM read_parquet(?)", [files]).fetchone()[0]
        upserts, bad = self.merge_silver(batches)
        if (self.root / "silver" / "orders.parquet").exists():
            self.build_gold()
        return RunStats(len(batches), skipped, bronze_rows, upserts, bad)

    def query(self, sql: str) -> list[tuple]:
        """Run SQL against the silver and gold views (see ``register_views``)."""
        self.register_views()
        return self.db.execute(sql).fetchall()
