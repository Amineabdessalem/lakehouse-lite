import json
from datetime import date

import pytest

from lakehouse.generate import generate
from lakehouse.pipeline import Lakehouse


@pytest.fixture()
def landing(tmp_path):
    d = tmp_path / "landing"
    generate(d, date(2026, 1, 1), days=4, orders_per_day=150, seed=7)
    return d


def test_full_run_builds_all_layers(tmp_path, landing):
    lh = Lakehouse(tmp_path / "lake")
    stats = lh.run(landing)
    assert stats.files_ingested == 4 and stats.quarantined > 0
    (n_orders,) = lh.query("SELECT count(*) FROM orders")[0]
    (distinct,) = lh.query("SELECT count(DISTINCT order_id) FROM orders")[0]
    assert n_orders == distinct, "silver must hold one row per order"
    reasons = {r for (r,) in lh.query("SELECT DISTINCT reason FROM quarantine")}
    assert "unknown currency XXX" in reasons and "invalid amount" in reasons
    assert lh.query("SELECT count(*) FROM daily_revenue")[0][0] > 0


def test_rerun_is_idempotent(tmp_path, landing):
    lh = Lakehouse(tmp_path / "lake")
    lh.run(landing)
    before = lh.query("SELECT count(*), sum(amount) FROM orders")
    stats = Lakehouse(tmp_path / "lake").run(landing)
    assert stats.files_ingested == 0 and stats.files_skipped == 4
    assert Lakehouse(tmp_path / "lake").query("SELECT count(*), sum(amount) FROM orders") == before


def test_incremental_equals_full_load(tmp_path, landing):
    files = sorted(landing.glob("*.jsonl"))
    step = tmp_path / "step"
    step.mkdir()
    inc = Lakehouse(tmp_path / "inc")
    for f in files:  # one day at a time
        (step / f.name).write_bytes(f.read_bytes())
        inc.run(step)
    full = Lakehouse(tmp_path / "full")
    full.run(landing)
    q = "SELECT order_id, status, updated_at FROM orders ORDER BY order_id"
    assert inc.query(q) == full.query(q)


def test_late_event_does_not_roll_back_status(tmp_path):
    land = tmp_path / "landing"
    land.mkdir()
    base = {"order_id": "o1", "customer_id": "c1", "country": "DE", "currency": "EUR", "amount": 10.0}
    (land / "a.jsonl").write_text(json.dumps({**base, "status": "shipped", "updated_at": "2026-01-03T00:00:00Z"}))
    lh = Lakehouse(tmp_path / "lake")
    lh.run(land)
    (land / "b.jsonl").write_text(json.dumps({**base, "status": "paid", "updated_at": "2026-01-02T00:00:00Z"}))
    lh.run(land)
    assert lh.query("SELECT status FROM orders") == [("shipped",)]


def test_changed_file_is_reingested(tmp_path):
    land = tmp_path / "landing"
    land.mkdir()
    row = {"order_id": "o1", "customer_id": "c1", "country": "US", "currency": "USD", "amount": 5.0,
           "status": "created", "updated_at": "2026-01-01T00:00:00Z"}
    (land / "a.jsonl").write_text(json.dumps(row))
    lh = Lakehouse(tmp_path / "lake")
    lh.run(land)
    (land / "a.jsonl").write_text(json.dumps({**row, "status": "paid", "updated_at": "2026-01-01T01:00:00Z"}))
    assert lh.run(land).files_ingested == 1
    assert lh.query("SELECT status FROM orders") == [("paid",)]


def test_fx_uses_the_rate_valid_on_the_order_day(tmp_path, landing):
    lh = Lakehouse(tmp_path / "lake")
    lh.run(landing)
    rows = lh.query(
        "SELECT cast(updated_at AS DATE) AS day, amount, amount_eur FROM orders "
        "WHERE currency = 'USD' AND amount_eur IS NOT NULL"
    )
    assert rows, "expected USD orders in the demo data"
    for day, amount, amount_eur in rows:
        expected = 0.95 if day >= date(2026, 1, 3) else 0.92
        assert amount_eur == pytest.approx(round(amount * expected, 2), abs=0.01)
