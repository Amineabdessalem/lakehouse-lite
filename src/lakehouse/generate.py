"""Synthetic order events with the mess real sources have.

Each day produces one JSON-lines file in the landing zone. Orders are created
and later updated (paid, shipped, refunded), so the same ``order_id`` appears
several times across days. A small share of rows is deliberately broken:
exact duplicates, missing customers, unknown currencies, negative amounts and
events that arrive days late.
"""

from __future__ import annotations

import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

COUNTRIES = ["DE", "FR", "TN", "US", "GB", "ES", "IT", "NL"]
CURRENCIES = {"DE": "EUR", "FR": "EUR", "ES": "EUR", "IT": "EUR", "NL": "EUR", "TN": "TND", "US": "USD", "GB": "GBP"}
STATUS_FLOW = ["created", "paid", "shipped"]


def _ts(day: date, rng: random.Random) -> str:
    t = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) + timedelta(seconds=rng.randrange(86400))
    return t.isoformat().replace("+00:00", "Z")


def generate(landing: Path, start: date, days: int, orders_per_day: int = 200, seed: int = 0,
             dirty: float = 0.03) -> list[Path]:
    """Write ``days`` daily files to ``landing`` and return their paths."""
    rng = random.Random(seed)
    landing.mkdir(parents=True, exist_ok=True)
    open_orders: list[dict] = []
    late: dict[date, list[dict]] = {}
    written = []
    next_id = 1
    for d in range(days):
        day = start + timedelta(days=d)
        events: list[dict] = late.pop(day, [])
        for _ in range(orders_per_day):
            country = rng.choice(COUNTRIES)
            order = {
                "order_id": f"o{next_id:07d}",
                "customer_id": f"c{rng.randrange(1, orders_per_day * 3):06d}",
                "country": country,
                "currency": CURRENCIES[country],
                "amount": round(rng.lognormvariate(3.5, 0.8), 2),
                "status": "created",
                "updated_at": _ts(day, rng),
            }
            next_id += 1
            events.append(dict(order))
            open_orders.append(order)
        still_open = []
        for order in open_orders:
            if rng.random() > 0.6:  # no change today
                still_open.append(order)
                continue
            if order["status"] == "paid" and rng.random() < 0.05:
                order["status"] = "refunded"
            else:
                order["status"] = STATUS_FLOW[STATUS_FLOW.index(order["status"]) + 1]
            order["updated_at"] = _ts(day, rng)
            events.append(dict(order))
            if order["status"] in ("created", "paid"):
                still_open.append(order)
        open_orders = still_open
        out = []
        for e in events:
            r = rng.random()
            if r < dirty * 0.3:
                out.append(e)  # exact duplicate delivery
            elif r < dirty * 0.5:
                e = {**e, "customer_id": None}
            elif r < dirty * 0.65:
                e = {**e, "currency": "XXX"}
            elif r < dirty * 0.8:
                e = {**e, "amount": -e["amount"]}
            elif r < dirty:
                late.setdefault(day + timedelta(days=rng.randint(1, 3)), []).append(e)
                continue
            out.append(e)
        rng.shuffle(out)
        path = landing / f"orders_{day.isoformat()}.jsonl"
        path.write_text("".join(json.dumps(e) + "\n" for e in out))
        written.append(path)
    return written
