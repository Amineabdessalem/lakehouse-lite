"""Declarative data-quality checks that run after each pipeline run.

Each check is a SQL query returning the number of offending rows; zero means
pass. Checks marked ``warn`` are reported but do not fail the run, which is
how quarantine-rate budgets are expressed: some bad input is normal, a spike
is not.
"""

from __future__ import annotations

from dataclasses import dataclass

from lakehouse.pipeline import Lakehouse


@dataclass(frozen=True)
class Check:
    name: str
    sql: str
    severity: str = "error"  # or "warn"


@dataclass(frozen=True)
class Result:
    check: Check
    failures: int

    @property
    def passed(self) -> bool:
        return self.failures == 0


def default_checks(max_quarantine_pct: float = 5.0) -> list[Check]:
    return [
        Check("orders.order_id is unique",
              "SELECT count(*) - count(DISTINCT order_id) FROM orders"),
        Check("orders has no null keys",
              "SELECT count(*) FROM orders WHERE order_id IS NULL OR customer_id IS NULL"),
        Check("orders.amount is non-negative", "SELECT count(*) FROM orders WHERE amount < 0"),
        Check("refunds only follow payment",
              # a refunded order must have been paid, so its amount is set
              "SELECT count(*) FROM orders WHERE status = 'refunded' AND amount IS NULL"),
        Check("daily_revenue matches silver",
              """SELECT abs((SELECT coalesce(sum(revenue_eur), 0) FROM daily_revenue)
                          - (SELECT coalesce(sum(amount_eur), 0) FROM orders WHERE status IN ('paid', 'shipped'))) > 1"""),
        Check(f"quarantine rate under {max_quarantine_pct}%",
              f"""SELECT (100.0 * (SELECT count(*) FROM quarantine)
                         / nullif((SELECT count(*) FROM quarantine) + (SELECT count(*) FROM orders), 0))
                         > {max_quarantine_pct}""", severity="warn"),
    ]


def run_checks(lh: Lakehouse, checks: list[Check] | None = None) -> list[Result]:
    lh.register_views()
    results = []
    for c in checks or default_checks():
        value = lh.db.execute(c.sql).fetchone()[0]
        results.append(Result(c, int(value or 0)))
    return results
