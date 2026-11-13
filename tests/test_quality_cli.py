from datetime import date

from lakehouse.cli import main
from lakehouse.generate import generate
from lakehouse.pipeline import Lakehouse
from lakehouse.quality import Check, run_checks


def test_checks_pass_on_clean_run(tmp_path):
    generate(tmp_path / "landing", date(2026, 1, 1), days=3, orders_per_day=100, seed=1)
    lh = Lakehouse(tmp_path / "lake")
    lh.run(tmp_path / "landing")
    results = run_checks(lh)
    assert all(r.passed for r in results if r.check.severity == "error"), [r for r in results if not r.passed]


def test_custom_check_reports_failures(tmp_path):
    generate(tmp_path / "landing", date(2026, 1, 1), days=1, orders_per_day=50, seed=1)
    lh = Lakehouse(tmp_path / "lake")
    lh.run(tmp_path / "landing")
    [res] = run_checks(lh, [Check("no orders from DE", "SELECT count(*) FROM orders WHERE country = 'DE'")])
    assert not res.passed and res.failures > 0


def test_cli_end_to_end(tmp_path, capsys):
    root, landing = str(tmp_path / "lake"), str(tmp_path / "landing")
    assert main(["generate", "--landing", landing, "--days", "2", "--orders-per-day", "80"]) == 0
    assert main(["--root", root, "run", "--landing", landing]) == 0
    assert "ingested 2 files" in capsys.readouterr().out
    assert main(["--root", root, "check"]) == 0
    assert "PASS  orders.order_id is unique" in capsys.readouterr().out
    main(["--root", root, "sql", "SELECT count(*) > 0 FROM daily_revenue"])
    assert capsys.readouterr().out.strip() == "True"
