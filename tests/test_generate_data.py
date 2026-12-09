import csv
from datetime import date
from pathlib import Path

from src.ingestion.generate_data import COLUMNS, generate


def _read(path: Path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_generates_partitioned_files_with_expected_columns(tmp_path):
    generate(tmp_path, date(2025, 1, 1), days=3, orders_per_day=50, seed=1)
    for table, cols in COLUMNS.items():
        first = tmp_path / table / "ingest_date=2025-01-01" / f"{table}.csv"
        assert first.exists(), f"missing {first}"
        assert list(_read(first)[0].keys()) == cols


def test_same_seed_is_deterministic(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    generate(a, date(2025, 1, 1), 3, 50, seed=7)
    generate(b, date(2025, 1, 1), 3, 50, seed=7)
    for f in a.rglob("*.csv"):
        assert f.read_text() == (b / f.relative_to(a)).read_text()


def test_orders_get_status_updates_on_later_days(tmp_path):
    generate(tmp_path, date(2025, 1, 1), days=6, orders_per_day=200, seed=3, dirty_rate=0)
    seen: dict[str, int] = {}
    for f in (tmp_path / "orders").rglob("*.csv"):
        for row in _read(f):
            seen[row["order_id"]] = seen.get(row["order_id"], 0) + 1
    assert any(n > 1 for n in seen.values()), "expected the same order to reappear with a new status"


def test_dirty_rows_are_injected(tmp_path):
    generate(tmp_path, date(2025, 1, 1), days=2, orders_per_day=500, seed=5, dirty_rate=0.05)
    rows = [r for f in (tmp_path / "orders").rglob("*.csv") for r in _read(f)]
    assert len(rows) > len({(r["order_id"], r["updated_at"]) for r in rows}), "no duplicates found"
