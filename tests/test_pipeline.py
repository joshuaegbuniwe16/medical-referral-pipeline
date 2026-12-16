import sqlite3
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import generate_data  # noqa: E402
import pipeline  # noqa: E402


def setup_module(module):
    generate_data.main()
    pipeline.main()


def test_dates_in_both_formats_are_parsed():
    s = pd.Series(["2026-03-01 14:00", "01/03/2026 14:00", "not a date"])
    out = pipeline.parse_dates(s)
    assert out.iloc[0] == out.iloc[1]
    assert pd.isna(out.iloc[2])


def test_duplicates_removed():
    with sqlite3.connect(pipeline.DB_PATH) as conn:
        dupes = conn.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT referral_id) FROM silver_referrals"
        ).fetchone()[0]
    assert dupes == 0


def test_reminders_reduce_no_shows():
    with sqlite3.connect(pipeline.DB_PATH) as conn:
        m = dict(conn.execute("SELECT metric, value FROM metrics_summary").fetchall())
    assert m["no_show_rate_with_reminder_pct"] < m["no_show_rate_without_reminder_pct"]


def test_bad_rows_are_quarantined_not_lost():
    with sqlite3.connect(pipeline.DB_PATH) as conn:
        q = conn.execute("SELECT COUNT(*) FROM silver_quarantine").fetchone()[0]
    assert q > 0
