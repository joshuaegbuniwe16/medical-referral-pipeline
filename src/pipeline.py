"""
Referral pipeline: raw CSVs -> bronze -> silver -> gold (star schema) in SQLite.

  bronze : raw data loaded as-is, plus a load timestamp
  silver : cleaned (deduplicated, dates parsed, values standardised, bad rows quarantined)
  gold   : star schema for reporting (fact_referral + dimensions) and a metrics table

Run:  python src/pipeline.py
"""
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from quality_checks import run_checks

ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "data" / "raw"
DB_PATH = ROOT / "output" / "referrals.db"

# Columns that must never appear anywhere in the warehouse (GDPR-first design)
PII_COLUMNS = {"name", "first_name", "last_name", "phone", "email", "address", "dob", "nhs_number", "diagnosis"}


def parse_dates(series: pd.Series) -> pd.Series:
    """Handle both '2026-03-01 14:00' and '01/03/2026 14:00' formats."""
    iso = pd.to_datetime(series, format="%Y-%m-%d %H:%M", errors="coerce")
    uk = pd.to_datetime(series, format="%d/%m/%Y %H:%M", errors="coerce")
    return iso.fillna(uk)


def load_bronze(conn: sqlite3.Connection) -> dict[str, pd.DataFrame]:
    loaded_at = datetime.now(timezone.utc).isoformat()
    tables = {}
    for name in ["referrers", "referrals", "appointments", "sms_messages"]:
        df = pd.read_csv(RAW_DIR / f"{name}.csv")
        assert not (set(df.columns) & PII_COLUMNS), f"PII column found in {name}"
        df["_loaded_at"] = loaded_at
        df.to_sql(f"bronze_{name}", conn, if_exists="replace", index=False)
        tables[name] = df
    return tables


def build_silver(conn: sqlite3.Connection, bronze: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    referrals = bronze["referrals"].drop(columns="_loaded_at")
    referrals = referrals.drop_duplicates(subset="referral_id", keep="first")
    referrals["received_at"] = parse_dates(referrals["received_at"])
    referrals["triaged_at"] = parse_dates(referrals["triaged_at"])
    referrals["channel"] = referrals["channel"].str.lower().str.strip()
    referrals["urgency"] = referrals["urgency"].fillna("unknown")

    # Quarantine rows we can't trust instead of silently dropping them
    bad_mask = referrals["referrer_id"].isna() | referrals["received_at"].isna()
    quarantine = referrals[bad_mask].assign(reason="missing referrer or unparseable date")
    referrals = referrals[~bad_mask]

    appointments = bronze["appointments"].drop(columns="_loaded_at")
    appointments["booked_at"] = parse_dates(appointments["booked_at"])
    appointments["appointment_at"] = parse_dates(appointments["appointment_at"])
    appointments = appointments[appointments["referral_id"].isin(referrals["referral_id"])]

    sms = bronze["sms_messages"].drop(columns="_loaded_at")
    sms["sent_at"] = parse_dates(sms["sent_at"])
    sms["reply"] = sms["reply"].str.upper().fillna("NO_REPLY")
    sms = sms[sms["referral_id"].isin(referrals["referral_id"])]

    referrers = bronze["referrers"].drop(columns="_loaded_at")

    silver = {"referrals": referrals, "appointments": appointments, "sms_messages": sms,
              "referrers": referrers, "quarantine": quarantine}
    for name, df in silver.items():
        df.to_sql(f"silver_{name}", conn, if_exists="replace", index=False)
    return silver


def build_gold(conn: sqlite3.Connection) -> None:
    """Star schema. One row in fact_referral = one referral (the grain)."""
    conn.executescript("""
    DROP TABLE IF EXISTS dim_referrer;
    CREATE TABLE dim_referrer AS
    SELECT referrer_id, referrer_type, region FROM silver_referrers;

    DROP TABLE IF EXISTS dim_date;
    CREATE TABLE dim_date AS
    SELECT DISTINCT
        date(received_at)                       AS date_key,
        CAST(strftime('%Y', received_at) AS INT) AS year,
        CAST(strftime('%m', received_at) AS INT) AS month,
        strftime('%Y-%m', received_at)          AS year_month,
        CASE CAST(strftime('%w', received_at) AS INT)
            WHEN 0 THEN 'Sun' WHEN 1 THEN 'Mon' WHEN 2 THEN 'Tue' WHEN 3 THEN 'Wed'
            WHEN 4 THEN 'Thu' WHEN 5 THEN 'Fri' ELSE 'Sat' END AS weekday
    FROM silver_referrals;

    DROP TABLE IF EXISTS fact_referral;
    CREATE TABLE fact_referral AS
    SELECT
        r.referral_id,
        r.patient_ref,
        r.referrer_id,
        date(r.received_at)                                   AS date_key,
        r.channel,
        r.urgency,
        r.triaged_at IS NOT NULL                              AS is_triaged,
        a.appointment_id IS NOT NULL                          AS is_booked,
        s.message_id IS NOT NULL                              AS reminder_sent,
        COALESCE(s.reply, 'NONE')                             AS sms_reply,
        COALESCE(a.outcome, 'not_booked')                     AS outcome,
        ROUND(julianday(a.booked_at) - julianday(r.received_at), 1) AS days_to_book
    FROM silver_referrals r
    LEFT JOIN silver_appointments a ON a.referral_id = r.referral_id
    LEFT JOIN silver_sms_messages s ON s.referral_id = r.referral_id;

    -- Business metrics, defined once here so every report uses the same logic
    DROP TABLE IF EXISTS metrics_summary;
    CREATE TABLE metrics_summary AS
    SELECT 'total_referrals' AS metric, COUNT(*) * 1.0 AS value FROM fact_referral
    UNION ALL SELECT 'triage_rate_pct', ROUND(100.0 * AVG(is_triaged), 1) FROM fact_referral
    UNION ALL SELECT 'booking_rate_pct', ROUND(100.0 * AVG(is_booked), 1) FROM fact_referral
    UNION ALL SELECT 'avg_days_to_book', ROUND(AVG(days_to_book), 1) FROM fact_referral WHERE is_booked
    UNION ALL SELECT 'no_show_rate_with_reminder_pct',
        ROUND(100.0 * AVG(outcome = 'no_show'), 1) FROM fact_referral WHERE is_booked AND reminder_sent
    UNION ALL SELECT 'no_show_rate_without_reminder_pct',
        ROUND(100.0 * AVG(outcome = 'no_show'), 1) FROM fact_referral WHERE is_booked AND NOT reminder_sent;
    """)


def print_report(conn: sqlite3.Connection) -> None:
    print("\n=== Key metrics ===")
    for metric, value in conn.execute("SELECT metric, value FROM metrics_summary"):
        print(f"{metric:38s} {value}")

    print("\n=== Booking rate by referrer type ===")
    q = """
    SELECT d.referrer_type,
           COUNT(*) AS referrals,
           ROUND(100.0 * AVG(f.is_booked), 1) AS booking_rate_pct,
           RANK() OVER (ORDER BY AVG(f.is_booked) DESC) AS rank
    FROM fact_referral f JOIN dim_referrer d USING (referrer_id)
    GROUP BY d.referrer_type ORDER BY rank;
    """
    print(pd.read_sql(q, conn).to_string(index=False))


def main() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        bronze = load_bronze(conn)
        silver = build_silver(conn, bronze)
        build_gold(conn)
        results = run_checks(conn, bronze, silver)
        print_report(conn)

    failed = [r for r in results if not r[1]]
    print(f"\n=== Data quality: {len(results) - len(failed)}/{len(results)} checks passed ===")
    for name, ok, detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
