"""
Data quality checks, run after every pipeline run.
Each check returns (name, passed, detail). The pipeline fails if any check fails.
"""
import sqlite3

import pandas as pd

PII_COLUMNS = {"name", "first_name", "last_name", "phone", "email", "address", "dob", "nhs_number", "diagnosis"}


def run_checks(conn: sqlite3.Connection, bronze: dict, silver: dict) -> list[tuple[str, bool, str]]:
    results = []

    # 1. Reconciliation: every unique raw referral is either in silver or in quarantine
    raw_unique = bronze["referrals"]["referral_id"].nunique()
    accounted = len(silver["referrals"]) + len(silver["quarantine"])
    results.append(("referrals reconcile", raw_unique == accounted,
                    f"{raw_unique} unique raw = {len(silver['referrals'])} clean + {len(silver['quarantine'])} quarantined"))

    # 2. Primary key is unique in the fact table
    dupes = conn.execute("SELECT COUNT(*) - COUNT(DISTINCT referral_id) FROM fact_referral").fetchone()[0]
    results.append(("fact_referral key unique", dupes == 0, f"{dupes} duplicate keys"))

    # 3. Fact row count matches clean referrals (grain check: one row per referral)
    fact_rows = conn.execute("SELECT COUNT(*) FROM fact_referral").fetchone()[0]
    results.append(("fact grain = 1 row per referral", fact_rows == len(silver["referrals"]),
                    f"{fact_rows} fact rows vs {len(silver['referrals'])} clean referrals"))

    # 4. Every referrer in the fact table exists in the dimension (no orphans)
    orphans = conn.execute("""
        SELECT COUNT(*) FROM fact_referral f
        LEFT JOIN dim_referrer d USING (referrer_id) WHERE d.referrer_id IS NULL
    """).fetchone()[0]
    results.append(("no orphan referrers", orphans == 0, f"{orphans} orphan rows"))

    # 5. Accepted values for outcome and SMS reply
    bad_outcomes = conn.execute("""
        SELECT COUNT(*) FROM fact_referral
        WHERE outcome NOT IN ('attended', 'no_show', 'cancelled', 'not_booked')
    """).fetchone()[0]
    results.append(("outcome accepted values", bad_outcomes == 0, f"{bad_outcomes} invalid"))

    bad_replies = conn.execute("""
        SELECT COUNT(*) FROM fact_referral
        WHERE sms_reply NOT IN ('YES', 'MOVE', 'CANCEL', 'NO_REPLY', 'NONE')
    """).fetchone()[0]
    results.append(("sms reply accepted values", bad_replies == 0, f"{bad_replies} invalid"))

    # 6. No dates in the future or negative booking times
    neg = conn.execute("SELECT COUNT(*) FROM fact_referral WHERE days_to_book < 0").fetchone()[0]
    results.append(("no negative days_to_book", neg == 0, f"{neg} rows"))

    # 7. GDPR: no personal data columns anywhere in the database
    found = set()
    for (table,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table'"):
        cols = {c[1].lower() for c in conn.execute(f"PRAGMA table_info({table})")}
        found |= cols & PII_COLUMNS
    results.append(("no PII columns stored", not found, f"found: {sorted(found) or 'none'}"))

    return results
