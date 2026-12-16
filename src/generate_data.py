"""
Generate synthetic referral data for a private practice.

No real people. No names, phone numbers or medical details.
Patients are identified only by a fake reference ID (like a Carebit reference),
which mirrors the GDPR-first design of the real system.

The data is deliberately a bit messy (duplicates, missing values, mixed
formats) so the pipeline has real cleaning work to do.
"""
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

SEED = 42
N_REFERRALS = 600
RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"

REFERRER_TYPES = ["GP", "Physiotherapist", "Insurer", "Self-referral", "Consultant"]
CHANNELS = ["email", "fax", "portal", "phone"]


def make_referrers(rng: random.Random) -> pd.DataFrame:
    rows = []
    for i in range(1, 41):
        rows.append({
            "referrer_id": f"REF{i:03d}",
            "referrer_type": rng.choice(REFERRER_TYPES),
            "region": rng.choice(["North London", "South London", "East London", "West London", "Herts", "Essex"]),
        })
    return pd.DataFrame(rows)


def make_referrals(rng: random.Random, referrers: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    start = datetime(2026, 1, 5)
    referrals, appointments, sms = [], [], []

    for i in range(1, N_REFERRALS + 1):
        referral_id = f"R{i:05d}"
        patient_ref = f"CB-{rng.randint(100000, 999999)}"  # fake Carebit-style reference only
        received = start + timedelta(days=rng.randint(0, 300), hours=rng.randint(8, 18))
        referrer = referrers.sample(1, random_state=rng.randint(0, 10_000)).iloc[0]

        # Status flow: received -> triaged -> booked -> attended / no_show / cancelled
        triaged = rng.random() < 0.92
        booked = triaged and rng.random() < 0.85

        # Mixed date formats on purpose (real exports are messy)
        received_str = received.strftime("%Y-%m-%d %H:%M") if rng.random() < 0.8 else received.strftime("%d/%m/%Y %H:%M")

        referrals.append({
            "referral_id": referral_id,
            "patient_ref": patient_ref,
            "referrer_id": referrer["referrer_id"],
            "channel": rng.choice(CHANNELS).upper() if rng.random() < 0.2 else rng.choice(CHANNELS),
            "received_at": received_str,
            "triaged_at": (received + timedelta(days=rng.randint(0, 4))).strftime("%Y-%m-%d %H:%M") if triaged else None,
            "urgency": rng.choice(["routine", "routine", "routine", "urgent", None]),
        })

        if booked:
            appt_date = received + timedelta(days=rng.randint(3, 35))
            reminded = rng.random() < 0.7
            # Reminded patients no-show less often (that's the point of the reminders)
            no_show_p = 0.08 if reminded else 0.22
            r = rng.random()
            outcome = "no_show" if r < no_show_p else ("cancelled" if r < no_show_p + 0.07 else "attended")

            appointments.append({
                "appointment_id": f"A{i:05d}",
                "referral_id": referral_id,
                "booked_at": (received + timedelta(days=rng.randint(1, 6))).strftime("%Y-%m-%d %H:%M"),
                "appointment_at": appt_date.replace(hour=rng.choice([9, 10, 11, 14, 15, 16]), minute=0).strftime("%Y-%m-%d %H:%M"),
                "outcome": outcome,
            })

            if reminded:
                reply = rng.choices(["YES", "MOVE", "CANCEL", None], weights=[70, 10, 5, 15])[0]
                if outcome == "cancelled":
                    reply = "CANCEL"
                sms.append({
                    "message_id": f"M{i:05d}",
                    "referral_id": referral_id,
                    "sent_at": (appt_date - timedelta(days=2)).strftime("%Y-%m-%d %H:%M"),
                    "reply": reply.lower() if reply and rng.random() < 0.15 else reply,  # mixed case on purpose
                })

    referrals_df = pd.DataFrame(referrals)
    appointments_df = pd.DataFrame(appointments)
    sms_df = pd.DataFrame(sms)

    # Inject duplicates (same referral sent twice, a common real-world problem)
    dupes = referrals_df.sample(15, random_state=SEED)
    referrals_df = pd.concat([referrals_df, dupes], ignore_index=True)

    # Inject a few rows with a missing referrer
    bad = referrals_df.sample(5, random_state=SEED + 1).index
    referrals_df.loc[bad, "referrer_id"] = None

    return referrals_df, appointments_df, sms_df


def main() -> None:
    rng = random.Random(SEED)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    referrers = make_referrers(rng)
    referrals, appointments, sms = make_referrals(rng, referrers)

    referrers.to_csv(RAW_DIR / "referrers.csv", index=False)
    referrals.to_csv(RAW_DIR / "referrals.csv", index=False)
    appointments.to_csv(RAW_DIR / "appointments.csv", index=False)
    sms.to_csv(RAW_DIR / "sms_messages.csv", index=False)

    print(f"Wrote {len(referrers)} referrers, {len(referrals)} referrals, "
          f"{len(appointments)} appointments, {len(sms)} SMS messages to {RAW_DIR}")


if __name__ == "__main__":
    main()
