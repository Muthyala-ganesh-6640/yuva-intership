"""Deterministic synthetic data generator for 14 Guwahati properties.

Produces daily raw files (bookings CSV, room_inventory CSV, guest_stays JSONL)
and paginated API payloads (reviews JSON) with realistic data anomalies:
- Mixed currencies (INR, inr, Rs., USD, usd)
- Duplicate guest profiles (casing, whitespace, +91 phone variations)
- Property-specific renamed room types
- Controlled DQ defects (null keys, in-batch duplicates, orphan refs, out-of-range values)
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from hotel_etl.config import GUWAHATI_PROPERTIES, PROPERTY_ROOM_ALIASES

FIRST_NAMES = [
    "Ananya", "Rohan", "Priya", "Bikash", "Neha", "Siddharth", "Dipankar",
    "Mousumi", "Arjun", "Juhi", "Pranab", "Kaberi", "Arup", "Rituparna",
    "Himanshu", "Trishna", "Kaushik", "Barnali", "Sourav", "Nandita",
]
LAST_NAMES = [
    "Das", "Sharma", "Kalita", "Boruah", "Gogoi", "Sarma", "Barman",
    "Deka", "Hazarika", "Saikia", "Phukan", "Medhi", "Kakati", "Talukdar",
]
CITIES = [
    "Guwahati", "Kolkata", "Bengaluru", "Delhi", "Mumbai",
    "Shillong", "Dibrugarh", "Jorhat", "Silchar", "Hyderabad",
]
CHANNELS = ["DirectWeb", "MobileApp", "MakeMyTrip", "Goibibo", "BookingCom", "Corporate"]
LOYALTY_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
REVIEW_SNIPPETS = [
    "Clean rooms near Brahmaputra riverfront, courteous staff.",
    "Great Assamese breakfast and fast Wi-Fi for remote work.",
    "Convenient location in Guwahati, check-in was smooth.",
    "Average room size, AC worked well during humid weather.",
    "Loved the hospitality and quick room service.",
    "Traffic outside was noisy, but inside was peaceful.",
]


@dataclass
class GeneratedDayStats:
    run_date: str
    bookings_rows: int
    inventory_rows: int
    stays_rows: int
    reviews_rows: int

    @property
    def total_rows(self) -> int:
        return self.bookings_rows + self.inventory_rows + self.stays_rows + self.reviews_rows


def _build_guest_pool(rng: random.Random, pool_size: int = 4000) -> list[dict[str, str]]:
    pool = []
    for idx in range(1, pool_size + 1):
        fn = rng.choice(FIRST_NAMES)
        ln = rng.choice(LAST_NAMES)
        email_base = f"{fn.lower()}.{ln.lower()}{idx}@example.com"
        phone_10 = f"9864{idx:06d}"[-10:]
        pool.append({
            "base_guest_id": f"G-{idx:06d}",
            "fn": fn,
            "ln": ln,
            "email": email_base,
            "phone": phone_10,
            "city": rng.choice(CITIES),
            "tier": rng.choices(LOYALTY_TIERS, weights=[50, 28, 16, 6])[0],
        })
    return pool


def _mutate_guest_profile(rng: random.Random, g: dict[str, str], seq: int) -> tuple[str, str, str, str]:
    """Return (guest_id, name, email, phone) with ~20% duplicate-profile variations."""
    if rng.random() < 0.20:
        alt_id = f"G-ALT-{seq % 90000:05d}-{g['base_guest_id']}"
        name = f"  {g['fn']}  {g['ln']} " if rng.random() < 0.5 else f"{g['fn'].upper()} {g['ln']}"
        email = g["email"].upper() if rng.random() < 0.5 else f" {g['email']} "
        phone = f"+91-{g['phone'][:5]}-{g['phone'][5:]}" if rng.random() < 0.5 else f"0{g['phone']}"
        return alt_id, name, email, phone
    return g["base_guest_id"], f"{g['fn']} {g['ln']}", g["email"], g["phone"]


def generate_day(
    data_dir: Path,
    run_date: date,
    volume_multiplier: int = 1,
    bookings_per_day: int = 5500,
    inventory_per_day: int = 4500,
    stays_per_day: int = 3500,
    reviews_per_day: int = 1500,
    inject_defects: bool = True,
    seed: int = 42,
) -> GeneratedDayStats:
    """Generate one day's raw files + API review store deterministically."""
    day_seed = seed * 10000 + int(run_date.strftime("%Y%m%d")) + volume_multiplier * 17
    rng = random.Random(day_seed)

    raw_dir = data_dir / "raw"
    api_dir = data_dir / "api_store"
    for sub in ("bookings", "room_inventory", "guest_stays"):
        (raw_dir / sub).mkdir(parents=True, exist_ok=True)
    api_dir.mkdir(parents=True, exist_ok=True)

    run_str = run_date.isoformat()
    prop_codes = [p[0] for p in GUWAHATI_PROPERTIES]
    guest_pool = _build_guest_pool(random.Random(seed), pool_size=4000)

    n_bookings = bookings_per_day * volume_multiplier
    n_inventory = inventory_per_day * volume_multiplier
    n_stays = stays_per_day * volume_multiplier
    n_reviews = reviews_per_day * volume_multiplier

    # Track valid booking IDs for coherent stays & reviews
    valid_bookings: list[tuple[str, str, str, str, str, str, int, str]] = []

    # ------------------------------------------------------------------
    # 1. Bookings CSV
    # ------------------------------------------------------------------
    bk_path = raw_dir / "bookings" / f"bookings_{run_str}.csv"
    with bk_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "booking_id", "property_code", "guest_id", "guest_name", "guest_email",
            "guest_phone", "guest_city", "loyalty_tier", "raw_room_type",
            "booking_date", "checkin_date", "checkout_date", "channel",
            "booking_status", "rooms_booked", "rate_amount", "currency",
            "discount_amount", "source_updated_at",
        ])

        for i in range(1, n_bookings + 1):
            prop = prop_codes[i % len(prop_codes)]
            raw_rooms = list(PROPERTY_ROOM_ALIASES[prop].keys())
            raw_rt = raw_rooms[i % len(raw_rooms)]
            g = guest_pool[(i * 7 + rng.randint(0, 50)) % len(guest_pool)]
            guest_id, g_name, g_email, g_phone = _mutate_guest_profile(rng, g, i)

            checkin = run_date + timedelta(days=rng.randint(0, 20))
            nights = rng.randint(1, 5)
            checkout = checkin + timedelta(days=nights)
            rooms_booked = 1 if rng.random() < 0.85 else 2

            # Currency: ~25% USD, ~75% INR (with messy casing/prefix)
            is_usd = rng.random() < 0.25
            if is_usd:
                rate = round(rng.uniform(40.0, 220.0), 2)
                currency = "USD" if rng.random() < 0.8 else "usd"
                discount = round(rate * 0.05, 2) if rng.random() < 0.2 else 0.0
            else:
                rate = round(rng.uniform(2200.0, 14500.0), 2)
                currency = rng.choices(["INR", "inr", "Rs."], weights=[75, 15, 10])[0]
                discount = round(rate * 0.08, 2) if rng.random() < 0.2 else 0.0

            bk_id = f"BK-{run_date.strftime('%Y%m%d')}-{i:07d}"
            upd_ts = datetime(
                run_date.year, run_date.month, run_date.day,
                (i * 3) % 24, (i * 7) % 60, (i * 11) % 60, tzinfo=timezone.utc
            ).isoformat()
            status = rng.choices(["CONFIRMED", "CANCELLED", "CHECKED_IN"], weights=[80, 12, 8])[0]
            channel = rng.choice(CHANNELS)

            # Controlled DQ defects (~0.8% of bookings)
            defect_roll = rng.random() if inject_defects else 1.0
            if defect_roll < 0.0015:
                bk_id_out = ""  # NULL_PRIMARY_KEY
            elif defect_roll < 0.0030:
                prop = "GHW-99"  # ORPHAN_PROPERTY_REF
                bk_id_out = bk_id
            elif defect_roll < 0.0045:
                rate = -450.0  # OUT_OF_RANGE_AMOUNT
                bk_id_out = bk_id
            elif defect_roll < 0.0060:
                checkout = checkin - timedelta(days=1)  # INVALID_DATE_RANGE
                bk_id_out = bk_id
            elif defect_roll < 0.0072:
                currency = "EUR"  # UNKNOWN_CURRENCY
                bk_id_out = bk_id
            elif defect_roll < 0.0085 and valid_bookings:
                # DUPLICATE_IN_BATCH: emit duplicate of an earlier valid booking with older timestamp
                prev = valid_bookings[-1]
                bk_id_out = prev[0]
                upd_ts = datetime(
                    run_date.year, run_date.month, run_date.day, 0, 0, 1, tzinfo=timezone.utc
                ).isoformat()
            else:
                bk_id_out = bk_id
                if len(valid_bookings) < n_stays + 500:
                    valid_bookings.append((
                        bk_id, prop, guest_id, raw_rt,
                        checkin.isoformat(), checkout.isoformat(), nights, currency
                    ))

            writer.writerow([
                bk_id_out, prop, guest_id, g_name, g_email, g_phone, g["city"], g["tier"],
                raw_rt, run_str, checkin.isoformat(), checkout.isoformat(), channel,
                status, rooms_booked, rate, currency, discount, upd_ts,
            ])

    # ------------------------------------------------------------------
    # 2. Room Inventory CSV
    # ------------------------------------------------------------------
    inv_path = raw_dir / "room_inventory" / f"inventory_{run_str}.csv"
    with inv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "property_code", "raw_room_type", "snapshot_date", "total_rooms",
            "available_rooms", "sold_rooms", "blocked_rooms", "adr_amount",
            "currency", "source_updated_at",
        ])
        # Use unique (property_code, raw_room_type, snapshot_date) + optional channel/rate-bucket date
        # For >70 rows/day without key collision, generate forward horizon days:
        # 14 properties * 5 room types = 70 combos/horizon_day -> horizon_days = ceil(n_inventory / 70)
        combos = [(p, rt) for p in prop_codes for rt in PROPERTY_ROOM_ALIASES[p].keys()]
        for i in range(n_inventory):
            prop, raw_rt = combos[i % len(combos)]
            horizon_day = i // len(combos)
            snap_date = (run_date + timedelta(days=horizon_day)).isoformat()
            total_r = 18 + (i % 12)
            sold_r = rng.randint(2, total_r - 2)
            blocked_r = rng.randint(0, 2)
            avail_r = max(0, total_r - sold_r - blocked_r)
            is_usd = (i % 4 == 0)
            adr = round(rng.uniform(45.0, 180.0), 2) if is_usd else round(rng.uniform(2500.0, 11000.0), 2)
            curr = "USD" if is_usd else "INR"
            upd_ts = datetime(
                run_date.year, run_date.month, run_date.day, 1, (i % 59), 0, tzinfo=timezone.utc
            ).isoformat()

            if inject_defects and i in (17, 113):
                sold_r = total_r + 5  # INVENTORY_SOLD_EXCEEDS_TOTAL
            elif inject_defects and i == 251:
                avail_r = -3  # NEGATIVE_INVENTORY

            writer.writerow([
                prop, raw_rt, snap_date, total_r, avail_r, sold_r, blocked_r, adr, curr, upd_ts
            ])

    # ------------------------------------------------------------------
    # 3. Guest Stays JSONL
    # ------------------------------------------------------------------
    stays_path = raw_dir / "guest_stays" / f"stays_{run_str}.jsonl"
    with stays_path.open("w", encoding="utf-8") as f:
        for i in range(1, n_stays + 1):
            bk = valid_bookings[(i - 1) % len(valid_bookings)]
            bk_id, prop, guest_id, raw_rt, ci_str, co_str, nights, curr = bk
            stay_id = f"ST-{run_date.strftime('%Y%m%d')}-{i:07d}"
            room_rev = round(rng.uniform(40.0, 200.0) * nights, 2) if curr.upper() == "USD" else round(rng.uniform(2400.0, 12000.0) * nights, 2)
            incid = round(room_rev * rng.uniform(0.0, 0.25), 2)
            upd_ts = datetime(
                run_date.year, run_date.month, run_date.day,
                (i * 5) % 24, (i * 13) % 60, 0, tzinfo=timezone.utc
            ).isoformat()

            if inject_defects and i == 42:
                bk_id = "BK-ORPHAN-999999"  # ORPHAN_BOOKING_REF
            elif inject_defects and i == 88:
                stay_id = ""  # NULL_PRIMARY_KEY
            elif inject_defects and i == 144:
                room_rev = -100.0  # OUT_OF_RANGE_AMOUNT

            rec = {
                "stay_id": stay_id,
                "booking_id": bk_id,
                "property_code": prop,
                "guest_id": guest_id,
                "raw_room_type": raw_rt,
                "checkin_date": ci_str,
                "checkout_date": co_str,
                "stay_status": rng.choices(["CHECKED_OUT", "IN_HOUSE", "NO_SHOW"], weights=[75, 20, 5])[0],
                "actual_nights": nights,
                "room_revenue": room_rev,
                "incidental_charges": incid,
                "currency": curr,
                "source_updated_at": upd_ts,
            }
            f.write(json.dumps(rec, separators=(",", ":")) + "\n")

    # ------------------------------------------------------------------
    # 4. Reviews API Store (JSON)
    # ------------------------------------------------------------------
    rev_path = api_dir / f"reviews_{run_str}.json"
    reviews: list[dict[str, Any]] = []
    for i in range(1, n_reviews + 1):
        bk = valid_bookings[(i * 2 - 1) % len(valid_bookings)]
        bk_id, prop, guest_id, _, _, _, _, _ = bk
        rev_id = f"RV-{run_date.strftime('%Y%m%d')}-{i:07d}"
        rating = round(rng.uniform(2.5, 5.0), 1)
        upd_ts = datetime(
            run_date.year, run_date.month, run_date.day,
            (i * 7) % 24, (i * 11) % 60, 30, tzinfo=timezone.utc
        ).isoformat()

        if inject_defects and i == 25:
            rating = 6.2  # OUT_OF_RANGE_RATING
        elif inject_defects and i == 55:
            rev_id = ""  # NULL_PRIMARY_KEY
        elif inject_defects and i == 95:
            bk_id = "BK-ORPHAN-REV-404"  # ORPHAN_BOOKING_REF

        reviews.append({
            "review_id": rev_id,
            "booking_id": bk_id,
            "property_code": prop,
            "guest_id": guest_id,
            "review_date": run_str,
            "rating": rating,
            "cleanliness_score": round(min(5.0, max(1.0, rating + rng.uniform(-0.4, 0.4))), 1),
            "service_score": round(min(5.0, max(1.0, rating + rng.uniform(-0.4, 0.4))), 1),
            "value_score": round(min(5.0, max(1.0, rating + rng.uniform(-0.4, 0.4))), 1),
            "review_text": rng.choice(REVIEW_SNIPPETS),
            "source_updated_at": upd_ts,
        })

    rev_path.write_text(json.dumps({"run_date": run_str, "reviews": reviews}, separators=(",", ":")), encoding="utf-8")

    return GeneratedDayStats(
        run_date=run_str,
        bookings_rows=n_bookings,
        inventory_rows=n_inventory,
        stays_rows=n_stays,
        reviews_rows=n_reviews,
    )


def generate_dataset(
    data_dir: Path,
    start_date: date,
    num_days: int = 30,
    volume_multiplier: int = 1,
    bookings_per_day: int = 5500,
    inventory_per_day: int = 4500,
    stays_per_day: int = 3500,
    reviews_per_day: int = 1500,
    inject_defects: bool = True,
    seed: int = 42,
) -> list[GeneratedDayStats]:
    """Generate multi-day raw dataset (default: 30 days * 15k = 450,000 rows)."""
    results = []
    for offset in range(num_days):
        d = start_date + timedelta(days=offset)
        stats = generate_day(
            data_dir=data_dir,
            run_date=d,
            volume_multiplier=volume_multiplier,
            bookings_per_day=bookings_per_day,
            inventory_per_day=inventory_per_day,
            stays_per_day=stays_per_day,
            reviews_per_day=reviews_per_day,
            inject_defects=inject_defects,
            seed=seed,
        )
        results.append(stats)
    return results
