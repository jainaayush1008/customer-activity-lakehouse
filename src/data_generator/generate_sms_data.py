"""Deterministic dummy SMS-platform data generator (stdlib only).

Simulates the source data of a CPaaS / SMS provider:

    accounts         CSV    daily full snapshot (plan/status drift over time -> SCD2 demo)
    campaigns        CSV    daily full snapshot
    sms_messages     JSONL  one row per submitted message (~0.2% duplicates injected)
    delivery_events  JSONL  lifecycle events: queued -> sent -> delivered|undelivered|failed
                            (~0.5% duplicate events injected)

Files land in a Hive-style layout that Databricks Auto Loader can ingest:

    <output_dir>/<entity>/dt=YYYY-MM-DD/<file>

Same seed + same dates => byte-identical output, so runs are reproducible.
Usable locally (CLI) and inside a Databricks notebook (see src/notebooks).
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import random
from datetime import date, datetime, timedelta
from pathlib import Path

# --------------------------------------------------------------------------- #
# Reference data
# --------------------------------------------------------------------------- #
COUNTRIES = {
    # code: dial prefix, national digits, carriers (last one is the "problem" carrier), price/segment, weight
    "US": dict(dial="+1", digits=10, carriers=["Verizon", "AT&T", "T-Mobile"], price=0.0079, weight=30),
    "GB": dict(dial="+44", digits=10, carriers=["EE", "Vodafone UK", "O2"], price=0.0420, weight=12),
    "IN": dict(dial="+91", digits=10, carriers=["Jio", "Vi", "Airtel"], price=0.0035, weight=25),
    "CA": dict(dial="+1", digits=10, carriers=["Rogers", "Bell", "Telus"], price=0.0085, weight=6),
    "AU": dict(dial="+61", digits=9, carriers=["Telstra", "Optus"], price=0.0510, weight=4),
    "DE": dict(dial="+49", digits=10, carriers=["Telekom DE", "Vodafone DE", "O2 DE"], price=0.0830, weight=5),
    "BR": dict(dial="+55", digits=11, carriers=["Vivo", "Claro", "TIM"], price=0.0310, weight=5),
    "AE": dict(dial="+971", digits=9, carriers=["Etisalat", "du"], price=0.0390, weight=4),
    "SG": dict(dial="+65", digits=8, carriers=["Singtel", "StarHub"], price=0.0360, weight=3),
    "MX": dict(dial="+52", digits=10, carriers=["Telcel", "AT&T MX"], price=0.0570, weight=6),
}
PLANS = ["starter", "growth", "enterprise"]
PLAN_PRICE_MULTIPLIER = {"starter": 1.2, "growth": 1.0, "enterprise": 0.85}
INDUSTRIES = ["retail", "banking", "healthcare", "logistics", "travel", "education", "telecom", "gaming"]
BRANDS = [
    "Acme Retail", "BlueBank", "CareFirst", "SwiftShip", "SkyTrip", "LearnHub", "ConnectTel", "PixelPlay",
    "FreshMart", "NorthStar Bank", "MediPlus", "RoadRunner Logistics", "Wanderly", "BrightMinds", "TelcoOne",
    "GameForge", "UrbanCart", "TrustPay", "HealthBridge", "ParcelPal", "JetSet", "EduNext", "SignalWave",
    "LevelUp", "DailyBasket", "CoinSafe", "VitalCare", "FleetGo", "Voyager", "SkillSpring",
]
CAMPAIGN_TYPES = ["promotional", "transactional", "otp", "alerts"]
FIRST_NAMES = ["Asha", "Liam", "Mia", "Noah", "Priya", "Omar", "Zoe", "Ravi", "Emma", "Lucas", "Sara", "Ken"]
NON_ASCII_PREFIX = ["नमस्ते ", "مرحبا ", "Olá! ¿Qué tal? ", "Grüße – "]
HOUR_WEIGHTS = [1, 1, 1, 1, 1, 2, 4, 7, 9, 10, 10, 9, 8, 8, 9, 10, 10, 9, 7, 6, 4, 3, 2, 1]
WEEKDAY_FACTOR = [1.0, 1.05, 1.05, 1.0, 0.95, 0.6, 0.5]  # Mon..Sun

ERROR_CODES = {
    "failed": ["F100", "F101"],  # invalid number, blocked by account policy
    "undelivered": ["U200", "U201", "U202", "U203"],  # unreachable, carrier reject, spam filter, handset full
}

# --------------------------------------------------------------------------- #
# SMS encoding rules (mirrored in dbt macros/sms_segments.sql — keep in sync!)
# --------------------------------------------------------------------------- #
def sms_encoding(body: str) -> str:
    """Simplified: pure ASCII -> GSM-7, anything else -> UCS-2."""
    return "GSM-7" if body.isascii() else "UCS-2"


def sms_segments(body: str) -> int:
    n = len(body)
    if body.isascii():
        return 1 if n <= 160 else math.ceil(n / 153)
    return 1 if n <= 70 else math.ceil(n / 67)


# --------------------------------------------------------------------------- #
# Dimensions
# --------------------------------------------------------------------------- #
EPOCH = date(2025, 1, 6)  # a Monday; account drift is computed relative to this


def build_accounts(seed: int, n_accounts: int, first_day: date) -> list[dict]:
    rng = random.Random(f"{seed}-accounts")
    accounts = []
    for i in range(n_accounts):
        brand = BRANDS[i % len(BRANDS)] + ("" if i < len(BRANDS) else f" {i // len(BRANDS) + 1}")
        home = rng.choices(list(COUNTRIES), weights=[c["weight"] for c in COUNTRIES.values()])[0]
        accounts.append(
            dict(
                account_id=f"ACC{i + 1:04d}",
                account_name=brand,
                industry=rng.choice(INDUSTRIES),
                home_country=home,
                created_at=(first_day - timedelta(days=rng.randint(30, 700))).isoformat(),
                base_plan=rng.choices(range(3), weights=[5, 3, 1])[0],
                volume_weight=rng.choice([1, 1, 2, 3, 5, 8]),
            )
        )
    return accounts


def account_state(acc: dict, seed: int, as_of: date) -> tuple[str, str]:
    """(plan, status) of an account on `as_of`; plan upgrades & temporary suspensions drift over time."""
    plan_idx = acc["base_plan"]
    weeks = max((as_of - EPOCH).days // 7, 0)
    for w in range(weeks + 1):
        if plan_idx < 2 and random.Random(f"{seed}-{acc['account_id']}-up-{w}").random() < 0.04:
            plan_idx += 1
    week_no = (as_of - EPOCH).days // 7
    suspended = random.Random(f"{seed}-{acc['account_id']}-susp-{week_no}").random() < 0.03
    return PLANS[plan_idx], "suspended" if suspended else "active"


def build_campaigns(seed: int, accounts: list[dict], first_day: date) -> list[dict]:
    rng = random.Random(f"{seed}-campaigns")
    campaigns = []
    for acc in accounts:
        for j in range(rng.randint(3, 6)):
            ctype = rng.choice(CAMPAIGN_TYPES)
            campaigns.append(
                dict(
                    campaign_id=f"{acc['account_id']}-C{j + 1:02d}",
                    account_id=acc["account_id"],
                    campaign_name=f"{acc['account_name']} {ctype.title()} {j + 1}",
                    campaign_type=ctype,
                    created_at=(first_day - timedelta(days=rng.randint(0, 120))).isoformat(),
                )
            )
    return campaigns


# --------------------------------------------------------------------------- #
# Facts
# --------------------------------------------------------------------------- #
def _body(rng: random.Random, brand: str, mtype: str, country: str) -> str:
    code = f"{rng.randint(0, 999999):06d}"
    short = "".join(rng.choices("abcdefghjkmnpqrstuvwxyz23456789", k=6))
    if mtype == "otp":
        text = f"{code} is your {brand} verification code. It expires in 10 minutes. Do not share it."
    elif mtype == "transactional":
        text = (f"Hi {rng.choice(FIRST_NAMES)}, your order #{rng.randint(10000, 99999)} has shipped. "
                f"Track it at https://x.co/{short}")
    elif mtype == "alerts":
        text = f"{brand} alert: unusual login detected from a new device. If this wasn't you, reset your password."
    else:
        text = f"{brand}: Flash sale! Get {rng.choice([10, 15, 20, 30, 50])}% off this weekend. Shop at https://x.co/{short}"
        if rng.random() < 0.35:  # long promo -> multipart
            text += " Limited stock, offer valid while supplies last. Terms and conditions apply. Reply STOP to opt out."
    if country in ("IN", "AE", "BR", "DE") and rng.random() < 0.15:
        text = rng.choice(NON_ASCII_PREFIX) + text
    return text


def _phone(rng: random.Random, country: str) -> str:
    c = COUNTRIES[country]
    return c["dial"] + "".join(str(rng.randint(0, 9)) for _ in range(c["digits"]))


def generate_day(day: date, accounts: list[dict], campaigns: list[dict], seed: int, messages_per_day: int):
    rng = random.Random(f"{seed}-{day.isoformat()}")
    camps_by_acc: dict[str, list[dict]] = {}
    for c in campaigns:
        camps_by_acc.setdefault(c["account_id"], []).append(c)

    states = {a["account_id"]: account_state(a, seed, day) for a in accounts}
    active = [a for a in accounts if states[a["account_id"]][1] == "active"]
    weights = [a["volume_weight"] for a in active]
    n = int(messages_per_day * WEEKDAY_FACTOR[day.weekday()] * rng.uniform(0.9, 1.1))

    messages, events = [], []
    for i in range(n):
        acc = rng.choices(active, weights=weights)[0]
        plan = states[acc["account_id"]][0]
        camp = rng.choice(camps_by_acc[acc["account_id"]])
        campaign_id, mtype = camp["campaign_id"], camp["campaign_type"]
        if rng.random() < 0.05:  # direct API traffic with no campaign
            campaign_id, mtype = None, "transactional"

        country = acc["home_country"] if rng.random() < 0.7 else rng.choices(
            list(COUNTRIES), weights=[c["weight"] for c in COUNTRIES.values()])[0]
        cinfo = COUNTRIES[country]
        carrier = rng.choice(cinfo["carriers"])
        bad_carrier = carrier == cinfo["carriers"][-1]

        hour = rng.choices(range(24), weights=HOUR_WEIGHTS)[0]
        created = datetime(day.year, day.month, day.day, hour, rng.randint(0, 59), rng.randint(0, 59))
        message_id = f"MSG{day:%Y%m%d}{i:07d}"
        body = _body(rng, acc["account_name"], mtype, country)

        msg = dict(
            message_id=message_id,
            account_id=acc["account_id"],
            campaign_id=campaign_id,
            sender_id=acc["account_name"].replace(" ", "")[:11].upper() if mtype != "otp" else "VERIFY",
            to_number=_phone(rng, country),
            body=body,
            destination_country=country,
            carrier=carrier,
            message_type=mtype,
            segments=sms_segments(body),
            price_per_segment_usd=round(cinfo["price"] * PLAN_PRICE_MULTIPLIER[plan], 5),
            created_at=created.strftime("%Y-%m-%d %H:%M:%S"),
        )
        messages.append(msg)
        if rng.random() < 0.002:
            messages.append(dict(msg))  # duplicate delivery of the same record

        # ---- lifecycle events -------------------------------------------------
        def ev(etype: str, ts: datetime, err: str | None = None):
            row = dict(event_id=f"{message_id}-{etype}", message_id=message_id, event_type=etype,
                       event_ts=ts.strftime("%Y-%m-%d %H:%M:%S"), error_code=err, carrier=carrier)
            events.append(row)
            if rng.random() < 0.005:
                events.append(dict(row))

        ev("queued", created)
        roll = rng.random()
        fail_p, undeliv_p = (0.03, 0.05) if not bad_carrier else (0.04, 0.14)
        if roll < fail_p:
            ev("failed", created + timedelta(seconds=rng.randint(1, 3)), rng.choice(ERROR_CODES["failed"]))
            continue
        sent = created + timedelta(seconds=rng.randint(1, 4))
        ev("sent", sent)
        latency = min(rng.lognormvariate(math.log(5), 0.8), 3600)
        if roll < fail_p + undeliv_p:
            ev("undelivered", sent + timedelta(seconds=30 + int(latency * 4)), rng.choice(ERROR_CODES["undelivered"]))
        else:
            ev("delivered", sent + timedelta(seconds=max(1, int(latency))))
    return messages, events


# --------------------------------------------------------------------------- #
# Writers
# --------------------------------------------------------------------------- #
def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def generate_range(output_dir, start_date: date, days: int = 1, messages_per_day: int = 5000,
                   seed: int = 42, n_accounts: int = 25) -> dict:
    """Generate `days` consecutive daily drops starting at `start_date`. Returns a small summary."""
    out = Path(output_dir)
    accounts = build_accounts(seed, n_accounts, start_date)
    campaigns = build_campaigns(seed, accounts, start_date)
    summary = {"days": days, "messages": 0, "events": 0, "output_dir": str(out)}

    for d in range(days):
        day = start_date + timedelta(days=d)
        dt = f"dt={day.isoformat()}"

        acc_rows = []
        for a in accounts:
            plan, status = account_state(a, seed, day)
            acc_rows.append(dict(account_id=a["account_id"], account_name=a["account_name"],
                                 industry=a["industry"], home_country=a["home_country"], plan=plan,
                                 status=status, created_at=a["created_at"], snapshot_date=day.isoformat()))
        camp_rows = [dict(c, snapshot_date=day.isoformat()) for c in campaigns]
        messages, events = generate_day(day, accounts, campaigns, seed, messages_per_day)

        _write_csv(out / "accounts" / dt / "accounts.csv", acc_rows)
        _write_csv(out / "campaigns" / dt / "campaigns.csv", camp_rows)
        _write_jsonl(out / "sms_messages" / dt / "messages.jsonl", messages)
        _write_jsonl(out / "delivery_events" / dt / "events.jsonl", events)
        summary["messages"] += len(messages)
        summary["events"] += len(events)
    return summary


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--output-dir", required=True, help="local dir or /Volumes/<catalog>/bronze/landing")
    p.add_argument("--start-date", default=date.today().isoformat(), help="YYYY-MM-DD (default: today)")
    p.add_argument("--days", type=int, default=1)
    p.add_argument("--messages-per-day", type=int, default=5000)
    p.add_argument("--accounts", type=int, default=25)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    print(json.dumps(generate_range(a.output_dir, date.fromisoformat(a.start_date), a.days,
                                    a.messages_per_day, a.seed, a.accounts), indent=2))


if __name__ == "__main__":
    main()
