"""Synthetic healthcare dataset generator for CareBridge Day 08 Lakehouse.

Generates all seven synthetic source datasets under data/raw/ using
deterministic random generation. No real patient information, credentials,
or tokens are ever used.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

SEED = 42

FIRST_NAMES = [
    "Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh", "Ayaan",
    "Krishna", "Ishaan", "Diya", "Ananya", "Saanvi", "Aadhya", "Pari", "Myra",
    "Ira", "Meera", "Riya", "Kavya", "Rohan", "Nikhil", "Priya", "Neha",
    "Vikram", "Siddharth", "Pooja", "Sneha", "Karan", "Rahul",
]

LAST_NAMES = [
    "Sharma", "Verma", "Patel", "Reddy", "Nair", "Iyer", "Gupta", "Mehta",
    "Rao", "Kulkarni", "Joshi", "Desai", "Bhat", "Menon", "Singh", "Kapoor",
    "Malhotra", "Bose", "Das", "Chatterjee",
]

CITIES_REGIONS = [
    ("Bengaluru", "South"),
    ("Hyderabad", "South"),
    ("Chennai", "South"),
    ("Mumbai", "West"),
    ("Pune", "West"),
    ("Ahmedabad", "West"),
    ("Delhi", "North"),
    ("Jaipur", "North"),
    ("Kolkata", "East"),
    ("Bhubaneswar", "East"),
]

SOURCE_SYSTEMS = ["EHR_SQL", "CLINIC_CSV", "PARTNER_API"]
BOOKING_CHANNELS = ["Web", "Mobile App", "Walk-In", "Call Center", "Partner Portal"]
VISIT_TYPES = ["Outpatient", "Follow-Up", "Diagnostic", "Telehealth", "Preventive"]


def _format_dt(dt: datetime, inconsistent: bool = False) -> str:
    if not inconsistent:
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    fmt = random.choice(["%Y/%m/%d %H:%M", "%d-%m-%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S"])
    return dt.strftime(fmt)


def generate_clinics(output_dir: Path) -> list[dict[str, str]]:
    clinics = [
        {"clinic_id": "CLN-001", "clinic_name": "CareBridge Indiranagar", "city": "Bengaluru", "region": "South", "active_flag": "Y"},
        {"clinic_id": "CLN-002", "clinic_name": "CareBridge Whitefield", "city": "Bengaluru", "region": "South", "active_flag": "Y"},
        {"clinic_id": "CLN-003", "clinic_name": "CareBridge Jubilee Hills", "city": "Hyderabad", "region": "South", "active_flag": "Y"},
        {"clinic_id": "CLN-004", "clinic_name": "CareBridge Adyar", "city": "Chennai", "region": "South", "active_flag": "Y"},
        {"clinic_id": "CLN-005", "clinic_name": "CareBridge Bandra", "city": "Mumbai", "region": "West", "active_flag": "Y"},
        {"clinic_id": "CLN-006", "clinic_name": "CareBridge Kothrud", "city": "Pune", "region": "West", "active_flag": "Y"},
        {"clinic_id": "CLN-007", "clinic_name": "CareBridge Navrangpura", "city": "Ahmedabad", "region": "West", "active_flag": "Y"},
        {"clinic_id": "CLN-008", "clinic_name": "CareBridge Saket", "city": "Delhi", "region": "North", "active_flag": "Y"},
        {"clinic_id": "CLN-009", "clinic_name": "CareBridge Malviya Nagar", "city": "Jaipur", "region": "North", "active_flag": "Y"},
        {"clinic_id": "CLN-010", "clinic_name": "CareBridge Salt Lake", "city": "Kolkata", "region": "East", "active_flag": "Y"},
        {"clinic_id": "CLN-011", "clinic_name": "CareBridge Saheed Nagar", "city": "Bhubaneswar", "region": "East", "active_flag": "Y"},
        {"clinic_id": "CLN-012", "clinic_name": "CareBridge Legacy Annex", "city": "Delhi", "region": "North", "active_flag": "N"},
    ]
    path = output_dir / "clinics.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f, fieldnames=["clinic_id", "clinic_name", "city", "region", "active_flag"]
        )
        writer.writeheader()
        writer.writerows(clinics)
    return clinics


def generate_patients(output_dir: Path, count: int = 5000) -> list[dict[str, str]]:
    base_date = datetime(2025, 1, 1)
    rows: list[dict[str, str]] = []
    for i in range(1, count + 1):
        pid = f"PAT-{i:05d}"
        name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
        dob = datetime(1955, 1, 1) + timedelta(days=random.randint(0, 18500))
        city, _ = random.choice(CITIES_REGIONS)
        reg_date = base_date - timedelta(days=random.randint(30, 1000))
        updated_at = reg_date + timedelta(days=random.randint(1, 120), hours=random.randint(0, 23))
        rows.append(
            {
                "patient_id": pid,
                "full_name": name,
                "date_of_birth": dob.strftime("%Y-%m-%d"),
                "city": city,
                "registration_date": reg_date.strftime("%Y-%m-%d"),
                "source_system": random.choice(SOURCE_SYSTEMS),
                "updated_at": updated_at.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    # Add ~2% duplicate/updated patient rows to test deduplication
    dup_count = max(10, count // 50)
    for row in random.sample(rows, dup_count):
        dup = dict(row)
        dup["city"] = random.choice(CITIES_REGIONS)[0]
        dup["source_system"] = "PARTNER_API"
        prev_dt = datetime.strptime(row["updated_at"], "%Y-%m-%d %H:%M:%S")
        dup["updated_at"] = (prev_dt + timedelta(days=5)).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(dup)

    path = output_dir / "patients.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "patient_id",
                "full_name",
                "date_of_birth",
                "city",
                "registration_date",
                "source_system",
                "updated_at",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    return rows[:count]


def generate_appointments(
    output_dir: Path,
    patients: list[dict[str, str]],
    clinics: list[dict[str, str]],
    count: int = 16000,
) -> list[dict[str, str]]:
    start_dt = datetime(2025, 6, 1, 8, 0, 0)
    active_clinics = [c["clinic_id"] for c in clinics if c["active_flag"] == "Y"]
    status_variants = [
        "Completed", "Completed", "Completed", "COMPLETED", "completed",
        "Cancelled", "CANCELLED", "No-Show", "NO_SHOW", "Scheduled",
    ]
    rows: list[dict[str, str]] = []
    for i in range(1, count + 1):
        apt_id = f"APT-{i:06d}"
        patient_id = patients[random.randint(0, len(patients) - 1)]["patient_id"]
        clinic_id = random.choice(active_clinics)
        apt_dt = start_dt + timedelta(
            days=random.randint(0, 360),
            hours=random.randint(0, 10),
            minutes=random.choice([0, 15, 30, 45]),
        )
        status = random.choice(status_variants)
        inconsistent = random.random() < 0.05
        updated_at = apt_dt + timedelta(hours=random.randint(1, 48))
        rows.append(
            {
                "appointment_id": apt_id,
                "patient_id": patient_id,
                "clinic_id": clinic_id,
                "appointment_datetime": _format_dt(apt_dt, inconsistent=inconsistent),
                "appointment_status": status,
                "booking_channel": random.choice(BOOKING_CHANNELS),
                "updated_at": updated_at.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    # Inject duplicate appointment updates (~300)
    for row in random.sample(rows, 300):
        dup = dict(row)
        dup["appointment_status"] = "Completed"
        prev_dt = datetime.strptime(row["updated_at"], "%Y-%m-%d %H:%M:%S")
        dup["updated_at"] = (prev_dt + timedelta(hours=3)).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(dup)

    # Inject a few quality-gate anomalies (unknown clinic / null patient_id)
    for idx in range(10):
        rows[idx * 100]["clinic_id"] = "CLN-999"
    for idx in range(5):
        rows[idx * 150 + 1]["patient_id"] = ""

    path = output_dir / "appointments.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "appointment_id",
                "patient_id",
                "clinic_id",
                "appointment_datetime",
                "appointment_status",
                "booking_channel",
                "updated_at",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    return rows[:count]


def generate_visits(
    output_dir: Path,
    appointments: list[dict[str, str]],
    count: int = 11000,
) -> list[dict[str, str]]:
    eligible = [
        a for a in appointments
        if a["patient_id"] and a["clinic_id"] != "CLN-999"
        and "cancel" not in a["appointment_status"].lower()
    ]
    selected = eligible[:count] if len(eligible) >= count else eligible
    rows: list[dict[str, str]] = []
    for i, apt in enumerate(selected, start=1):
        # Parse standard or variant appointment datetime safely
        raw_dt = apt["appointment_datetime"]
        parsed_dt = None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M", "%d-%m-%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
            try:
                parsed_dt = datetime.strptime(raw_dt, fmt)
                break
            except ValueError:
                continue
        if parsed_dt is None:
            parsed_dt = datetime(2025, 6, 1, 9, 0, 0)
        visit_dt = parsed_dt + timedelta(minutes=random.randint(0, 30))
        rows.append(
            {
                "visit_id": f"VST-{i:06d}",
                "appointment_id": apt["appointment_id"],
                "patient_id": apt["patient_id"],
                "clinic_id": apt["clinic_id"],
                "visit_datetime": visit_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "visit_type": random.choice(VISIT_TYPES),
                "visit_status": random.choices(
                    ["Completed", "In-Progress", "Cancelled"], weights=[0.90, 0.05, 0.05]
                )[0],
            }
        )

    path = output_dir / "visits.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "visit_id",
                "appointment_id",
                "patient_id",
                "clinic_id",
                "visit_datetime",
                "visit_type",
                "visit_status",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    return rows


def generate_billing(
    output_dir: Path,
    visits: list[dict[str, str]],
    count: int = 6000,
) -> list[dict[str, str]]:
    selected = visits[:count]
    rows: list[dict[str, str]] = []
    for i, visit in enumerate(selected, start=1):
        gross = round(random.uniform(350.0, 8500.0), 2)
        discount = round(gross * random.choice([0.0, 0.05, 0.10, 0.15, 0.20]), 2)
        net = round(gross - discount, 2)
        visit_dt = datetime.strptime(visit["visit_datetime"], "%Y-%m-%d %H:%M:%S")
        bill_date = visit_dt.strftime("%Y-%m-%d")
        updated_at = (visit_dt + timedelta(hours=random.randint(2, 72))).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(
            {
                "bill_id": f"BILL-{i:06d}",
                "visit_id": visit["visit_id"],
                "bill_date": bill_date,
                "gross_amount": f"{gross:.2f}",
                "discount_amount": f"{discount:.2f}",
                "net_amount": f"{net:.2f}",
                "bill_status": random.choices(
                    ["Paid", "Pending", "Partially Paid", "Adjusted"],
                    weights=[0.70, 0.15, 0.10, 0.05],
                )[0],
                "updated_at": updated_at,
            }
        )

    # Late billing corrections (~150 records) for Mission D / Financial mismatch drill
    for row in random.sample(rows, 150):
        corrected = dict(row)
        gross = float(row["gross_amount"])
        new_discount = round(gross * 0.25, 2)
        new_net = round(gross - new_discount, 2)
        corrected["discount_amount"] = f"{new_discount:.2f}"
        corrected["net_amount"] = f"{new_net:.2f}"
        corrected["bill_status"] = "Adjusted"
        prev_dt = datetime.strptime(row["updated_at"], "%Y-%m-%d %H:%M:%S")
        corrected["updated_at"] = (prev_dt + timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(corrected)

    # Inject a few invalid negative financial records for Mission E quality gates
    for idx in range(5):
        rows[idx * 250]["net_amount"] = "-100.00"

    path = output_dir / "billing.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "bill_id",
                "visit_id",
                "bill_date",
                "gross_amount",
                "discount_amount",
                "net_amount",
                "bill_status",
                "updated_at",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    return rows[:count]


def generate_payments(
    output_dir: Path,
    bills: list[dict[str, str]],
    count: int = 6000,
) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for i, bill in enumerate(bills[:count], start=1):
        net_val = max(0.0, float(bill["net_amount"]))
        bill_dt = datetime.strptime(bill["bill_date"], "%Y-%m-%d")
        pay_dt = bill_dt + timedelta(days=random.randint(0, 14), hours=random.randint(9, 18))

        roll = random.random()
        if roll < 0.72:
            pay_amt = net_val
            status = "Success"
        elif roll < 0.85:
            pay_amt = round(net_val * 0.5, 2)
            status = "Success"
        elif roll < 0.92:
            pay_amt = 0.0
            status = "Pending"
        elif roll < 0.97:
            pay_amt = net_val
            status = "Failed"
        else:
            pay_amt = round(net_val * 1.1, 2)  # Overpayment scenario
            status = "Success"

        rows.append(
            {
                "payment_id": f"PAY-{i:06d}",
                "bill_id": bill["bill_id"],
                "payment_datetime": pay_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "payment_amount": f"{pay_amt:.2f}",
                "payment_status": status,
                "payment_reference": f"REF-{random.randint(10000000, 99999999)}",
            }
        )

    path = output_dir / "payments.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "payment_id",
                "bill_id",
                "payment_datetime",
                "payment_amount",
                "payment_status",
                "payment_reference",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)
    return rows


def generate_cdc_changes(
    output_dir: Path,
    patients: list[dict[str, str]],
    clinics: list[dict[str, str]],
) -> list[dict[str, object]]:
    events: list[dict[str, object]] = []
    base_ts = datetime(2026, 6, 15, 10, 0, 0)
    seq = 1000

    # Patient INSERTs
    for i in range(1, 21):
        seq += 1
        pid = f"PAT-{5000 + i:05d}"
        events.append(
            {
                "entity": "patients",
                "business_key": pid,
                "operation": "INSERT",
                "source_sequence": seq,
                "event_timestamp": (base_ts + timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {
                    "patient_id": pid,
                    "full_name": f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}",
                    "date_of_birth": "1990-05-14",
                    "city": random.choice(CITIES_REGIONS)[0],
                    "registration_date": "2026-06-15",
                    "source_system": "EHR_SQL",
                },
            }
        )

    # Patient UPDATEs (SCD Type 2 city changes)
    for idx, pat in enumerate(patients[:30], start=1):
        seq += 1
        new_city = random.choice(CITIES_REGIONS)[0]
        events.append(
            {
                "entity": "patients",
                "business_key": pat["patient_id"],
                "operation": "UPDATE",
                "source_sequence": seq,
                "event_timestamp": (base_ts + timedelta(hours=1, minutes=idx)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {
                    "patient_id": pat["patient_id"],
                    "full_name": pat["full_name"],
                    "date_of_birth": pat["date_of_birth"],
                    "city": new_city,
                    "registration_date": pat["registration_date"],
                    "source_system": pat["source_system"],
                },
            }
        )

    # Duplicate CDC delivery event (same source_sequence) for drill 2
    dup_event = dict(events[25])
    events.append(dup_event)

    # Out-of-order stale UPDATE (lower source_sequence arriving later) for drill 3
    stale_event = dict(events[26])
    stale_event["source_sequence"] = int(stale_event["source_sequence"]) - 50
    stale_event["event_timestamp"] = (base_ts + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale_event["payload"] = dict(stale_event["payload"], city="LegacyCity")
    events.append(stale_event)

    # Patient DELETEs (soft-delete / tombstone)
    for idx, pat in enumerate(patients[30:35], start=1):
        seq += 1
        events.append(
            {
                "entity": "patients",
                "business_key": pat["patient_id"],
                "operation": "DELETE",
                "source_sequence": seq,
                "event_timestamp": (base_ts + timedelta(hours=2, minutes=idx)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {
                    "patient_id": pat["patient_id"],
                    "delete_reason": "synthetic_erasure_request",
                },
            }
        )

    # Clinic UPDATEs
    for idx, cln in enumerate(clinics[:3], start=1):
        seq += 1
        events.append(
            {
                "entity": "clinics",
                "business_key": cln["clinic_id"],
                "operation": "UPDATE",
                "source_sequence": seq,
                "event_timestamp": (base_ts + timedelta(hours=4, minutes=idx)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {
                    "clinic_id": cln["clinic_id"],
                    "clinic_name": f"{cln['clinic_name']} Hub",
                    "city": cln["city"],
                    "region": cln["region"],
                    "active_flag": cln["active_flag"],
                },
            }
        )

    path = output_dir / "cdc_changes.json"
    with path.open("w", encoding="utf-8") as f:
        json.dump(events, f, indent=2)
    return events


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate CareBridge synthetic datasets.")
    parser.add_argument("--output-dir", default="data/raw", help="Output directory for raw datasets.")
    parser.add_argument("--patients", type=int, default=5000)
    parser.add_argument("--appointments", type=int, default=16000)
    parser.add_argument("--visits", type=int, default=11000)
    parser.add_argument("--billing", type=int, default=6000)
    parser.add_argument("--payments", type=int, default=6000)
    args = parser.parse_args()

    random.seed(SEED)
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)

    clinics = generate_clinics(out)
    patients = generate_patients(out, count=args.patients)
    appointments = generate_appointments(out, patients, clinics, count=args.appointments)
    visits = generate_visits(out, appointments, count=args.visits)
    bills = generate_billing(out, visits, count=args.billing)
    payments = generate_payments(out, bills, count=args.payments)
    cdc_events = generate_cdc_changes(out, patients, clinics)

    print(
        json.dumps(
            {
                "clinics": len(clinics),
                "patients": len(patients),
                "appointments": len(appointments),
                "visits": len(visits),
                "billing": len(bills),
                "payments": len(payments),
                "cdc_changes": len(cdc_events),
                "output_dir": str(out),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
