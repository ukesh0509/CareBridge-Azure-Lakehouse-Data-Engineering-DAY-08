"""Late-Arriving Billing Corrections & Revenue Reconciliation (Member 4, Mission D).

Reads `data/raw/billing.csv` (and read-only `data/raw/payments.csv`), detects
late-arriving billing adjustments by `bill_id` business key, quarantines
invalid negative-net / formula-mismatch rows, applies replacement logic
(NEVER adding corrected amount to original amount!), preserves full correction
history, reconciles payments against earliest vs corrected net revenue, and
exports `reports/billing_correction_report.csv`.
"""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

TOLERANCE = Decimal("0.01")


def _parse_ts(val: str) -> datetime:
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d"):
        try:
            return datetime.strptime(val.strip(), fmt)
        except ValueError:
            continue
    raise ValueError(f"Invalid timestamp: {val!r}")


def _classify_recon(net_amt: Decimal, paid_success: Decimal, statuses: set[str]) -> str:
    if net_amt < Decimal("0"):
        return "QUARANTINED_NEG_NET"
    if paid_success == Decimal("0"):
        if "Failed" in statuses:
            return "UNPAID_FAILED"
        if "Pending" in statuses:
            return "UNPAID_PENDING"
        return "UNPAID_NO_PAYMENT"
    diff = paid_success - net_amt
    if abs(diff) <= TOLERANCE:
        return "MATCHED_FULL"
    if diff > TOLERANCE:
        return "OVERPAID"
    return "PARTIALLY_PAID"


def process_billing_corrections(
    billing_rows: list[dict[str, str]],
    payment_rows: list[dict[str, str]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Process billing versions & late corrections without double-counting revenue."""
    pay_by_bill: dict[str, list[dict[str, str]]] = defaultdict(list)
    for p in payment_rows or []:
        pay_by_bill[p["bill_id"].strip()].append(p)

    by_bill_valid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    quarantined: list[dict[str, Any]] = []

    raw_gross_sum = Decimal("0.00")
    raw_net_sum = Decimal("0.00")

    for r in billing_rows:
        bid = r["bill_id"].strip()
        gross = Decimal(r["gross_amount"])
        disc = Decimal(r["discount_amount"])
        net = Decimal(r["net_amount"])
        raw_gross_sum += gross
        raw_net_sum += net

        errors: list[str] = []
        if net < Decimal("0"):
            errors.append("NEGATIVE_NET_AMOUNT")
        if gross < Decimal("0"):
            errors.append("NEGATIVE_GROSS_AMOUNT")
        if disc < Decimal("0") or disc > gross:
            errors.append("INVALID_DISCOUNT")
        if abs((gross - disc) - net) > TOLERANCE:
            errors.append("BILLING_FORMULA_MISMATCH")

        if errors:
            quarantined.append(
                {
                    "bill_id": bid,
                    "visit_id": r["visit_id"].strip(),
                    "bill_date": r["bill_date"].strip(),
                    "original_gross_amount": f"{gross:.2f}",
                    "original_discount_amount": f"{disc:.2f}",
                    "original_net_amount": f"{net:.2f}",
                    "original_bill_status": r["bill_status"].strip(),
                    "original_updated_at": r["updated_at"].strip(),
                    "corrected_discount_amount": "",
                    "corrected_net_amount": "",
                    "corrected_bill_status": "",
                    "corrected_updated_at": "",
                    "adjustment_delta": "0.00",
                    "version_count": 1,
                    "paid_success_amount": "0.00",
                    "recon_status_before": "QUARANTINED_NEG_NET",
                    "recon_status_after": "QUARANTINED_NEG_NET",
                    "shifted_to_overpaid": "N",
                    "correction_status": "QUARANTINED",
                    "notes": "|".join(errors),
                }
            )
            continue

        by_bill_valid[bid].append(
            {
                "bill_id": bid,
                "visit_id": r["visit_id"].strip(),
                "bill_date": r["bill_date"].strip(),
                "gross": gross,
                "disc": disc,
                "net": net,
                "bill_status": r["bill_status"].strip(),
                "updated_at": r["updated_at"].strip(),
                "updated_dt": _parse_ts(r["updated_at"]),
            }
        )

    report_rows: list[dict[str, Any]] = list(quarantined)
    earliest_gross_sum = Decimal("0.00")
    earliest_net_sum = Decimal("0.00")
    latest_gross_sum = Decimal("0.00")
    latest_disc_sum = Decimal("0.00")
    latest_net_sum = Decimal("0.00")
    naive_double_count_sum = Decimal("0.00")
    total_paid_success = Decimal("0.00")
    adjusted_count = 0
    total_delta = Decimal("0.00")
    shifted_to_overpaid = 0
    recon_before: dict[str, int] = defaultdict(int)
    recon_after: dict[str, int] = defaultdict(int)

    for q in quarantined:
        recon_before["QUARANTINED_NEG_NET"] += 1
        recon_after["QUARANTINED_NEG_NET"] += 1

    for bid, versions in sorted(by_bill_valid.items()):
        ordered = sorted(versions, key=lambda x: x["updated_dt"])
        earliest = ordered[0]
        latest = ordered[-1]
        is_adj = len(ordered) > 1

        earliest_gross_sum += earliest["gross"]
        earliest_net_sum += earliest["net"]
        latest_gross_sum += latest["gross"]
        latest_disc_sum += latest["disc"]
        latest_net_sum += latest["net"]
        naive_double_count_sum += sum((v["net"] for v in ordered), Decimal("0.00"))

        delta = latest["net"] - earliest["net"]
        if is_adj:
            adjusted_count += 1
            total_delta += delta

        ps = pay_by_bill.get(bid, [])
        p_statuses = {p["payment_status"].strip() for p in ps}
        paid_s = sum(
            (Decimal(p["payment_amount"]) for p in ps if p["payment_status"].strip() == "Success"),
            Decimal("0.00"),
        )
        total_paid_success += paid_s

        r_bef = _classify_recon(earliest["net"], paid_s, p_statuses)
        r_aft = _classify_recon(latest["net"], paid_s, p_statuses)
        recon_before[r_bef] += 1
        recon_after[r_aft] += 1
        did_shift = r_bef != "OVERPAID" and r_aft == "OVERPAID"
        if did_shift:
            shifted_to_overpaid += 1

        if is_adj:
            report_rows.append(
                {
                    "bill_id": bid,
                    "visit_id": latest["visit_id"],
                    "bill_date": latest["bill_date"],
                    "original_gross_amount": f"{earliest['gross']:.2f}",
                    "original_discount_amount": f"{earliest['disc']:.2f}",
                    "original_net_amount": f"{earliest['net']:.2f}",
                    "original_bill_status": earliest["bill_status"],
                    "original_updated_at": earliest["updated_at"],
                    "corrected_discount_amount": f"{latest['disc']:.2f}",
                    "corrected_net_amount": f"{latest['net']:.2f}",
                    "corrected_bill_status": latest["bill_status"],
                    "corrected_updated_at": latest["updated_at"],
                    "adjustment_delta": f"{delta:.2f}",
                    "version_count": len(ordered),
                    "paid_success_amount": f"{paid_s:.2f}",
                    "recon_status_before": r_bef,
                    "recon_status_after": r_aft,
                    "shifted_to_overpaid": "Y" if did_shift else "N",
                    "correction_status": "CORRECTED_REPLACED",
                    "notes": "Latest corrected net replaced original (no double-counting).",
                }
            )

    report_rows.sort(key=lambda x: (x["correction_status"], x["bill_id"]))
    summary = {
        "raw_billing_rows": len(billing_rows),
        "unique_valid_bills": len(by_bill_valid),
        "quarantined_bills": len(quarantined),
        "adjusted_bills_count": adjusted_count,
        "raw_sum_gross_inflated": f"{raw_gross_sum:.2f}",
        "raw_sum_net_inflated": f"{raw_net_sum:.2f}",
        "naive_valid_double_counted_net": f"{naive_double_count_sum:.2f}",
        "valid_original_gross_total": f"{earliest_gross_sum:.2f}",
        "valid_original_net_total": f"{earliest_net_sum:.2f}",
        "valid_corrected_gross_total": f"{latest_gross_sum:.2f}",
        "valid_corrected_discount_total": f"{latest_disc_sum:.2f}",
        "valid_corrected_net_total": f"{latest_net_sum:.2f}",
        "late_adjustment_net_delta": f"{total_delta:.2f}",
        "double_counting_prevented_amount": f"{(naive_double_count_sum - latest_net_sum):.2f}",
        "total_paid_success_valid_bills": f"{total_paid_success:.2f}",
        "net_uncollected_variance": f"{(latest_net_sum - total_paid_success):.2f}",
        "recon_status_before": dict(sorted(recon_before.items())),
        "recon_status_after": dict(sorted(recon_after.items())),
        "bills_shifted_to_overpaid": shifted_to_overpaid,
        "reconciliation_equation_exact": (latest_gross_sum - latest_disc_sum == latest_net_sum)
        and (earliest_net_sum + total_delta == latest_net_sum),
    }
    return report_rows, summary


def run_billing_corrections(
    billing_csv: str | Path = "data/raw/billing.csv",
    payments_csv: str | Path = "data/raw/payments.csv",
    output_csv: str | Path = "reports/billing_correction_report.csv",
) -> dict[str, Any]:
    """Load raw billing/payments CSVs, reconcile corrections, and write report CSV."""
    with Path(billing_csv).open(newline="", encoding="utf-8") as f:
        billing_rows = list(csv.DictReader(f))
    with Path(payments_csv).open(newline="", encoding="utf-8") as f:
        payment_rows = list(csv.DictReader(f))

    report_rows, summary = process_billing_corrections(billing_rows, payment_rows)
    out = Path(output_csv)
    out.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "bill_id",
        "visit_id",
        "bill_date",
        "original_gross_amount",
        "original_discount_amount",
        "original_net_amount",
        "original_bill_status",
        "original_updated_at",
        "corrected_discount_amount",
        "corrected_net_amount",
        "corrected_bill_status",
        "corrected_updated_at",
        "adjustment_delta",
        "version_count",
        "paid_success_amount",
        "recon_status_before",
        "recon_status_after",
        "shifted_to_overpaid",
        "correction_status",
        "notes",
    ]
    with out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(report_rows)
    return summary


if __name__ == "__main__":
    print(json.dumps(run_billing_corrections(), indent=2))
