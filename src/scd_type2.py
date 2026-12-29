"""Slowly Changing Dimension Type 2 Engine (Member 4, Mission D).

Maintains full historical versions for CareBridge dimensions (patients, clinics)
with explicit effective_from, effective_to, and current_flag columns, plus
attribute-hash no-op detection, source_sequence monotonicity protection,
soft-delete tombstones, invariant validation, and point-in-time AS-OF lookups.
"""

from __future__ import annotations

import csv
import hashlib
from datetime import datetime
from pathlib import Path
from typing import Any

OPEN_EFFECTIVE_TO = "9999-12-31 23:59:59"


def normalize_timestamp(raw: str | None) -> str | None:
    """Parse supported timestamp strings to canonical 'YYYY-MM-DD HH:MM:SS'."""
    if raw is None or not str(raw).strip():
        return None
    val = str(raw).strip()
    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%d-%m-%Y %H:%M:%S",
        "%Y-%m-%d",
    ):
        try:
            dt = datetime.strptime(val, fmt)
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    return None


def compute_attr_hash(record: dict[str, Any], tracked_fields: list[str], is_deleted: int = 0) -> str:
    """Compute SHA-256 prefix over tracked SCD Type 2 business attributes."""
    parts = ["" if record.get(col) is None else str(record.get(col)) for col in tracked_fields]
    parts.append(str(is_deleted))
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:16]


class SCDType2Dimension:
    """In-memory + exportable SCD Type 2 dimension manager."""

    def __init__(
        self,
        entity_name: str,
        key_column: str,
        sk_column: str,
        sk_prefix: str,
        tracked_fields: list[str],
        all_attr_fields: list[str],
        initial_rows: list[dict[str, Any]] | None = None,
    ) -> None:
        self.entity_name = entity_name
        self.key_column = key_column
        self.sk_column = sk_column
        self.sk_prefix = sk_prefix
        self.tracked_fields = list(tracked_fields)
        self.all_attr_fields = list(all_attr_fields)
        self.rows: list[dict[str, Any]] = []
        self._current_idx: dict[str, int] = {}

        if initial_rows:
            for r in initial_rows:
                rec = dict(r)
                self.rows.append(rec)
                if rec.get("current_flag") == "Y":
                    self._current_idx[str(rec[self.key_column])] = len(self.rows) - 1

    def get_current(self, business_key: str) -> dict[str, Any] | None:
        idx = self._current_idx.get(business_key)
        return dict(self.rows[idx]) if idx is not None else None

    def get_all_current(self, include_deleted: bool = False) -> list[dict[str, Any]]:
        out = [dict(r) for r in self.rows if r["current_flag"] == "Y"]
        if include_deleted:
            return out
        return [r for r in out if r["is_deleted"] == 0]

    def get_history(self, business_key: str) -> list[dict[str, Any]]:
        return sorted(
            [dict(r) for r in self.rows if r[self.key_column] == business_key],
            key=lambda x: x["version_num"],
        )

    def lookup_as_of(self, business_key: str, as_of_timestamp: str) -> dict[str, Any] | None:
        """Retrieve the dimension record valid at `as_of_timestamp` using [effective_from, effective_to)."""
        target = normalize_timestamp(as_of_timestamp)
        if target is None:
            raise ValueError(f"Invalid as_of_timestamp: {as_of_timestamp!r}")
        for r in self.rows:
            if r[self.key_column] == business_key and r["effective_from"] <= target < r["effective_to"]:
                return dict(r)
        return None

    def apply_event(
        self,
        *,
        business_key: str,
        operation: str,
        payload: dict[str, Any],
        event_timestamp: str,
        source_sequence: int | None,
        event_id: str,
        change_source: str | None = None,
    ) -> tuple[str, dict[str, Any] | None, dict[str, Any] | None, str]:
        """Apply INSERT, UPDATE, or DELETE (soft-delete tombstone).

        Returns (status, previous_snapshot, new_snapshot, reason).
        """
        eff_ts = normalize_timestamp(event_timestamp)
        if eff_ts is None:
            return ("REJECTED_INVALID_TIMESTAMP", None, None, f"Invalid event_timestamp: {event_timestamp!r}")

        op = operation.strip().upper()
        if op not in {"INSERT", "UPDATE", "DELETE"}:
            return ("REJECTED_INVALID_OPERATION", None, None, f"Unsupported operation: {operation!r}")

        cur_idx = self._current_idx.get(business_key)
        seq_val = int(source_sequence) if source_sequence is not None else 0
        src_label = change_source or f"CDC_{op}"

        if cur_idx is None:
            if op == "DELETE":
                return ("SKIPPED_DELETE_MISSING_KEY", None, None, f"Key {business_key} not found for DELETE.")
            attrs = {k: payload.get(k) for k in self.all_attr_fields}
            attrs[self.key_column] = business_key
            new_row = {
                self.sk_column: f"{self.sk_prefix}-{len(self.rows) + 1:06d}",
                self.key_column: business_key,
                **{k: attrs.get(k) for k in self.all_attr_fields},
                "version_num": 1,
                "effective_from": eff_ts,
                "effective_to": OPEN_EFFECTIVE_TO,
                "current_flag": "Y",
                "is_deleted": 0,
                "delete_reason": None,
                "attr_hash": compute_attr_hash(attrs, self.tracked_fields, is_deleted=0),
                "last_source_sequence": seq_val,
                "last_event_id": event_id,
                "last_change_event": src_label,
            }
            self.rows.append(new_row)
            self._current_idx[business_key] = len(self.rows) - 1
            return ("APPLIED_INSERT", None, dict(new_row), "Inserted initial SCD2 version 1.")

        cur = self.rows[cur_idx]
        prev_snapshot = {k: cur.get(k) for k in self.all_attr_fields + ["version_num", "effective_from", "effective_to", "current_flag", "is_deleted", "last_source_sequence"]}

        # Out-of-order stale sequence guard
        if seq_val > 0 and cur["last_source_sequence"] > 0 and seq_val <= cur["last_source_sequence"]:
            return (
                "REJECTED_OUT_OF_ORDER_STALE",
                prev_snapshot,
                None,
                f"Rejected stale source_sequence={seq_val} <= current last_source_sequence={cur['last_source_sequence']}.",
            )

        if op == "DELETE":
            if cur["is_deleted"] == 1:
                return ("SKIPPED_ALREADY_DELETED", prev_snapshot, None, f"Key {business_key} is already soft-deleted.")
            delete_reason = str(payload.get("delete_reason", "unspecified"))
            cur["effective_to"] = eff_ts
            cur["current_flag"] = "N"
            merged = {k: cur.get(k) for k in self.all_attr_fields}
            tombstone = {
                self.sk_column: f"{self.sk_prefix}-{len(self.rows) + 1:06d}",
                self.key_column: business_key,
                **merged,
                "version_num": cur["version_num"] + 1,
                "effective_from": eff_ts,
                "effective_to": OPEN_EFFECTIVE_TO,
                "current_flag": "Y",
                "is_deleted": 1,
                "delete_reason": delete_reason,
                "attr_hash": compute_attr_hash(merged, self.tracked_fields, is_deleted=1),
                "last_source_sequence": seq_val if seq_val > 0 else cur["last_source_sequence"],
                "last_event_id": event_id,
                "last_change_event": src_label,
            }
            self.rows.append(tombstone)
            self._current_idx[business_key] = len(self.rows) - 1
            return (
                "APPLIED_SOFT_DELETE",
                prev_snapshot,
                dict(tombstone),
                f"Closed v{cur['version_num']} and inserted soft-delete tombstone v{tombstone['version_num']} (reason={delete_reason}).",
            )

        # INSERT or UPDATE on existing key -> compare tracked attribute hash
        merged = {k: (payload[k] if k in payload and payload[k] is not None else cur.get(k)) for k in self.all_attr_fields}
        new_hash = compute_attr_hash(merged, self.tracked_fields, is_deleted=0)
        if cur["attr_hash"] == new_hash and cur["is_deleted"] == 0:
            return (
                "SKIPPED_NO_CHANGE",
                prev_snapshot,
                None,
                "Tracked attributes unchanged; skipped spurious SCD2 version.",
            )

        # Close previous version & append new current version
        cur["effective_to"] = eff_ts
        cur["current_flag"] = "N"
        new_row = {
            self.sk_column: f"{self.sk_prefix}-{len(self.rows) + 1:06d}",
            self.key_column: business_key,
            **merged,
            "version_num": cur["version_num"] + 1,
            "effective_from": eff_ts,
            "effective_to": OPEN_EFFECTIVE_TO,
            "current_flag": "Y",
            "is_deleted": 0,
            "delete_reason": None,
            "attr_hash": new_hash,
            "last_source_sequence": seq_val if seq_val > 0 else cur["last_source_sequence"],
            "last_event_id": event_id,
            "last_change_event": src_label,
        }
        self.rows.append(new_row)
        self._current_idx[business_key] = len(self.rows) - 1
        return (
            "APPLIED_UPDATE",
            prev_snapshot,
            dict(new_row),
            f"Closed v{cur['version_num']} and inserted v{new_row['version_num']} ({src_label}).",
        )

    def validate_invariants(self) -> dict[str, Any]:
        """Verify core SCD Type 2 invariants and return detailed diagnostic counts."""
        by_key: dict[str, list[dict[str, Any]]] = {}
        for r in self.rows:
            by_key.setdefault(str(r[self.key_column]), []).append(r)

        duplicate_current_keys = [k for k, rs in by_key.items() if sum(1 for r in rs if r["current_flag"] == "Y") != 1]
        invalid_ranges = [
            r[self.sk_column] for r in self.rows if str(r["effective_from"]) >= str(r["effective_to"])
        ]
        overlaps: list[tuple[str, int, int]] = []
        gaps: list[tuple[str, int, int]] = []
        for k, rs in by_key.items():
            ordered = sorted(rs, key=lambda x: x["version_num"])
            for a, b in zip(ordered, ordered[1:]):
                if a["effective_to"] > b["effective_from"]:
                    overlaps.append((k, a["version_num"], b["version_num"]))
                elif a["effective_to"] < b["effective_from"]:
                    gaps.append((k, a["version_num"], b["version_num"]))

        return {
            "entity": self.entity_name,
            "total_versions": len(self.rows),
            "distinct_keys": len(by_key),
            "current_all": sum(1 for r in self.rows if r["current_flag"] == "Y"),
            "current_active": sum(1 for r in self.rows if r["current_flag"] == "Y" and r["is_deleted"] == 0),
            "current_deleted": sum(1 for r in self.rows if r["current_flag"] == "Y" and r["is_deleted"] == 1),
            "closed_historical": sum(1 for r in self.rows if r["current_flag"] == "N"),
            "duplicate_current_keys": duplicate_current_keys,
            "invalid_effective_ranges": invalid_ranges,
            "overlapping_windows": overlaps,
            "gap_windows": gaps,
            "all_valid": (
                not duplicate_current_keys and not invalid_ranges and not overlaps and not gaps
            ),
        }


def load_patient_baseline_from_csv(csv_path: str | Path) -> SCDType2Dimension:
    """Seed dim_patients_scd2 chronologically from raw patients.csv (preserving v1->v2 city updates)."""
    with Path(csv_path).open(newline="", encoding="utf-8") as f:
        raw_rows = list(csv.DictReader(f))

    dim = SCDType2Dimension(
        entity_name="patients",
        key_column="patient_id",
        sk_column="patient_sk",
        sk_prefix="PAT_SK",
        tracked_fields=["full_name", "date_of_birth", "city"],
        all_attr_fields=["full_name", "date_of_birth", "city", "registration_date", "source_system"],
    )
    raw_rows.sort(key=lambda r: (normalize_timestamp(r["updated_at"]) or "", r["patient_id"], r["source_system"]))
    seen_keys: set[str] = set()
    for r in raw_rows:
        pid = r["patient_id"]
        is_first = pid not in seen_keys
        seen_keys.add(pid)
        eff_ts = f"{r['registration_date']} 00:00:00" if is_first else r["updated_at"]
        dim.apply_event(
            business_key=pid,
            operation="INSERT" if is_first else "UPDATE",
            payload=r,
            event_timestamp=eff_ts,
            source_sequence=None,
            event_id=f"SEED-{pid}-{'1' if is_first else '2'}",
            change_source="RAW_BASELINE" if is_first else "RAW_UPDATE_PARTNER_API",
        )
    return dim


def load_clinic_baseline_from_csv(csv_path: str | Path) -> SCDType2Dimension:
    """Seed dim_clinics_scd2 from raw clinics.csv (retaining inactive CLN-012)."""
    with Path(csv_path).open(newline="", encoding="utf-8") as f:
        raw_rows = list(csv.DictReader(f))

    dim = SCDType2Dimension(
        entity_name="clinics",
        key_column="clinic_id",
        sk_column="clinic_sk",
        sk_prefix="CLN_SK",
        tracked_fields=["clinic_name", "city", "region", "active_flag"],
        all_attr_fields=["clinic_name", "city", "region", "active_flag"],
    )
    for r in sorted(raw_rows, key=lambda x: x["clinic_id"]):
        dim.apply_event(
            business_key=r["clinic_id"],
            operation="INSERT",
            payload=r,
            event_timestamp="2022-01-01 00:00:00",
            source_sequence=None,
            event_id=f"SEED-{r['clinic_id']}-1",
            change_source="RAW_BASELINE",
        )
    return dim


def export_scd_history_csv(
    dimensions: list[SCDType2Dimension],
    output_path: str | Path,
    mask_pii_fn=None,
) -> Path:
    """Export unified SCD Type 2 history across dimensions to CSV (masking PII when supplied)."""
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "entity",
        "surrogate_key",
        "business_key",
        "display_name_or_masked",
        "dob_or_region",
        "city",
        "active_flag",
        "source_system",
        "version_num",
        "effective_from",
        "effective_to",
        "current_flag",
        "is_deleted",
        "delete_reason",
        "last_source_sequence",
        "last_event_id",
        "last_change_event",
    ]
    with out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for dim in dimensions:
            for r in dim.rows:
                rec = mask_pii_fn(r) if (mask_pii_fn and dim.entity_name == "patients") else r
                writer.writerow(
                    {
                        "entity": dim.entity_name,
                        "surrogate_key": rec[dim.sk_column],
                        "business_key": rec[dim.key_column],
                        "display_name_or_masked": rec.get("full_name") or rec.get("clinic_name"),
                        "dob_or_region": rec.get("date_of_birth") or rec.get("region"),
                        "city": rec.get("city"),
                        "active_flag": rec.get("active_flag", "N" if rec.get("is_deleted") else "Y"),
                        "source_system": rec.get("source_system", "MASTER_FACILITY_REGISTRY"),
                        "version_num": rec["version_num"],
                        "effective_from": rec["effective_from"],
                        "effective_to": rec["effective_to"],
                        "current_flag": rec["current_flag"],
                        "is_deleted": rec["is_deleted"],
                        "delete_reason": rec.get("delete_reason") or "",
                        "last_source_sequence": rec["last_source_sequence"],
                        "last_event_id": rec["last_event_id"],
                        "last_change_event": rec["last_change_event"],
                    }
                )
    return out
