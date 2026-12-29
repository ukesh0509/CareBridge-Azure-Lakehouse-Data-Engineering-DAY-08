"""Durable CDC Change Tracker & Replay/Duplicate Detector (Member 4, Mission D).

Tracks every processed, skipped, and rejected CDC event with:
- deterministic event_id
- batch_id
- entity, business_key, operation
- source_sequence, event_timestamp
- previous_values, new_values (JSON serialized)
- processing_status, reason, processed_at
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def compute_event_id(
    entity: str,
    business_key: str,
    operation: str,
    source_sequence: int | None,
    event_timestamp: str | None,
) -> str:
    """Create a deterministic event identifier for deduplication & replay audits."""
    raw = f"{entity}|{business_key}|{operation}|{source_sequence}|{event_timestamp}"
    return "EVT-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12].upper()


@dataclass
class ChangeRecord:
    """Single immutable audit entry for a CDC event evaluation."""

    event_id: str
    batch_id: str
    entity: str
    business_key: str
    operation: str
    source_sequence: int | None
    event_timestamp: str
    previous_values: str
    new_values: str
    processing_status: str
    reason: str
    processed_at: str


class ChangeTracker:
    """Tracks applied/rejected CDC events and prevents duplicate/replayed writes."""

    def __init__(self, ledger_path: str | Path | None = None) -> None:
        self.ledger_path = Path(ledger_path) if ledger_path else None
        self.records: list[ChangeRecord] = []
        self._seen_dedup_keys: set[tuple[str, str, int]] = set()
        self._seen_event_ids: set[str] = set()
        self._high_watermarks: dict[str, int] = {}
        if self.ledger_path and self.ledger_path.exists():
            self._load_existing()

    def _load_existing(self) -> None:
        assert self.ledger_path is not None
        for line in self.ledger_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            rec = ChangeRecord(**item)
            self.records.append(rec)
            self._register_index(rec)

    def _register_index(self, rec: ChangeRecord) -> None:
        # Only track valid-sequence records in dedup/replay sets so malformed records remain auditable
        if rec.processing_status.startswith("APPLIED") or rec.processing_status in {
            "SKIPPED_NO_CHANGE",
            "REJECTED_OUT_OF_ORDER_STALE",
            "SKIPPED_ALREADY_DELETED",
        }:
            self._seen_event_ids.add(rec.event_id)
            if rec.source_sequence is not None:
                self._seen_dedup_keys.add((rec.entity, rec.business_key, rec.source_sequence))
        if rec.processing_status.startswith("APPLIED") and rec.source_sequence is not None:
            prev_wm = self._high_watermarks.get(rec.entity, 0)
            if rec.source_sequence > prev_wm:
                self._high_watermarks[rec.entity] = rec.source_sequence

    def is_duplicate_or_replayed(
        self,
        entity: str,
        business_key: str,
        source_sequence: int | None,
        event_id: str,
    ) -> bool:
        """Return True if this event key or exact event_id was already evaluated."""
        if event_id in self._seen_event_ids:
            return True
        if source_sequence is not None and (entity, business_key, source_sequence) in self._seen_dedup_keys:
            return True
        return False

    def get_high_watermark(self, entity: str) -> int:
        return self._high_watermarks.get(entity, 0)

    def get_all_watermarks(self) -> dict[str, int]:
        return dict(sorted(self._high_watermarks.items()))

    def record(
        self,
        *,
        event_id: str,
        batch_id: str,
        entity: str,
        business_key: str,
        operation: str,
        source_sequence: int | None,
        event_timestamp: str,
        previous_values: dict[str, Any] | None,
        new_values: dict[str, Any] | None,
        processing_status: str,
        reason: str,
    ) -> ChangeRecord:
        """Append a ChangeRecord to memory and durable JSONL ledger (if configured)."""
        rec = ChangeRecord(
            event_id=event_id,
            batch_id=batch_id,
            entity=entity,
            business_key=business_key,
            operation=operation,
            source_sequence=source_sequence,
            event_timestamp=event_timestamp,
            previous_values=json.dumps(previous_values or {}, sort_keys=True),
            new_values=json.dumps(new_values or {}, sort_keys=True),
            processing_status=processing_status,
            reason=reason,
            processed_at=datetime.now(timezone.utc).isoformat(),
        )
        self.records.append(rec)
        self._register_index(rec)

        if self.ledger_path is not None:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
            with self.ledger_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(asdict(rec)) + "\n")
        return rec

    def export_csv(self, output_path: str | Path) -> Path:
        """Export full execution audit trail as CSV."""
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        fieldnames = [
            "event_id",
            "batch_id",
            "entity",
            "business_key",
            "operation",
            "source_sequence",
            "event_timestamp",
            "previous_values",
            "new_values",
            "processing_status",
            "reason",
            "processed_at",
        ]
        with out.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for rec in self.records:
                writer.writerow(asdict(rec))
        return out

    def summarize_statuses(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for rec in self.records:
            counts[rec.processing_status] = counts.get(rec.processing_status, 0) + 1
        return dict(sorted(counts.items()))
