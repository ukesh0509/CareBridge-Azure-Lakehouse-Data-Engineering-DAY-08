"""Local Transactional Delta-Equivalent MERGE Engine (Member 4, Mission D).

LIMITATION DISCLOSURE:
`delta-spark` / Azure Databricks Delta Runtime is not installed in this local
Windows Python environment. This module provides a reproducible local equivalent
using:
1. Immutable versioned Parquet snapshots (`versions/v000000.parquet`, ...).
2. Append-only JSON transaction log (`_delta_log/000000.json`, ...).
3. Deterministic `merge_events()` supporting INSERT, UPDATE, soft-delete DELETE,
   duplicate suppression, idempotent replay, and source_sequence ordering.
4. Hive-partitioned Gold Parquet publication & DuckDB time-travel queries.

Target production Azure Databricks Delta Lake SQL is documented in
`sql/delta_merge_reference.sql`.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.change_tracker import ChangeTracker, compute_event_id
from src.scd_type2 import SCDType2Dimension, normalize_timestamp


def _stable_arrow_table(rows: list[dict[str, Any]], base_schema: pa.Schema | None = None) -> pa.Table:
    """Convert row dicts to PyArrow Table, coercing all-null columns to nullable string."""
    table = pa.Table.from_pylist(rows)
    if base_schema is not None:
        return table.cast(base_schema, safe=False)
    fields = [
        pa.field(f.name, pa.string(), nullable=True) if pa.types.is_null(f.type) else f
        for f in table.schema
    ]
    target = pa.schema(fields)
    if target != table.schema:
        table = table.cast(target, safe=False)
    return table


def write_hive_parquet(rows: list[dict[str, Any]], out_dir: Path, partition_col: str | None = None) -> list[str]:
    """Write rows with a single global schema across all Hive partitions."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for existing in sorted(out_dir.rglob("*.parquet")):
        existing.unlink()
    if not rows:
        return []
    if partition_col is None:
        p = out_dir / "part-00000.parquet"
        pq.write_table(_stable_arrow_table(rows), p)
        return [p.as_posix()]

    global_schema = _stable_arrow_table(rows).schema
    buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        buckets[str(r.get(partition_col, "UNKNOWN"))].append(r)

    written: list[str] = []
    for pval, grp in sorted(buckets.items()):
        p = out_dir / f"{partition_col}={pval}" / "part-00000.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(_stable_arrow_table(grp, base_schema=global_schema), p)
        written.append(p.as_posix())
    return written


class DeltaMergeTable:
    """Versioned Parquet table with `_delta_log` transaction journal & deterministic SCD2 MERGE."""

    def __init__(self, table_dir: str | Path, partition_col: str | None = None) -> None:
        self.table_dir = Path(table_dir)
        self.partition_col = partition_col
        self.log_dir = self.table_dir / "_delta_log"
        self.versions_dir = self.table_dir / "versions"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.versions_dir.mkdir(parents=True, exist_ok=True)

    def latest_version(self) -> int | None:
        logs = sorted(self.log_dir.glob("*.json"))
        return int(logs[-1].stem) if logs else None

    def commit_snapshot(
        self,
        rows: list[dict[str, Any]],
        operation: str,
        metrics: dict[str, Any],
        batch_id: str,
    ) -> int:
        """Write an immutable version snapshot, refresh active Parquet view, and append `_delta_log` entry."""
        prev_v = self.latest_version()
        next_v = 0 if prev_v is None else prev_v + 1

        snapshot_path = self.versions_dir / f"v{next_v:06d}.parquet"
        if rows:
            pq.write_table(_stable_arrow_table(rows), snapshot_path)
            write_hive_parquet(rows, self.table_dir / "current", partition_col=self.partition_col)

        entry = {
            "version": next_v,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "batch_id": batch_id,
            "operation": operation,
            "snapshot_file": snapshot_path.as_posix(),
            "total_rows": len(rows),
            "metrics": metrics,
        }
        (self.log_dir / f"{next_v:06d}.json").write_text(json.dumps(entry, indent=2), encoding="utf-8")
        return next_v

    def read_version(self, version: int) -> list[dict[str, Any]]:
        """Time-travel read returning exact row list committed at `version`."""
        snapshot_path = self.versions_dir / f"v{version:06d}.parquet"
        if not snapshot_path.exists():
            raise FileNotFoundError(f"Delta version {version} not found at {snapshot_path}")
        return pq.read_table(snapshot_path).to_pylist()

    def read_log(self) -> list[dict[str, Any]]:
        return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(self.log_dir.glob("*.json"))]

    def merge_events(
        self,
        *,
        dim: SCDType2Dimension,
        events: list[dict[str, Any]],
        tracker: ChangeTracker,
        batch_id: str,
    ) -> dict[str, Any]:
        """Deterministically merge validated CDC events into `dim` and commit a Delta version.

        Events are ordered by `(event_timestamp, -source_sequence)` to simulate real
        arrival order and prove stale out-of-order protection.
        """
        counts: dict[str, int] = defaultdict(int)
        ordered = sorted(
            events,
            key=lambda e: (normalize_timestamp(e.get("event_timestamp")) or "", -int(e.get("source_sequence") or 0)),
        )
        for ev in ordered:
            entity = str(ev.get("entity", "")).strip()
            bk = str(ev.get("business_key", "")).strip()
            op = str(ev.get("operation", "")).strip().upper()
            seq = int(ev["source_sequence"]) if ev.get("source_sequence") is not None else None
            ts_raw = ev.get("event_timestamp")
            ts_norm = normalize_timestamp(ts_raw)
            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            event_id = compute_event_id(entity, bk, op, seq, str(ts_raw or ""))

            # Replay / duplicate guard
            if tracker.is_duplicate_or_replayed(entity, bk, seq, event_id):
                status = "SKIPPED_DUPLICATE_EVENT"
                reason = f"Event ({entity}, {bk}, seq={seq}) already recorded in ChangeTracker."
                prev_vals, new_vals = None, None
            elif ts_norm is None:
                status = "REJECTED_INVALID_TIMESTAMP"
                reason = f"Missing or invalid event_timestamp: {ts_raw!r}"
                prev_vals, new_vals = None, None
            else:
                status, prev_vals, new_vals, reason = dim.apply_event(
                    business_key=bk,
                    operation=op,
                    payload=payload,
                    event_timestamp=ts_norm,
                    source_sequence=seq,
                    event_id=event_id,
                    change_source=f"DELTA_MERGE_{op}",
                )

            tracker.record(
                event_id=event_id,
                batch_id=batch_id,
                entity=entity,
                business_key=bk,
                operation=op,
                source_sequence=seq,
                event_timestamp=ts_norm or str(ts_raw or ""),
                previous_values=prev_vals,
                new_values=new_vals,
                processing_status=status,
                reason=reason,
            )
            counts[status] += 1

        invariants = dim.validate_invariants()
        version = self.commit_snapshot(
            rows=dim.rows,
            operation="MERGE_SCD2",
            metrics={"event_counts": dict(sorted(counts.items())), "invariants_valid": invariants["all_valid"]},
            batch_id=batch_id,
        )
        return {
            "delta_version": version,
            "batch_id": batch_id,
            "event_counts": dict(sorted(counts.items())),
            "invariants": invariants,
        }
