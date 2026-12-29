"""ADLS Gen2 Lakehouse Storage Foundation (Local Simulation & Azure Path Spec).

Implements Mission A:
- Hierarchical zones: landing/raw (Bronze), validated/silver (Silver),
  curated/gold (Gold), and quarantine.
- Consistent Hive-style path convention:
  source=<source_name>/ingest_date=YYYY-MM-DD/batch_id=<batch_id>/
- Immutable preservation of original source files with SHA-256 checksums,
  source identity, ingestion timestamp, batch ID, and processing status.
- Partition strategy registry to avoid excessive small partitions.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ZONES: dict[str, str] = {
    "bronze": "landing/raw",
    "silver": "validated/silver",
    "gold": "curated/gold",
    "quarantine": "quarantine",
    "metadata": "_metadata",
}

PARTITION_STRATEGIES: dict[str, dict[str, Any]] = {
    "landing/raw": {
        "partition_columns": ["source", "ingest_date", "batch_id"],
        "rationale": "Isolates immutable daily source drops and enables idempotent batch replays.",
    },
    "validated/silver": {
        "patients": {
            "partition_columns": ["source_system"],
            "rationale": "Low-cardinality source system avoids tiny files on ~5k-50k patient records.",
        },
        "appointments": {
            "partition_columns": ["appointment_month"],
            "rationale": "Monthly partitioning balances query pruning and file size (~1,300+ rows/month).",
        },
        "visits": {
            "partition_columns": ["visit_month"],
            "rationale": "Monthly time-range pruning for clinical throughput analytics.",
        },
        "billing": {
            "partition_columns": ["bill_month"],
            "rationale": "Aligns with monthly financial close and late-adjustment reprocessing.",
        },
        "payments": {
            "partition_columns": ["payment_month"],
            "rationale": "Aligns with billing/payment reconciliation windows.",
        },
        "clinics": {
            "partition_columns": [],
            "rationale": "Small reference dimension (<1,000 rows); unpartitioned single file avoids overhead.",
        },
    },
    "curated/gold": {
        "fact_appointments": {"partition_columns": ["appointment_month"]},
        "fact_billing_reconciliation": {"partition_columns": ["bill_month"]},
        "dim_patients_scd2": {"partition_columns": ["current_flag"]},
        "dim_clinics_scd2": {"partition_columns": []},
    },
}


@dataclass
class IngestionRecord:
    """Metadata record for an ingested raw source file."""

    batch_id: str
    source_name: str
    source_identity: str
    ingest_date: str
    ingestion_timestamp: str
    checksum_sha256: str
    file_size_bytes: int
    landing_path: str
    processing_status: str = "LANDED"


def compute_sha256(file_path: Path) -> str:
    """Compute SHA-256 hex digest of a file in streaming chunks."""
    digest = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


class ADLSGen2Lakehouse:
    """Local ADLS Gen2 hierarchical namespace simulator and path manager."""

    def __init__(self, root_dir: str | Path = "data/lakehouse") -> None:
        self.root_dir = Path(root_dir)
        self.account_name = os.getenv("CAREBRIDGE_ADLS_ACCOUNT", "stcarebridgelakehouse")
        self.container_name = os.getenv("CAREBRIDGE_ADLS_CONTAINER", "lakehouse")

    def initialize_zones(self) -> dict[str, Path]:
        """Create Bronze, Silver, Gold, Quarantine, and Metadata directories."""
        created: dict[str, Path] = {}
        for zone_key, rel_path in ZONES.items():
            zone_path = self.root_dir / rel_path
            zone_path.mkdir(parents=True, exist_ok=True)
            created[zone_key] = zone_path
        manifest = self._manifest_path()
        if not manifest.exists():
            manifest.write_text("[]", encoding="utf-8")
        return created

    def _manifest_path(self) -> Path:
        return self.root_dir / ZONES["metadata"] / "ingestion_manifest.json"

    def build_landing_path(
        self,
        source_name: str,
        filename: str,
        ingest_date: str | None = None,
        batch_id: str | None = None,
    ) -> Path:
        """Build Hive-partitioned landing path: source=.../ingest_date=.../batch_id=.../file."""
        date_str = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        batch = batch_id or f"batch_{uuid.uuid4().hex[:12]}"
        return (
            self.root_dir
            / ZONES["bronze"]
            / f"source={source_name}"
            / f"ingest_date={date_str}"
            / f"batch_id={batch}"
            / filename
        )

    def build_zone_path(self, zone: str, dataset: str, partition_kv: dict[str, str] | None = None) -> Path:
        """Build a path inside silver, gold, or quarantine zones."""
        if zone not in ZONES:
            raise ValueError(f"Unknown zone '{zone}'. Valid zones: {list(ZONES)}")
        base = self.root_dir / ZONES[zone] / dataset
        if partition_kv:
            for k, v in partition_kv.items():
                base = base / f"{k}={v}"
        base.mkdir(parents=True, exist_ok=True)
        return base

    def land_raw_file(
        self,
        source_file: str | Path,
        source_name: str,
        source_identity: str = "local_synthetic_generator",
        ingest_date: str | None = None,
        batch_id: str | None = None,
    ) -> IngestionRecord:
        """Copy an original source file into landing/raw and record checksum metadata."""
        self.initialize_zones()
        src = Path(source_file)
        if not src.exists():
            raise FileNotFoundError(f"Source file not found: {src}")

        date_str = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        batch = batch_id or f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}"
        dest = self.build_landing_path(source_name, src.name, ingest_date=date_str, batch_id=batch)
        dest.parent.mkdir(parents=True, exist_ok=True)

        shutil.copy2(src, dest)
        checksum = compute_sha256(dest)

        record = IngestionRecord(
            batch_id=batch,
            source_name=source_name,
            source_identity=source_identity,
            ingest_date=date_str,
            ingestion_timestamp=datetime.now(timezone.utc).isoformat(),
            checksum_sha256=checksum,
            file_size_bytes=dest.stat().st_size,
            landing_path=str(dest.as_posix()),
            processing_status="LANDED",
        )
        self._append_manifest(record)
        return record

    def _append_manifest(self, record: IngestionRecord) -> None:
        manifest_path = self._manifest_path()
        entries = json.loads(manifest_path.read_text(encoding="utf-8"))
        entries.append(asdict(record))
        manifest_path.write_text(json.dumps(entries, indent=2), encoding="utf-8")

    def list_manifest(self) -> list[dict[str, Any]]:
        """Return all recorded ingestion manifest entries."""
        manifest_path = self._manifest_path()
        if not manifest_path.exists():
            return []
        return json.loads(manifest_path.read_text(encoding="utf-8"))

    def verify_checksum(self, batch_id: str) -> bool:
        """Verify that the landed file for batch_id matches its recorded SHA-256 checksum."""
        for entry in self.list_manifest():
            if entry["batch_id"] == batch_id:
                file_path = Path(entry["landing_path"])
                if not file_path.exists():
                    return False
                return compute_sha256(file_path) == entry["checksum_sha256"]
        raise KeyError(f"Batch ID not found in manifest: {batch_id}")

    def to_abfss_uri(self, local_path: str | Path) -> str:
        """Translate a local lakehouse path to its equivalent Azure ADLS Gen2 abfss:// URI."""
        rel = Path(local_path).resolve().relative_to(self.root_dir.resolve())
        return f"abfss://{self.container_name}@{self.account_name}.dfs.core.windows.net/{rel.as_posix()}"


def bootstrap_raw_lakehouse(
    raw_dir: str | Path = "data/raw",
    lakehouse_dir: str | Path = "data/lakehouse",
) -> list[IngestionRecord]:
    """Initialize ADLS Gen2 zones and land all seven synthetic raw datasets."""
    lakehouse = ADLSGen2Lakehouse(lakehouse_dir)
    lakehouse.initialize_zones()
    raw_path = Path(raw_dir)
    dataset_files = [
        ("patients", "patients.csv", "EHR_SQL_EXPORT"),
        ("appointments", "appointments.csv", "CLINIC_SCHEDULER"),
        ("visits", "visits.csv", "EHR_VISIT_LOG"),
        ("billing", "billing.csv", "REVENUE_CYCLE_SQL"),
        ("payments", "payments.csv", "PAYMENT_GATEWAY"),
        ("clinics", "clinics.csv", "MASTER_FACILITY_REGISTRY"),
        ("cdc_changes", "cdc_changes.json", "CDC_EVENT_STREAM"),
    ]
    records: list[IngestionRecord] = []
    for source_name, filename, identity in dataset_files:
        fpath = raw_path / filename
        if fpath.exists():
            records.append(lakehouse.land_raw_file(fpath, source_name=source_name, source_identity=identity))
    return records


if __name__ == "__main__":
    landed = bootstrap_raw_lakehouse()
    print(f"Landed {len(landed)} raw datasets into data/lakehouse/landing/raw with SHA-256 manifest.")
