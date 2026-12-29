
"""Metadata-driven ingestion runner for CSV and JSON sources."""

import argparse
import csv
import hashlib
import json
import shutil
import sys
import time
import uuid
from datetime import datetime, timezone, date
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parent

if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from watermark_manager import WatermarkManager
from ingestion_ledger import IngestionLedger
from data_validator import validate_records


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def file_sha256(path):
    h = hashlib.sha256()

    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)

    return h.hexdigest()


def read_source(path, fmt):
    if fmt == "csv":
        with path.open("r", newline="", encoding="utf-8-sig") as f:
            return list(csv.DictReader(f))

    if fmt == "json":
        with path.open("r", encoding="utf-8") as f:
            value = json.load(f)

        if isinstance(value, list):
            return value

        if isinstance(value, dict):
            return value.get("records", [value])

        raise ValueError("JSON source must contain an array or object.")

    raise ValueError(f"Unsupported source format: {fmt}")


def parse_watermark(value):
    if value is None or value == "":
        return None

    try:
        return float(value)
    except (TypeError, ValueError):
        return str(value)


def write_records(path, rows, fmt):
    path.parent.mkdir(parents=True, exist_ok=True)

    if fmt == "json":
        with path.open("w", encoding="utf-8") as f:
            json.dump(rows, f, indent=2)

    else:
        fields = list(rows[0].keys()) if rows else []

        with path.open("w", newline="", encoding="utf-8") as f:
            if fields:
                writer = csv.DictWriter(f, fieldnames=fields)
                writer.writeheader()
                writer.writerows(rows)


def write_quarantine(project, source_name, rejected_records, run_id):
    """Write rejected records and their reasons to quarantine."""

    if not rejected_records:
        return None

    quarantine_dir = (
        project
        / "data"
        / "quarantine"
        / f"source={source_name}"
        / f"ingest_date={date.today().isoformat()}"
    )

    quarantine_file = quarantine_dir / f"rejected_{run_id}.json"

    quarantine_dir.mkdir(parents=True, exist_ok=True)

    with quarantine_file.open("w", encoding="utf-8") as f:
        json.dump(rejected_records, f, indent=2)

    return quarantine_file


def load_config(config_path):
    with config_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def run_one(source, config_path, mode="incremental", max_retries=2,
            inject_failure=False):

    project = config_path.resolve().parent.parent

    source_path = (
        config_path.resolve().parent / source["path"]
    ).resolve()

    if not source_path.exists():
        raise FileNotFoundError(f"Source file not found: {source_path}")

    name = source["source_name"]
    fmt = source["format"]

    checksum = file_sha256(source_path)

    state_dir = project / "data" / "state"

    wm = WatermarkManager(state_dir / "watermarks.json")
    ledger = IngestionLedger(state_dir / "ingestion_ledger.json")

    started = utc_now()
    run_id = str(uuid.uuid4())

    attempt = 0
    last_error = None

    # Preserve the original source extract in landing.
    landing = (
        project
        / "data"
        / "landing"
        / f"{name}_{checksum[:12]}{source_path.suffix}"
    )

    landing.parent.mkdir(parents=True, exist_ok=True)

    if not landing.exists():
        shutil.copy2(source_path, landing)

    all_rows = read_source(source_path, fmt)

    previous_wm = wm.get(name)

    # --------------------------------------------------
    # STEP 1: VALIDATE SOURCE RECORDS
    # --------------------------------------------------

    # CDC is excluded from ordinary duplicate-key validation.
    # A business key may legitimately appear in multiple CDC events.
    validation_applied = source.get("load_type") != "cdc"

    if validation_applied:
        valid_rows, rejected_records = validate_records(
            records=all_rows,
            business_key=source["business_key"],
            watermark_column=source.get("watermark_column")
        )
    else:
        valid_rows = all_rows
        rejected_records = []

    rows_validated = len(all_rows) if validation_applied else 0
    rows_rejected = len(rejected_records)

    # --------------------------------------------------
    # STEP 2: SELECT RECORDS FOR INGESTION
    # --------------------------------------------------

    selected = valid_rows

    if mode == "incremental" and source.get("watermark_column"):

        col = source["watermark_column"]

        if previous_wm is not None:
            selected = [
                row for row in valid_rows
                if parse_watermark(row.get(col)) is not None
                and parse_watermark(row.get(col))
                > parse_watermark(previous_wm)
            ]

    elif mode == "incremental" and source.get("load_type") == "full":

        selected = (
            valid_rows
            if not ledger.checksum_processed(name, checksum)
            else []
        )

    elif mode == "full":

        selected = valid_rows

    elif mode not in ("incremental", "full"):

        raise ValueError(
            "Mode must be 'full' or 'incremental'."
        )

    # --------------------------------------------------
    # STEP 3: CALCULATE NEW WATERMARK
    # --------------------------------------------------

    max_wm = previous_wm
    col = source.get("watermark_column")

    if col and selected:

        values = [
            row.get(col)
            for row in selected
            if row.get(col) not in (None, "")
        ]

        if values:
            max_wm = max(
                values,
                key=lambda value: parse_watermark(value)
            )

    # --------------------------------------------------
    # STEP 4: PREPARE OUTPUT LOCATIONS
    # --------------------------------------------------

    output_dir = (
        project
        / "data"
        / "raw"
        / f"source={name}"
        / f"ingest_date={date.today().isoformat()}"
    )

    output_file = (
        output_dir
        / f"batch_{run_id}.{'json' if fmt == 'json' else 'csv'}"
    )

    quarantine_file = None

    # --------------------------------------------------
    # STEP 5: WRITE, COMMIT AND RECORD
    # --------------------------------------------------

    while attempt <= max_retries:

        attempt += 1

        try:
            # Save rejected records separately.
            quarantine_file = write_quarantine(
                project,
                name,
                rejected_records,
                run_id
            )

            # Write accepted records to raw.
            write_records(output_file, selected, fmt)

            # Failure injection for recovery testing.
            if inject_failure:
                raise RuntimeError(
                    "Injected failure after raw write, "
                    "before watermark commit."
                )

            # Advance watermark only after successful writes.
            if col and selected and max_wm is not None:
                wm.commit(name, max_wm)

            ledger.mark_checksum_processed(name, checksum)

            record = {
                "run_id": run_id,
                "source_name": name,
                "source_file": str(source_path.name),
                "checksum": checksum,
                "load_mode": mode,
                "started_at": started,
                "ended_at": utc_now(),
                "status": "SUCCESS",
                "attempts": attempt,
                "rows_read": len(all_rows),
                "rows_validated": rows_validated,
                "rows_rejected": rows_rejected,
                "rows_written": len(selected),
                "previous_watermark": previous_wm,
                "new_watermark": max_wm,
                "output_file": str(output_file.relative_to(project)),
                "quarantine_file": (
                    str(quarantine_file.relative_to(project))
                    if quarantine_file else None
                ),
                "error": None
            }

            ledger.add_run(record)

            return record

        except Exception as exc:

            last_error = str(exc)

            if attempt <= max_retries:
                time.sleep(0.25 * attempt)

            else:

                record = {
                    "run_id": run_id,
                    "source_name": name,
                    "source_file": str(source_path.name),
                    "checksum": checksum,
                    "load_mode": mode,
                    "started_at": started,
                    "ended_at": utc_now(),
                    "status": "FAILED",
                    "attempts": attempt,
                    "rows_read": len(all_rows),
                    "rows_validated": rows_validated,
                    "rows_rejected": rows_rejected,
                    "rows_written": 0,
                    "previous_watermark": previous_wm,
                    "new_watermark": previous_wm,
                    "output_file": None,
                    "quarantine_file": (
                        str(quarantine_file.relative_to(project))
                        if quarantine_file else None
                    ),
                    "error": last_error
                }

                ledger.add_run(record)

                raise RuntimeError(
                    f"{name} failed after {attempt} attempts: "
                    f"{last_error}"
                ) from exc


def main():

    parser = argparse.ArgumentParser(
        description="CareBridge metadata-driven ingestion"
    )

    parser.add_argument(
        "--source",
        default="all",
        help="Source name or all"
    )

    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="incremental"
    )

    parser.add_argument(
        "--config",
        default="config/source_metadata.json"
    )

    parser.add_argument(
        "--fail-after-write",
        action="store_true",
        help="Test recovery after raw write and before watermark commit"
    )

    args = parser.parse_args()

    config_path = (PROJECT / args.config).resolve()

    config = load_config(config_path)

    sources = config["sources"]

    if args.source != "all":

        sources = [
            source for source in sources
            if source["source_name"] == args.source
        ]

        if not sources:
            raise SystemExit(f"Unknown source: {args.source}")

    failures = 0

    for source in sources:

        try:

            record = run_one(
                source,
                config_path,
                args.mode,
                inject_failure=args.fail_after_write
            )

            print(
                f"[{record['status']}] {record['source_name']}: "
                f"{record['rows_written']} rows written; "
                f"{record['rows_rejected']} rejected; "
                f"attempts={record['attempts']}; "
                f"run_id={record['run_id']}"
            )

        except Exception as exc:

            failures += 1

            print(
                f"[FAILED] {source['source_name']}: {exc}"
            )

    print(
        f"\nPipeline finished. "
        f"Sources failed: {failures}/{len(sources)}"
    )

    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
