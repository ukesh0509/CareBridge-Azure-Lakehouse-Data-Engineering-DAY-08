"""Simple JSON ledger for idempotency and pipeline run auditing."""
import json
import os
from pathlib import Path
from datetime import datetime, timezone

class IngestionLedger:
    def __init__(self, ledger_file):
        self.path = Path(ledger_file)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            self._save({"processed_checksums": {}, "runs": []})

    def _load(self):
        with self.path.open("r", encoding="utf-8") as f:
            return json.load(f)

    def _save(self, data):
        temp = self.path.with_suffix(self.path.suffix + ".tmp")
        with temp.open("w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(temp, self.path)

    def checksum_processed(self, source, checksum):
        return checksum in self._load().get("processed_checksums", {}).get(source, [])

    def mark_checksum_processed(self, source, checksum):
        data = self._load()
        values = data.setdefault("processed_checksums", {}).setdefault(source, [])
        if checksum not in values:
            values.append(checksum)
        self._save(data)

    def add_run(self, record):
        data = self._load()
        data.setdefault("runs", []).append(record)
        self._save(data)

    def run_count(self):
        return len(self._load().get("runs", []))
