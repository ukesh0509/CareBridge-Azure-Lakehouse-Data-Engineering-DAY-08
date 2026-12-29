import json
import sys
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "src"))
from watermark_manager import WatermarkManager
from ingestion_ledger import IngestionLedger

def test_watermark_commit_and_read(tmp_path):
    wm = WatermarkManager(tmp_path / "watermarks.json")
    assert wm.get("patients") is None
    wm.commit("patients", "2026-12-01T00:00:00Z")
    assert wm.get("patients") == "2026-12-01T00:00:00Z"

def test_ledger_prevents_duplicate_checksum(tmp_path):
    ledger = IngestionLedger(tmp_path / "ledger.json")
    assert not ledger.checksum_processed("patients", "abc123")
    ledger.mark_checksum_processed("patients", "abc123")
    assert ledger.checksum_processed("patients", "abc123")
    ledger.mark_checksum_processed("patients", "abc123")
    data = json.loads((tmp_path / "ledger.json").read_text())
    assert data["processed_checksums"]["patients"].count("abc123") == 1
