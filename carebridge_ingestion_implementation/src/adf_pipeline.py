"""Simple orchestration entry point representing an ADF pipeline."""
from pathlib import Path
import subprocess
import sys

project = Path(__file__).resolve().parent.parent
command = [
    sys.executable, str(project / "src" / "ingestion.py"),
    "--source", "all", "--mode", "incremental"
]
print("Starting CareBridge metadata-driven pipeline...")
result = subprocess.run(command, cwd=project)
print("Pipeline exit code:", result.returncode)
raise SystemExit(result.returncode)
