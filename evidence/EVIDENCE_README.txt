CareBridge Member 4 (Mission D) — Execution Evidence Directory
==============================================================

Phase 12 Screenshot Limitation Disclosure:
-----------------------------------------
In this automated development environment, shell commands execute inside a
headless Windows PowerShell session without an attached interactive Win32
desktop console window. True OS-level screenshots of a visible terminal
window cannot be captured here.

Per instructions ("Do not generate AI-created terminal screenshots... If
screenshot capture is unavailable, save actual logs and report the
limitation"), NO synthetic or rendered terminal PNG images are generated.

Instead, every file in this directory is the exact, unmodified, verbatim
UTF-8 stdout/stderr captured directly from subprocess execution of the
real scripts, DuckDB SQL queries, and pytest test suite:

  01_cdc_processing.log              python -m src.cdc_processor
  02_replay_ooo_and_delta_merge.log  _delta_log/000000..000002.json dumps
  03_scd_history_and_sql.log         sql/historical_lookup.sql via DuckDB
  04_billing_corrections.log         python -m src.billing_corrections
  05_pytest_results.log              python -m pytest tests/test_cdc.py tests/test_scd_type2.py tests/test_member1.py -v
  06_git_verification.log            git branch, status, log, and diff checks

To capture OS screenshots locally on Windows:
  1. Open Windows Terminal / PowerShell in the repo root.
  2. Run each command listed above and capture with Win+Shift+S.
