"""Reproducible end-to-end execution & verbatim log capture for Member 4 (Mission D)."""

from __future__ import annotations

import pathlib
import re
import subprocess
import sys

import duckdb
from tabulate import tabulate

EV_DIR = pathlib.Path("evidence")


def run_and_save(cmd: list[str], log_name: str) -> str:
    joined = " ".join(cmd)
    print(f"=== RUNNING: {joined} ===")
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    out = f"CMD: {joined}\nEXIT_CODE: {res.returncode}\n\n" + res.stdout
    if res.stderr:
        out += "\n[STDERR]\n" + res.stderr
    (EV_DIR / log_name).write_text(out, encoding="utf-8")
    print(f"  -> exit={res.returncode}, saved evidence/{log_name} ({len(out):,} bytes)")
    if res.returncode != 0:
        print(out)
        sys.exit(res.returncode)
    return res.stdout


def main() -> None:
    EV_DIR.mkdir(parents=True, exist_ok=True)

    run_and_save(["python", "-m", "src.cdc_processor"], "01_cdc_processing.log")
    run_and_save(["python", "-m", "src.billing_corrections"], "04_billing_corrections.log")

    # Delta-equivalent _delta_log evidence
    delta_lines = ["=== DELTA-EQUIVALENT TRANSACTION LOG: dim_patients_scd2 ==="]
    for p in sorted(pathlib.Path("data/lakehouse/curated/gold/delta_patients_scd2/_delta_log").glob("*.json")):
        delta_lines.append(f"--- {p.name} ---\n" + p.read_text(encoding="utf-8").strip())
    delta_lines.append("\n=== DELTA-EQUIVALENT TRANSACTION LOG: dim_clinics_scd2 ===")
    for p in sorted(pathlib.Path("data/lakehouse/curated/gold/delta_clinics_scd2/_delta_log").glob("*.json")):
        delta_lines.append(f"--- {p.name} ---\n" + p.read_text(encoding="utf-8").strip())
    (EV_DIR / "02_replay_ooo_and_delta_merge.log").write_text("\n".join(delta_lines) + "\n", encoding="utf-8")
    print("  -> saved evidence/02_replay_ooo_and_delta_merge.log")

    # Execute all queries in sql/historical_lookup.sql via DuckDB
    db = "data/lakehouse/curated/gold/carebridge_member4_cdc.duckdb"
    sql_text = pathlib.Path("sql/historical_lookup.sql").read_text(encoding="utf-8")
    chunks = re.split(r"(?=^--\s*Q\d+[a-z]?:)", sql_text, flags=re.MULTILINE)
    con = duckdb.connect(db, read_only=True)
    sql_lines = [f"DB: {db}", ""]
    q_count = 0
    for ch in chunks:
        st = ch.strip()
        if not st.startswith("-- Q"):
            continue
        lines = st.splitlines()
        title = lines[0].lstrip("- ").strip()
        body = "\n".join(lines[1:]).strip().rstrip(";")
        rel = con.execute(body)
        cols = [d[0] for d in rel.description]
        rows = rel.fetchall()
        q_count += 1
        sql_lines.append(f"--- {title} ({len(rows)} row(s)) ---")
        sql_lines.append(tabulate(rows, headers=cols, tablefmt="github", floatfmt=".2f"))
        sql_lines.append("")
    con.close()
    (EV_DIR / "03_scd_history_and_sql.log").write_text("\n".join(sql_lines), encoding="utf-8")
    print(f"  -> executed {q_count} SQL queries, saved evidence/03_scd_history_and_sql.log")

    # Real pytest execution (Member 4 CDC + SCD2 + Member 1 regression)
    run_and_save(
        ["python", "-m", "pytest", "tests/test_cdc.py", "tests/test_scd_type2.py", "tests/test_member1.py", "-v"],
        "05_pytest_results.log",
    )


if __name__ == "__main__":
    main()
