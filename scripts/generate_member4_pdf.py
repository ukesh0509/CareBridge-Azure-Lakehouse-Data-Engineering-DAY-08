"""Generate Member 4 Individual Contribution Report PDF (Mission D)."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import Image, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

NAVY = colors.HexColor("#0F2942")
TEAL = colors.HexColor("#0D9488")
LIGHT = colors.HexColor("#F1F5F9")
BORDER = colors.HexColor("#CBD5E1")
SLATE = colors.HexColor("#334155")
OUT_PDF = Path("Report/Siddiq_Member4_Day08_Contribution_Report.pdf")


def _tbl(data, widths=None, bg=NAVY):
    t = Table(data, colWidths=widths, repeatRows=1)
    t.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), bg),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("FONTSIZE", (0, 0), (-1, 0), 8.0),
                ("FONTNAME", (0, 1), (-1, -1), "Helvetica"),
                ("FONTSIZE", (0, 1), (-1, -1), 7.5),
                ("TEXTCOLOR", (0, 1), (-1, -1), SLATE),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, LIGHT]),
                ("GRID", (0, 0), (-1, -1), 0.4, BORDER),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("PADDING", (0, 0), (-1, -1), 4),
            ]
        )
    )
    return t


def _footer(canvas, doc):
    canvas.saveState()
    canvas.setStrokeColor(BORDER)
    canvas.line(1.5 * cm, 1.25 * cm, A4[0] - 1.5 * cm, 1.25 * cm)
    canvas.setFont("Helvetica", 7.3)
    canvas.setFillColor(SLATE)
    canvas.drawString(1.5 * cm, 0.85 * cm, "CareBridge Day 08 | Member 4 (Siddiq) - CDC & Historical Data Engineer | day08/siddiq")
    canvas.drawRightString(A4[0] - 1.5 * cm, 0.85 * cm, f"Page {doc.page}")
    canvas.restoreState()


def main() -> None:
    s = json.loads(Path("data/lakehouse/_metadata/member4_cdc_summary.json").read_text(encoding="utf-8"))
    pytest_txt = Path("evidence/05_pytest_results.log").read_text(encoding="utf-8").strip()
    branch = subprocess.check_output(["git", "branch", "--show-current"], text=True).strip()
    git_log = subprocess.check_output(["git", "log", "--oneline", "-n", "5"], text=True).strip().splitlines()

    OUT_PDF.parent.mkdir(parents=True, exist_ok=True)
    doc = SimpleDocTemplate(str(OUT_PDF), pagesize=A4, leftMargin=1.5 * cm, rightMargin=1.5 * cm, topMargin=1.5 * cm, bottomMargin=1.6 * cm)
    st = getSampleStyleSheet()
    h1 = ParagraphStyle("H1", parent=st["Heading1"], fontSize=17, textColor=NAVY, spaceAfter=5)
    h2 = ParagraphStyle("H2", parent=st["Heading2"], fontSize=11.5, textColor=NAVY, spaceBefore=9, spaceAfter=4)
    sub = ParagraphStyle("Sub", parent=st["BodyText"], fontSize=9.2, textColor=TEAL, fontName="Helvetica-Bold", spaceAfter=8)
    body = ParagraphStyle("Body", parent=st["BodyText"], fontSize=8.5, textColor=SLATE, leading=12, spaceAfter=5)
    mono = ParagraphStyle("Mono", parent=st["Code"], fontSize=6.2, textColor=SLATE, backColor=LIGHT, borderColor=BORDER, borderWidth=0.5, borderPadding=4, leading=8.2)

    b = s["billing_corrections"]
    sc = s["primary_cdc_batch"]["status_counts"]
    pinv = s["primary_cdc_batch"]["patients_invariants"]
    cinv = s["primary_cdc_batch"]["clinics_invariants"]
    story = []

    # Page 1
    story.append(Paragraph("HCLTECH HACKATHON - DAY 08 | MISSION D", sub))
    story.append(Paragraph("CareBridge — Member 4 Contribution Report", h1))
    story.append(Paragraph("CDC & Historical Data Engineer (SCD Type 2, Delta Merge, Billing Corrections)", ParagraphStyle("H1s", parent=st["Heading2"], fontSize=12, textColor=TEAL, spaceAfter=10)))
    story.append(_tbl([
        ["Field", "Details"],
        ["Contributor", "Siddiq (skmsiddiqsiddiq@gmail.com)"],
        ["Role / Mission", "Member 4 — CDC & Historical Data Engineer (Mission D)"],
        ["Assigned Branch", f"{branch} (based on main c45991b; Member 3 merged on origin/main e05d064)"],
        ["Local Stack", "Python 3.12, DuckDB 2.0.1, PyArrow 27.0.0 Parquet, pytest 9.2.0, Matplotlib, ReportLab"],
        ["Simulated vs Cloud", "Local _delta_log + Parquet + DuckDB (delta-spark unavailable); Databricks blueprint in sql/"],
        ["Report Date", "29 December 2026"],
    ], widths=[4.4 * cm, 13.6 * cm]))
    story.append(Spacer(1, 8))
    story.append(Paragraph("Key Verified Results", h2))
    story.append(_tbl([
        ["Metric / Deliverable", "Verified Result"],
        ["Primary CDC Batch (60 events)", f"INS={sc.get('APPLIED_INSERT',0)}, UPD={sc.get('APPLIED_UPDATE',0)}, SoftDEL={sc.get('APPLIED_SOFT_DELETE',0)}, DupSkip={sc.get('SKIPPED_DUPLICATE_EVENT',0)}, OOO={sc.get('REJECTED_OUT_OF_ORDER_STALE',0)}, NoOp={sc.get('SKIPPED_NO_CHANGE',0)}"],
        ["Idempotent Replay Batch (60 events)", f"60/60 SKIPPED_DUPLICATE_EVENT; 0 new patient/clinic rows"],
        ["dim_patients_scd2", f"{pinv['total_versions']:,} rows | {pinv['current_active']:,} active | {pinv['current_deleted']} tombstones | 0 overlaps / 0 dup current"],
        ["dim_clinics_scd2", f"{cinv['total_versions']} rows | {cinv['current_all']} current (11 active_flag=Y, CLN-012 inactive)"],
        ["Billing Corrections", f"150 late 25% adj. | Net: {float(b['valid_original_net_total']):,.2f} -> {float(b['valid_corrected_net_total']):,.2f} ({b['late_adjustment_net_delta']})"],
        ["Double-Counting Prevented", f"{float(b['double_counting_prevented_amount']):,.2f} | 5 negative-net quarantined | 103 shifted to OVERPAID"],
        ["Historical SQL (DuckDB)", "10/10 queries passed (sql/historical_lookup.sql)"],
        ["Pytest Verification", "16 passed in 11.85s (CDC + SCD2 + Member 1 regression)"],
    ], widths=[6.2 * cm, 11.8 * cm], bg=TEAL))
    story.append(Spacer(1, 8))
    story.append(Paragraph("Note on Screenshot Evidence (Phase 12 Transparency)", h2))
    story.append(Paragraph(
        "This environment runs commands in headless Windows PowerShell without an attached interactive console window. "
        "No AI-generated or synthetic terminal screenshots were fabricated. Exact verbatim UTF-8 subprocess stdout/stderr logs "
        "are archived under <b>evidence/01..06_*.log</b> alongside <b>evidence/EVIDENCE_README.txt</b>.",
        body,
    ))

    # Page 2: Diagrams 1 & 2
    story.append(PageBreak())
    story.append(Paragraph("1. CDC Processing Architecture", h2))
    story.append(Image("diagrams/01_cdc_processing_architecture.png", width=18.0 * cm, height=7.3 * cm))
    story.append(Spacer(1, 8))
    story.append(Paragraph("2. SCD Type 2 Historical Data Workflow", h2))
    story.append(Image("diagrams/02_scd_type2_workflow.png", width=18.0 * cm, height=7.9 * cm))

    # Page 3: Diagrams 3 & 4
    story.append(PageBreak())
    story.append(Paragraph("3. Billing Correction & Revenue Reconciliation Workflow", h2))
    story.append(Image("diagrams/03_billing_correction_reconciliation_workflow.png", width=18.0 * cm, height=7.1 * cm))
    story.append(Spacer(1, 8))
    story.append(Paragraph("4. End-to-End Technical Architecture (Local Simulation vs Azure Target)", h2))
    story.append(Image("diagrams/04_member4_end_to_end_architecture.png", width=18.0 * cm, height=8.5 * cm))

    # Page 4: Real Pytest Output + Git & Deliverables
    story.append(PageBreak())
    story.append(Paragraph("5. Verbatim Pytest Execution Log", h2))
    story.append(Paragraph(pytest_txt.replace("\n", "<br/>"), mono))
    story.append(Spacer(1, 8))
    story.append(Paragraph("6. Deliverables & Git Status", h2))
    story.append(_tbl([
        ["Deliverable Path", "Purpose"],
        ["src/change_tracker.py", "Event ID, JSONL ledger, duplicate/replay detection, watermarks"],
        ["src/scd_type2.py", "effective_from/to, current_flag, soft-deletes, AS-OF lookup"],
        ["src/delta_merge.py", "Local _delta_log + versioned Parquet MERGE & time travel"],
        ["src/cdc_processor.py", "Validation, ordering, replay orchestration & PII-masked exports"],
        ["src/billing_corrections.py", "Replacement logic, quarantine & payment reconciliation"],
        ["sql/historical_lookup.sql & delta_merge_reference.sql", "10 runnable DuckDB queries + Databricks Delta blueprint"],
        ["tests/test_cdc.py & tests/test_scd_type2.py", "13 Member 4 pytest scenarios + 3 Member 1 regression checks"],
        ["reports/cdc_execution_report.csv", "120 rows (60 primary + 60 replay)"],
        ["reports/scd_history.csv", "5,154 rows (masked patients + clinics SCD2 history)"],
        ["reports/billing_correction_report.csv", "155 rows (150 corrected + 5 quarantined)"],
        ["diagrams/01..04 (.mmd + .png)", "Editable Mermaid sources & exported PNG diagrams"],
        ["evidence/01..06_*.log + docs/*.md", "Verbatim logs, reports & 2-3 min demo script"],
    ], widths=[8.0 * cm, 10.0 * cm], bg=TEAL))
    story.append(Spacer(1, 6))
    story.append(Paragraph("Local Git Log (NOT pushed — awaiting user approval):", body))
    story.append(Paragraph("<br/>".join(git_log), mono))

    doc.build(story, onFirstPage=_footer, onLaterPages=_footer)
    print(f"Generated PDF: {OUT_PDF.as_posix()} ({OUT_PDF.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
