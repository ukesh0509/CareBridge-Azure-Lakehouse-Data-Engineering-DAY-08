# CareBridge | Day 08 | Member 5
Testing, audit and integration • Channabasava

Run **python test_member5.py** then **python run.py** in this folder with Python 3.12. Open output/dashboard.html. The ZIP also includes Run.cmd and an optional Submit.cmd for Windows. The latter uses an isolated clone and requires GitHub write access. Check the staged list before approving. Never merge directly into main.

## Workflow
```mermaid
flowchart TD
 A[Member 3 original and corrected reports] --> B[Recompute counts and financial totals]
 B --> C{Expected gates and replay counts?}
 C -->|No| D[Log error and stop]
 C -->|Yes| E[Run six isolated drills]
 F[Synthetic SQL fixtures] --> G[Six SQLite reports]
 E --> G
 G --> H[Dashboard and audit log]
 I[Optional published Delta pointer] --> J[Check PASS and read allowlisted fields]
 J --> K[Separate Gold CSV exports]
```

## Daily implementation and testing report
The team evidence comes from reports/member3/original_20261229T092527501753Z and corrected_20261229T093617851545Z on main at 586c24f21aef57d267fb6f3dfa22b792a1c5542b. The seven input reports are renamed with batch prefixes. They describe team runs. This module does not rerun Spark or modify the lakehouse.

The original 25 rejects consist of 15 appointments, 5 bills and 5 payments. A balanced count alone would incorrectly allow publication. Check the rejection count and decision too. The corrected reports have zero rejects. For example, 6,150 billing rows minus 150 duplicates give 6,000 accepted bills. Gross 26,670,023.22 less discounts 2,751,410.42 gives net 23,918,612.80. The gate reports successful payments of 19,747,987.12. The gap is not a per-bill debt calculation. The seven replay counts match the six Silver counts and one reconciliation row per bill.

The local drills in output/recovery.csv show the failure and fix for each incident. These are small Python and SQLite models. The CDC example uses one business key. The dashboard percentage counts passed drills divided by drills attempted on a completed run. On error, check the latest run in output/audit.jsonl. A dashboard from an earlier success may remain. Each run appends UTC events under a fresh ID. Keep the audit file separate from public patient data.

Five tests passed in output/tests.txt. Four corrupt temporary copies and verify that reporting stops. The fifth compares two runs and checks audit growth. See Demo.mp4 for a silent five-minute walkthrough, Demo_notes.md for talking points and output/dashboard_render.png for a static report rendering.

## Serving
The six demo CSVs follow analytics.sql in order. They use input/demo.sql only. Rates use all bookings. Payments are grouped per bill before joining. Clinic totals are grouped independently to avoid multiplication. SQLite is a local reporting substitute for Azure SQL. In Azure use managed identity, read-only curated views, decimal amounts and restricted Monitor logs. No Azure deployment was performed here.

Optional full export in Member 3's existing Delta-enabled Python session from the repository root, using the same mount as publication and a new destination directory name:

```python
from Member5.published_gold import export
export(spark, "/results/lakehouse", "/results/member5_reports")
```

This path requires the actual Delta tables and publication pointer. It validates net and successful payments before publishing six CSVs separately. It has not been run against live Delta. Keep names and birth dates out of analytics. For an evaluator, show the gate files first, rerun tests, open the dashboard and explain B1.

## Execution evidence
The screenshots folder includes the Windows execution screenshot supplied by Channabasava and two static images rendered from the HTML dashboard. The SQL section uses the local sample. Open output/dashboard.html for the full report.
