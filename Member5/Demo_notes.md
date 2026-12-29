Can the clinics trust today’s numbers? — A retry can count a bill twice. A failed batch can hide visits. We check whether every record is accounted for before using a report.

Run the checks — Open a terminal in Member5. Python runs the checks offline. The first two lines describe team batches. The remaining results come from local tests.

Original batch • blocked — 15 appointments, 5 bills and 5 payments failed. The gate blocked publication even though the counts balanced.

Corrected batch • passed — For every source, add accepted, rejected and duplicate rows. The sum equals the input count. Silver contains the accepted rows.

Check the money — Subtract duplicates from the corrected source totals. Gross less discounts gives 23,918,612.80 in net bills. Payment totals here include all statuses.

Check the published row counts — The team recorded a replay for seven tables. Compare each count with Silver. Each of the 6,000 bills needs one reconciliation row.

Watermark — A watermark tells us where to resume. Starting at 3 skips two records. Return to the last committed position, 1, then read IDs 2 and 3.

CDC replay — Deliver versions 1 and 3 twice. The sequence check keeps two history rows. A second delivery creates no extra version.

Stale update — Version 2 arrives after 3. Comparing the incoming sequence to the highest stored sequence keeps the newer city.

Schema drift — A renamed amount field could change the meaning of a bill. Separate the incompatible header and accept the expected one.

Partial publish — Interrupt a write after one row. Roll back the transaction and retry twice. The final table contains exactly IDs 2 and 3.

Late correction — A discount increases by 10 after payment. Reapply the corrected bill twice. Net revenue drops from 330 to 320 only once.

Daily bookings • sample SQL — Group appointments by date, clinic, city and channel. Two bookings on April 1 used different channels, so they appear separately.

Appointment rates • sample SQL — Divide each status count by all bookings for the clinic. In C1, two of four were completed. One was cancelled and one was a no-show.

Revenue by month • sample SQL — Join each bill to its visit to find the clinic. For C1, gross bills of 190 less 30 in discounts produce 160 net.

Payment exceptions • sample SQL — Only successful payments count. B1 has two payments. B2 has a failed payment. B3 still owes 40 and B4 has 10 in excess.

Visit frequency • sample SQL — Group visits by synthetic patient ID. P1 visited twice. No name or date of birth appears in the report.

Clinic scorecard • sample SQL — Aggregate each table by clinic before joining. This prevents multiple appointments from multiplying the revenue for a single visit.

Prove the checks can fail — Change a count, a financial amount, the replay status and the gate in separate temporary copies. Each must stop the run. Two clean runs must produce identical dashboards.

Recovery summary — Six local drills passed. The audit log stores the run ID, UTC time, decision and evidence. These results cover local simulations and saved team reports only.