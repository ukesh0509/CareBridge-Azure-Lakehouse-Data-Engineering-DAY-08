# Channabasava • Member 5 • CareBridge Day 08

My responsibility is to check whether the team can trust the published results and explain how failures are recovered. My module compares the original and corrected quality reports, recalculates row and money balances, checks Gold replay counts and logs each decision. The evidence is available in output/audit.jsonl.

The main challenge is that a batch can balance while still containing invalid records. The original batch accounted for every row, yet 25 records failed validation. My check requires the original publication to be blocked and the corrected one to pass.

I also use a small synthetic billing example to demonstrate why retries matter. B1 was paid in two parts, 40 and 60. After a correction reduced the bill to 90, the customer had overpaid by 10. Repeating the correction left the same balance. The SQL reports and six failure drills run locally. The Spark and Delta figures come from the team's reports.

For the demo, run the five tests, show the two gate decisions and explain the recovery scorecard. A real deployment would verify the generated exports against the published Delta snapshot before releasing them to analysts.
