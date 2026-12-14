# Local validation

Seven Python unit tests passed: totals, deterministic input-order replay, exact 60-second boundary, reject/review exclusion, conflicting event-ID detection, invalid monetary amount rejection and currency isolation.

Sample output: 7 input rows, 6 distinct IDs, 1 retry duplicate, 1 user/ad duplicate, 1 reject, 1 review and 3 billable clicks. Each reporting hierarchy separately totals 800,000 USD micros ($0.80).

The prototype is a finite-batch reference using supplied fraud labels; no real-time cluster, fraud classifier, attribution job, external storage or production financial ledger has been deployed. SQL examples are illustrative and unexecuted. The supplied architecture image is unchanged.
