# Reconciliation and billing runbook

1. Freeze the input manifest, event-time range, identity policy, fraud decision version, price version and attribution policy.
2. Read raw events plus the preceding deduplication context. Verify archived Kafka offsets and record counts. Quarantine malformed records or conflicting event IDs.
3. Resolve immutable event IDs globally within the accepted replay horizon. Apply the approved fraud decisions; unresolved review events are not billable.
4. Sort by trusted event time and stable event ID per user/ad. Keep the first eligible click; reject subsequent clicks less than 60 seconds after the last accepted click. The window does not extend on rejection. Maintain cross-day state or replay sufficient prior context from a trusted state boundary.
5. Compare provisional dashboard numbers with the canonical billable-click ledger by advertiser, currency, day and pricing version. Investigate every unexplained monetary mismatch, not only differences above a percentage threshold.
6. Commit idempotently to the authoritative ledger using unique logical charge IDs and transactional publication. A Delta MERGE alone does not enforce global uniqueness under arbitrary concurrent writers; serialize ownership and verify invariants.
7. Close the period only after Finance approval and the agreed lateness horizon. Post explicit adjustments/reversals for later invalid-traffic decisions; never silently rewrite issued invoices.
8. Publish corrected serving partitions or signed metric deltas, with stable revision IDs and audit records. Display freshness, correction status and report version to advertisers.

## Operational indicators

Monitor source-to-dashboard p95/p99 freshness, Kafka lag, watermark delay, checkpoint duration/failure, late events, state size, fraud/review ratios by policy version, duplicate-ID conflicts, billing discrepancies, ledger uniqueness and API latency. Alert on missing partitions and reconciliation failures. The 10-second freshness target applies to provisional metrics during healthy connected operation.

## Recovery

Restore Flink checkpoint and source offsets; verify Kafka retention covers recovery. If offsets have expired, replay the raw archive into an isolated namespace. Rebuild the serving view from versioned outputs; reconcile the ledger before re-enabling invoice publication. Do not add the same cumulative aggregate twice.

## Access and retention

Restrict raw IP addresses and device metadata to approved fraud workflows. Use pseudonymous IDs, encryption, short-lived credentials, purpose-based access, and audit logs. Apply consent and deletion requirements across raw and derived data; the one-year raw retention requirement is subject to legal and privacy review.
