# Ad Click Aggregation Pipeline

A system design case study for high-throughput advertising events, real-time advertiser dashboards and auditable click billing.

**Status:** Architecture proposal plus a runnable, standard-library Python reconciliation example. No Kafka, Flink, Druid, Spark or cloud cluster has been deployed or benchmarked.

## Business problem

An advertising platform receives impressions, clicks and conversions from apps, browsers, server-side integrations and partner pixels. Repeated requests, accidental double-clicks and invalid traffic can inflate spend. Advertisers need fast metrics, while Finance needs reproducible charges.

| Requirement | Design target |
| --- | --- |
| Daily click volume | 1 billion+ clicks |
| Sustained all-event throughput | 1 million events/s |
| Peak all-event throughput | 10 million events/s |
| Dashboard freshness | Under 10 seconds in healthy operation |
| Deduplication | Configurable 60-second user/ad rule |
| Invalid traffic | Scenario estimate of 10–20% of raw clicks, not a measured model result |
| Retention | 90 days of real-time aggregates; 1 year raw, subject to policy |
| Billing | Unique, reproducible charges with reconciliation and adjustments |

## Reference architecture

![Supplied Ad Click Aggregation Pipeline architecture](assets/architecture.png)

The supplied diagram names ClickHouse, BigQuery and Looker. The written walkthrough names Druid, S3/Delta Lake and a GraphQL API. The reference below deliberately selects the latter as the serving and billing stack. ClickHouse/Pinot and BigQuery are alternatives, not additional mandatory dependencies. The original image is preserved for reference, not treated as the exact implemented topology.

```mermaid
flowchart TD
    A[Mobile / Web / Server / Partner pixels] --> B[Event gateway]
    B --> K[Kafka raw impressions, clicks, conversions]
    K --> R[Restricted raw archive on S3]
    K --> I[Impression and conversion processing]
    K --> D[Click ID deduplication]
    D --> F[Flink fraud decisions]
    F -->|reject or review| Q[Restricted investigation topics]
    F -->|allow| P[User-ad event-time deduplication]
    P --> M[Incremental metric deltas]
    I --> T[Provisional attribution]
    P --> T
    T --> M
    I --> M
    M --> O[Druid OLAP]
    O --> API[Advertiser API]
    API <--> C[Redis cache]
    API --> U[Dashboard]
    R --> S[Spark reconciliation]
    Q --> S
    S --> L[Delta billing ledger]
    L --> BILL[Invoice and adjustment workflow]
    S --> V[Serving corrections]
    V --> O
    AF[Airflow] -. orchestrates .-> S
```

## Technology choices

| Component | Role |
| --- | --- |
| Kafka | Durable event log, topic isolation, replay |
| Flink | Stateful identity dedup, fraud decisioning and low-latency aggregation |
| Redis | Fraud reference cache and short-lived dashboard query cache; not billing truth |
| Druid | Near-real-time analytical serving |
| S3 | Restricted raw archive and historical replay |
| Spark | Batch attribution and reconciliation |
| Delta Lake | Transactional billing records and corrections |
| Airflow | Scheduled batch jobs and data quality gates |
| Grafana / Prometheus | Metrics and alerting |
| GraphQL / REST | Authenticated advertiser access |

## 1. Event contracts and ingestion

Each event carries an immutable event_id, event_type, schema_version, event_time, trusted received_at and relevant attribution identifiers. Clicks include ad, campaign, advertiser and pseudonymous user identifiers; monetary fields use integer micros and explicit currency. Impression and conversion IDs are independent. Capture request retries with the same event ID. Store pricing and fraud-policy versions so historic decisions can be reproduced. Client timestamps must be checked for skew; retain both event time and receipt time. Privacy-sensitive context belongs in restricted storage, not public analytics.

The gateway authenticates sources, validates versioned schemas, applies quotas, enriches trusted metadata and publishes to the appropriate raw topic. Invalid records go to quarantine. Acknowledge accepted records only after the configured durable write succeeds.

Partition by pseudonymous user where useful for identity operations, then explicitly repartition in Flink by event ID, IP-related fraud key (restricted), user/ad pair or aggregation shard as required. Kafka ordering is per partition, not across topics or across physical event times. Handle high-volume advertisers with salted aggregation keys and a second-stage merge. Avoid a single hot advertiser partition.

## 2. Fraud detection and two-layer deduplication

Transport identity dedup comes first, preventing retries from inflating fraud-rate features. Fraud decisions then classify clicks as allow, reject or review. Only eligible clicks enter the business dedup stage. Fraud signals may include suspicious velocity, automated behavior and known invalid-traffic patterns; use calibrated models and human-reviewed outcomes, not a single rule as proof. Record policy version, confidence and decision reason. Review traffic stays outside billing until resolved.

Business rule: for each (user_id, ad_id), accept the earliest eligible click and reject eligible clicks within 60 seconds of the last accepted click. A rejected click does not extend the window. At exactly 60 seconds a new eligible click can be accepted. This is an illustrative advertiser policy, not a universal industry rule.

Example: clicks at 12:00:00, 12:00:15 and 12:01:00 produce two accepted clicks, assuming all are eligible. A replay of the first event ID remains a duplicate even outside the 60-second business window. Anonymous identity policy, shared devices, late events and distinct ad identifiers require explicit contracts.

Use keyed event-time state and timers, watermarks and a bounded lateness policy. Flink's generic state TTL uses processing time, so it is cleanup assistance, not an event-time billing rule. Size disk-backed state and checkpoint storage using actual key cardinality and traffic. Do not discard late corrections merely because state expired. Keep a longer-lived ID ledger or archive-based reconciliation for billing.

## 3. Windowed aggregation and dashboard freshness

Generate incremental additive deltas frequently, for example every 1–2 seconds, rather than waiting for a one-minute window to close. Maintain a minute-level metric fact and compose 5-minute, 1-hour and daily views from non-overlapping buckets; use edge buckets or finer-grained data for exact arbitrary sliding ranges. Publish stable delta IDs or revisioned snapshots with replacement semantics. Never append repeated cumulative counts as additive records.

Aggregate per ad, campaign and advertiser using conformed campaign ownership and versioned dimensions. Use only one hierarchy level in a total, otherwise it double-counts. Unique users cannot be summed across overlapping groups; use a mergeable distinct sketch for provisional metrics or exact batch distinct counts where needed.

| Metric | Definition |
| --- | --- |
| Valid clicks | Count eligible, deduplicated click IDs |
| Impressions | Count eligible distinct impression IDs |
| CTR | Valid clicks / eligible impressions |
| Spend | Sum of authorized click charges by currency |
| CPC | Spend / valid clicks |
| Conversions | Attributed conversion count under a defined model |
| Conversion rate | Attributed conversions / chosen eligible denominator |

Handle zero denominators as null. Compute ratios from summed numerators and denominators, not averages of ratios. Do not combine currencies without approved exchange-rate rules.

## 4. OLAP serving

Druid consumes additive metric deltas from Kafka. Druid streaming ingestion uses immutable segments and does not provide ordinary primary-key row updates. For corrections, publish deduplicated signed deltas or replace affected time chunks through a controlled reindexing workflow. The API queries one consistent reporting view, with cache keys including tenant, timezone, currency, filters and data revision. Cache TTL must fit the freshness budget. Show staleness and provisional status.

Example latency budget (unmeasured): gateway 0.2 s, Kafka transfer 0.8 s, fraud and dedup 2 s, incremental publish 2 s, OLAP ingestion 3 s, API and cache 1 s = 9 seconds. Validate at p95/p99 under peak load; checkpoint visibility and backpressure can exceed the budget. Separate the low-latency provisional path from the durable billing path.

## 5. Conversion attribution

Retain eligible impressions and clicks with trusted timestamps. Join conversions to eligible touchpoints for the same permitted identity and advertiser within an agreed lookback (e.g. seven days). Prefer an eligible last click, or an eligible impression if no click exists and view-through attribution is enabled. Never attribute a conversion to a later touchpoint. Deduplicate conversion IDs. Cross-device identity links need permission and evidence; do not assume matching IPs identify a person.

Real-time attribution is provisional. Spark can recompute the agreed lookback and lateness horizon and apply versioned policies. First-click and multi-touch are separate reporting models; total fractional credit per conversion should not exceed one under a single model. CPC billing and conversion attribution are separate unless the commercial contract defines conversion-based pricing.

## 6. Financial-grade billing

Persist a unique logical charge ID, click ID, pricing version, advertiser, currency, integer or fixed-decimal amount, policy version and audit metadata. Deduplicate ingestion retries separately from business duplicate clicks. Keep unresolved fraud reviews outside finalized charges. Reconcile on aligned input manifests, not independently chosen time ranges.

Flink checkpointing provides consistent operator recovery; end-to-end exactly-once needs compatible transactional/idempotent sinks and source replay. Kafka transactional sink visibility depends on checkpoint commits. A 30-second checkpoint interval on a chain of committed Kafka topics may violate a 10-second dashboard target. Use a separate provisional path and measure commit latency. Delta ACID transactions do not prove the business-level uniqueness of charges; use controlled writers and reconciliation.

Run batch reconciliation daily with enough prior state for cross-boundary dedup and the full correction horizon. Preserve historical decision versions; if fraud policy changes, emit an explicit adjustment. No tolerance should silently excuse unexplained money differences. See [billing runbook](docs/billing-runbook.md).

## 7. Capacity planning

One billion daily clicks averages roughly 11,574 clicks/s. The stated 1M events/s sustained includes all event types and corresponds to 86.4B events/day if sustained for 24 hours; treat these as separate sizing requirements. At 10M events/s peak, volume depends on peak duration.

At 500 encoded bytes/event (assumption), sustained ingress is 500 MB/s and peak ingress 5 GB/s. Raw payload is 43.2 TB/day and about 15.768 PB/year at sustained load, before compression, metadata, replication or retention exclusions. Kafka replication factor three implies roughly three copies of stored log data, with additional overhead and traffic. Use measured compression and per-partition broker benchmarks. For an illustrative 10 MB/s write benchmark per partition, the peak byte rate implies at least 500 partitions before headroom, consumer constraints and skew; not a vendor guarantee.

Dedup state scales with eligible click rate and distinct user/ad pairs, not total registered users. If 100K eligible distinct pairs arrive per second, a 60-second horizon can contain up to 6M pairs; a 10x burst can reach 60M pairs under the same assumption. Add state backend overhead, timers and checkpoint copies. Monitor skew and load test. Provision peak capacity or controlled queueing before scheduled campaigns. Track archive lag and backlog drain times.

## 8. Time zones and retention

Store UTC timestamps; use advertiser-configured IANA time zones for daily reporting, respecting daylight saving and non-hour offsets. Convert local day start and next local day start to UTC independently. Do not assume every local day is 24 hours. Retain fine-grained aggregates 90 days and raw data one year where policy permits. Use lifecycle policies, approved deletion workflows and restore drills. Query daily totals from non-overlapping fine-grained buckets, not sums of sliding-window outputs.

## 9. Reliability and security

Use multi-AZ Kafka replication, durable producer settings, checkpoints, raw archive and bounded retries; cross-region disaster recovery is a separate replication design with explicit RPO/RTO. Three replicas across availability zones do not imply three regions. Quarantine malformed events; monitor lag, state size, decision rates, data freshness and financial reconciliation. Rate-limit dashboard queries, enforce advertiser-level isolation server-side and restrict sensitive identifiers. Use least-privilege identities, encrypted transport/storage and audited access. Do not claim zero data loss or perfect fraud detection.

## 10. Local runnable reconciliation

Requires Python 3.10+; no third-party packages.

```bash
python -m src.reconcile examples/clicks.jsonl
python -m unittest discover -s tests -v
```

The offline prototype sorts a finite set of synthetic clicks, deduplicates immutable IDs, applies supplied allow/reject/review decisions, enforces a non-extending event-time user/ad window, and aggregates integer monetary values by day, currency and reporting hierarchy. It is not a live fraud classifier, Flink application, persistent ledger, or end-to-end billing implementation. All example data is fictional.

The sample has seven input records, six distinct event IDs, one retry, one business duplicate, one rejected click, one held for review and three billable clicks. Each hierarchy level separately reports 800,000 USD micros ($0.80). Do not sum the three hierarchy levels.

## 11. Repository layout

```
assets/architecture.png         Supplied reference diagram
examples/*.json                 Click, impression and conversion examples
examples/clicks.jsonl            Synthetic click reconciliation input
src/reconcile.py                 Offline deterministic reference
tests/test_reconcile.py          Local unit tests
config/topics.json               Proposed Kafka topic contracts
sql/analytics_examples.sql       Illustrative serving and ledger queries
docs/billing-runbook.md          Validation, operations and recovery
docs/validation.md               Local validation scope and results
```

## References and scope

- User-supplied Ad Click Aggregation Pipeline scenario, diagram and solution walkthrough (reference material; confirm rights before public redistribution).
- [Flink keyed state and TTL](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/state/)
- [Flink fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/)
- [Flink Kafka connector delivery guarantees](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/table/kafka/)
- [Druid Kafka ingestion](https://druid.apache.org/docs/latest/ingestion/kafka-ingestion/)
- [Druid data updates](https://druid.apache.org/docs/latest/ingestion/update-existing-data.html/)
- [Delta Lake merge and idempotency](https://docs.delta.io/delta-update/)

Further work: deploy a small Kafka/Flink/Druid environment, implement streaming operators and sink contracts, integrate versioned pricing and fraud decisions, verify attribution and reconciliation against expected data, then benchmark the latency and recovery objectives.
