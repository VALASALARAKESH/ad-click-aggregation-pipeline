-- Illustrative SQL against a curated, version-resolved minute-level fact.
-- Never union hierarchy levels into a single grand total.
-- Not executed against Druid or Delta.
SELECT advertiser_id, currency, SUM(click_count) AS clicks,
       SUM(impression_count) AS impressions, SUM(spend_micros) AS spend_micros,
       1.0 * SUM(click_count) / NULLIF(SUM(impression_count), 0) AS ctr,
       1.0 * SUM(spend_micros) / NULLIF(SUM(click_count), 0) / 1000000 AS cpc
FROM minute_metrics_ad
WHERE minute_start >= TIMESTAMP '2026-01-01 00:00:00'
  AND minute_start < TIMESTAMP '2026-01-02 00:00:00'
GROUP BY advertiser_id, currency;

-- Billing ledger: unique billable click IDs; reversals recorded separately.
SELECT advertiser_id, currency, SUM(signed_charge_micros) AS net_charge_micros
FROM billing_ledger
WHERE billing_date = DATE '2026-01-01'
GROUP BY advertiser_id, currency;
