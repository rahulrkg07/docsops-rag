# Runbook: payments-api High Latency

Owner: Payments Platform team. Pager: `payments-oncall`. Severity default: SEV-2.

## Symptoms

- Alert `PaymentsApiP99LatencyHigh` fires when p99 latency exceeds 800 ms for 5 minutes.
- Checkout success rate on the business dashboard drops below 97%.
- Upstream services log `ERR_UPSTREAM_TIMEOUT` when calling `payments-api`.

## Diagnosis

Check the connection pool first. Most latency incidents in the last year were caused by exhausting the database connection pool, not by slow queries.

Run `kubectl -n payments exec deploy/payments-api -- curl -s localhost:9090/debug/pool` and look at `pool.waiting`. If `pool.waiting` is above 20, the pool is saturated.

If the pool looks healthy, check the fraud-scoring dependency. Its latency is exported as `fraud_client_request_seconds`. A slow fraud-scoring call blocks the request thread for its whole duration.

## Mitigation

1. If the pool is saturated, scale the deployment: `kubectl -n payments scale deploy/payments-api --replicas=12`. Each replica gets its own pool, so scaling out adds capacity immediately.
2. Do not raise `DB_POOL_MAX` above 40 per replica. The primary database has a hard limit of 800 connections shared by all services.
3. If fraud-scoring is slow, enable the fail-open flag `fraud.fail_open=true` in the feature flag console. Transactions under 50 USD are then approved without a fraud score and reviewed asynchronously.
4. Post an update in `#inc-payments` every 30 minutes while the incident is open.

## Escalation

Escalate to the database on-call (`dba-oncall`) if primary CPU stays above 85% for more than 10 minutes after mitigation.
