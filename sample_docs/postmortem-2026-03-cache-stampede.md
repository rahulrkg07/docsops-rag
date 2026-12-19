# Postmortem INC-2291: Catalog Outage Caused by Cache Stampede

Date: 2026-03-14. Duration: 47 minutes. Severity: SEV-1. Author: Catalog team.

## Summary

The product catalog was unavailable for 47 minutes. A Redis failover emptied the cache, and thousands of concurrent requests missed it at the same moment. Every one of them queried the catalog database directly, which saturated it and caused cascading timeouts.

## Timeline

- 14:02 Redis primary in `cache-cluster-2` failed over to a replica after a kernel panic on the host.
- 14:03 The replica started empty because replication lag had been ignored for weeks.
- 14:04 Catalog database CPU reached 100%. Error rate on `catalog-api` passed 60%.
- 14:21 On-call disabled the recommendations widget to reduce load. This had little effect.
- 14:38 Traffic was shed at the edge with a 30% rate limit, which let the cache warm up.
- 14:49 Service fully recovered and the rate limit was removed.

## Root cause

The cache-aside implementation had no protection against concurrent misses on the same key. When the cache was cold, N requests for the same product triggered N identical database queries instead of one.

## What went well

- The edge rate limiter worked as designed once it was enabled.

## Action items

1. Add request coalescing (single-flight) to the catalog cache client, so that only one request per key fills the cache and the rest wait for its result. Owner: Catalog team. Status: done.
2. Add an alert on Redis replication lag above 10 seconds. Owner: SRE. Status: done.
3. Add probabilistic early expiration so popular keys refresh before they expire. Owner: Catalog team. Status: in progress.
4. Run a quarterly cache-failover game day. Owner: SRE.
