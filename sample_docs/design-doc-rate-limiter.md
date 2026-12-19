# Design Doc: Global API Rate Limiter

Status: Approved. Authors: Platform API team.

## Problem

Each API gateway instance enforced limits in memory, so a client's effective limit grew with the number of gateway replicas. During autoscaling, a client allowed 1,000 requests per minute could actually send 1,000 per minute to each of 20 instances.

## Goals

- Limits are enforced globally across all gateway replicas.
- The limiter adds less than 2 ms at p99.
- If the limiter itself fails, traffic must keep flowing (fail open).

## Design

We use a sliding-window log stored in Redis. Each request adds a timestamped member to a sorted set keyed by client ID. Entries older than the window are removed, and the request is allowed if the set's size is below the limit. All of this runs in one Lua script, so the check-and-increment is atomic with no race between replicas.

We considered a token bucket. It allows controlled bursts and uses less memory per client, but the sliding-window log gives exact counts, which our enterprise contracts require for billing disputes.

## Failure handling

If Redis is unreachable or the call takes longer than 5 ms, the gateway allows the request and increments `ratelimit_fail_open_total`. An alert fires if fail-open exceeds 1% of traffic for 5 minutes.

## Capacity

At peak we expect 250,000 requests per second. Redis Cluster with 6 shards handles this comfortably. Keys are sharded by client ID using hash tags, so all of one client's keys live on the same shard.
