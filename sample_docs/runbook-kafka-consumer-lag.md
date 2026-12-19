# Runbook: Kafka Consumer Lag on order-events

Owner: Data Infrastructure. Pager: `data-infra-oncall`.

## Symptoms

- Alert `OrderEventsConsumerLagHigh` fires when lag on topic `order-events` exceeds 500,000 messages.
- Order status emails arrive late, and the analytics dashboard shows stale numbers.

## Diagnosis

Check per-partition lag with `kafka-consumer-groups --bootstrap-server kafka:9092 --describe --group order-projector`.

If lag is concentrated on one or two partitions, the cause is usually a hot key. Large merchants generate most events and all their events hash to the same partition.

If lag is spread evenly across partitions, the consumers are too slow overall. Check for a recent deploy and for slow writes to the projection database.

A consumer that keeps rebalancing logs `CommitFailedException`. This happens when processing a batch takes longer than `max.poll.interval.ms` (currently 300000 ms), so the broker assumes the consumer died.

## Mitigation

1. For rebalance storms, lower `max.poll.records` from 500 to 100 so each batch finishes within the poll interval.
2. For even lag, scale the `order-projector` deployment. The topic has 48 partitions, so more than 48 consumers adds no parallelism.
3. For hot partitions, scaling does not help. Enable the `order-projector.hot-key-splitting` flag, which fans out a large merchant's events to a sub-worker pool.
4. Never reset consumer offsets to `latest` in production. That silently drops orders. Offset resets require approval from the Data Infrastructure lead.
