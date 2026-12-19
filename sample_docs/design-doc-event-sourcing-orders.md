# Design Doc: Event-Sourced Order Service

Status: Implemented. Authors: Orders team.

## Context

The legacy order service updated rows in place. When a customer disputed a charge, we could not reconstruct what the order looked like at a specific moment, and audits required manual log archaeology.

## Decision

Orders are stored as an append-only sequence of events (`OrderPlaced`, `PaymentCaptured`, `ItemShipped`, `OrderRefunded`) in the `order_events` table. The current state of an order is a projection built by replaying its events.

## Projections

The `order-projector` service consumes the `order-events` Kafka topic and maintains read-optimized tables for the order history page and analytics. Projections can be rebuilt from scratch by replaying the topic from the beginning, which takes about 6 hours for the full history.

## Snapshots

Replaying thousands of events for a long-lived subscription order is slow. Every 100 events we write a snapshot of the aggregate state to `order_snapshots`, and loading an order replays only the events after the latest snapshot.

## Idempotency

Consumers may receive the same event twice because Kafka delivers at least once. Every event carries a unique `event_id`, and projectors record processed IDs in a deduplication table within the same database transaction as the projection update. This makes processing effectively exactly-once.

## Trade-offs

- Pro: complete audit trail and the ability to answer "what did this order look like at time T".
- Con: eventual consistency between the write model and read projections, typically under 2 seconds.
- Con: changing an event schema requires upcasters, because old events can never be rewritten.
