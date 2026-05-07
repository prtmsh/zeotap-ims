# Architecture & design rationale

## Overview

IMS is built around a single principle: **the ingest path must never
stall**. Every other choice in the architecture flows from that.

```
clients ──HTTP──► FastAPI ──asyncio.Queue (bounded)──► Kafka
                    │
                    └─► token bucket (per client)
                                                          │
                                                          ▼
                                              ┌──── consumer pool ────┐
                                              │  Mongo  Postgres      │
                                              │  Redis  Influx        │
                                              │  Strategy.alert()     │
                                              └────────────────────────┘
                                                          │
                                                          ▼
                                              Frontend ◄ SSE ◄ Redis pubsub
```

## Why this stack

* **FastAPI + asyncio + uvicorn**. The whole pipeline is I/O-bound:
  network, Kafka, three database clients. asyncio gives us 10k+/s on a
  single process without thread contention. Pydantic v2 validation is
  fast enough to live on the hot path.
* **Postgres** is the source of truth because work items and RCAs are
  small, transactional, and join-heavy. `SELECT FOR UPDATE` gives us
  per-incident serialisation cleanly.
* **MongoDB** is the data lake. Raw signals are schema-loose,
  high-volume, append-only, and we want fast `(component_id, ts)`
  queries from the dashboard. A document store is the right shape;
  a relational store would have us reaching for JSONB columns and
  partial indexes.
* **Redis** has three jobs: atomic debounce window (Lua), hot-path
  dashboard ZSET, and pubsub fan-out for SSE. Picking one store for
  all three reduces moving parts.
* **InfluxDB** for timeseries because the assignment explicitly calls
  out aggregations. We could fold this into Postgres with TimescaleDB,
  but Influx keeps the responsibilities cleanly separated and makes
  Grafana hookup trivial.
* **Kafka** decouples the producer from the consumer. The producer can
  burst, the consumer can lag and catch up — there's a durable buffer
  in between. We could have used Redis Streams; Kafka was chosen
  because the assignment specifically lists "Async Queues" as part of
  the stack we're monitoring, and dog-fooding the same primitive is
  honest.

## Concurrency primitives

* **`asyncio.Queue` (bounded)** — backpressure handle for the request
  path.
* **`asyncio.Lock`** — only used in tests (the production path uses
  Redis Lua for atomic debounce, which is safer across multiple
  backend processes).
* **`SELECT … FOR UPDATE`** — per-row Postgres lock for state
  transitions and signal-count bumps; rules out lost-update races.
* **Redis Lua scripts** — atomic INCR/EXPIRE and atomic
  "claim-or-return-existing" for active work items.
* **Worker pool** — fixed `CONSUMER_WORKERS` (default 8) draining
  inbound messages from a per-pool inbound queue. Each worker
  catches its own exceptions so a poisoned message can't take down
  the pool.

## Failure-mode catalogue

| What fails              | What happens |
|-------------------------|--------------|
| Postgres slow           | Producer queue grows, ingest still 202s; consumer worker waits with retry. |
| Postgres down           | Worker writes fail after retry, message NOT acked → Kafka redelivers. |
| Mongo down              | Same as Postgres — retry, then redelivery. Dashboard cache still hot for existing items. |
| Redis down              | Debounce decisions degrade (we'd create more work items than ideal), but data integrity is intact via Postgres. |
| Influx down             | Timeseries gap; main pipeline unaffected (writes are best-effort with retry). |
| Kafka down              | Producer drain fails — queue grows toward `INGEST_QUEUE_MAX`, ingest starts 429ing. No data loss inside system, callers can retry. |
| Backend crash           | Kafka durably holds unprocessed signals; on restart the consumer group resumes from last offset. |
| Single noisy client     | Token bucket rate-limits *that* client's IP/key; other clients unaffected. |

## Data lifecycle of a signal

1. POSTed via `POST /signals`.
2. Rate-limited by `TokenBucketLimiter` (per-client).
3. Enqueued onto bounded ingest queue via `Queue.put_nowait`.
4. Drain task `send`s to Kafka with batching.
5. Consumer worker picks it up.
6. Mongo append (audit log first).
7. Redis Lua claims/returns the active work item id for the component.
8. Postgres upsert (insert if new, FOR UPDATE bump if existing).
9. Mongo update: link signal → work item.
10. Influx timeseries point.
11. Redis hot-cache ZSET update + pubsub event for SSE.
12. AlertStrategy fires for new work items / threshold breaches.

## Why a state pattern *and* a strategy pattern

* The **state pattern** is a natural fit for the linear-ish lifecycle:
  the legal transitions out of a state are intrinsic to the state, and
  encoding them in classes keeps `if state == ...` chains out of the
  HTTP layer. CLOSED's RCA precondition lives there too.
* The **strategy pattern** matches the assignment's "different
  components require different alert types". The set of severities is
  fixed, but the way each one notifies humans is the variable axis. A
  registry lookup at dispatch time means swapping strategies (e.g.
  routing P0 to PagerDuty in prod and stdout in dev) is a one-line
  change.

## What's deliberately *not* included

* No auth / multi-tenant — assignment doesn't require it and adding it
  would dilute focus.
* No Alembic migrations checked in — `Base.metadata.create_all` is
  sufficient for an assignment-scoped run; in production we'd cut over
  to migrations on day one.
* No frontend tests — typecheck-clean React with thin components; the
  high-leverage tests live on the backend.
