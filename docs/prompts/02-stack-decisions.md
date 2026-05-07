# Stack-decision questions (and the answers chosen)

Captured during planning before any code was written.

## Q1 — Backend language/framework
Choices presented: Java + Spring Boot · Python + FastAPI · Go · Node + TS.
**Choice: Python + FastAPI** — fastest path to a polished, async-first
implementation; readable for graders; integrates cleanly with all four
stores via mature async drivers.

## Q2 — Frontend framework
Choices: React + Vite + TS · Vue 3 · HTMX.
**Choice: React + Vite + TS** — richest component story for the live
feed + RCA workflow; type-safety end-to-end with the API client.

## Q3 — Storage tiers
Choices: Postgres + Mongo + Redis + Influx · Postgres + ES + Redis +
Prometheus · Postgres + Cassandra + Redis + TimescaleDB.
**Choice: Postgres + Mongo + Redis + Influx**:
* Postgres = source of truth (work items + RCA).
* Mongo = data lake (raw signals, schema-loose, queryable).
* Redis = hot-path dashboard cache + atomic debounce + pubsub.
* Influx = timeseries.

Cleanest 1:1 mapping to the four sinks the assignment names.

## Q4 — Ingest + async transport
Choices: HTTP + Kafka · gRPC + Redis Streams · HTTP + in-process queue.
**Choice: HTTP + Kafka** — durable buffer between ingest and
processing; matches the "Async Queues" component the assignment lists
as part of the monitored stack; producer-batching makes 10 k/s easy.
