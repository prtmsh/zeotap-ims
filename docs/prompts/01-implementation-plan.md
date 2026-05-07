# Implementation plan (snapshot)

Mirrored from `~/.claude/plans/create-an-implementation-plan-starry-whisper.md`,
which was the plan generated and approved before any code was written.

## Stack decisions

* Backend: Python 3.12 + FastAPI + asyncio
* Frontend: React 18 + Vite + TypeScript
* Source of truth: Postgres
* Data lake: MongoDB
* Hot-path cache: Redis
* Timeseries: InfluxDB
* Async transport: Kafka

## Repo layout (built)

```
backend/                    FastAPI service
  app/
    api/                    HTTP endpoints
    ingest/                 producer-side: rate limiter + bounded queue + Kafka producer
    processor/              consumer-side: pool + debouncer + persistence orchestrator
    workflow/               State machine + Strategy pattern alerting
    stores/                 per-store async clients
    observability/          /health + 5s metrics ticker
    models/                 Pydantic + SQLAlchemy schemas
    core/                   config + retry decorator
    main.py                 lifespan + app
  tests/                    state, RCA, alerting, debouncer, ratelimit
frontend/                   React + Vite + TS
  src/
    pages/                  LiveFeed + IncidentDetail
    components/             IncidentCard / SignalsList / RCAForm
    hooks/                  useLiveIncidents (SSE) + useMetrics
    api/client.ts           typed fetch wrapper
scripts/                    simulate_outage / load_test / sample_signals.json
docs/                       architecture / backpressure / prompts
docker-compose.yml
README.md
```

## Implementation order

1. Repo + Compose skeleton.
2. Config, models, store clients, /health, throughput ticker.
3. Ingest path: rate limiter, bounded queue, Kafka producer.
4. Processor: consumer pool, debouncer, persistence orchestrator.
5. Workflow engine: state machine + alerting strategies.
6. RCA + MTTR + state transition APIs.
7. Frontend: live feed, detail, RCA form.
8. Unit tests.
9. Sample-outage + load-test scripts.
10. README + docs + checked-in prompts.

## Verification

* `docker compose up --build` brings the stack up.
* `pytest backend/tests` → 28/28 pass.
* `python scripts/simulate_outage.py` produces correctly debounced
  Work Items linked to raw signals in Mongo.
* `python scripts/load_test.py --rps 10000 --duration 30` shows steady
  throughput logs, 429s under saturation, no crashes.
* Frontend at `http://localhost:5173` shows live feed → detail → RCA →
  CLOSED, with MTTR computed.
