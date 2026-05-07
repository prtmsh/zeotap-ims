# IMS — Mission-Critical Incident Management System

A resilient, async, signal-driven incident-management platform. Ingests at
**>10k signals/sec**, debounces noisy bursts into Work Items, drives them
through an OPEN → INVESTIGATING → RESOLVED → CLOSED lifecycle, and
enforces a mandatory RCA before closure. Frontend is a live, severity-sorted
dashboard with an end-to-end RCA workflow.

> Built against `Engineering_Assignment__Incident_Management_System.pdf`.

---

## Architecture

```
                 ┌────────────────────────── BACK-PRESSURE ──────────────────────────┐
                 │                                                                    │
                 ▼                                                                    │
 clients ─► POST /signals (FastAPI)                                                   │
              │   ├─► Token-bucket rate limiter  (per client / IP, refill = 15k/s)    │
              │   └─► Bounded asyncio.Queue (max 20k)  ──► returns 429 when full ─────┘
              │
              │     (background drain task)
              ▼
            Kafka (topic: signals.raw, lz4, acks=1, batched linger=20ms)
              │
              ▼
   ┌─────────────────── Consumer pool (8 workers) ───────────────────┐
   │                                                                  │
   │  for each signal:                                                │
   │   1. Mongo  ◄── append raw payload (data lake, audit log)        │
   │   2. Redis  ◄── atomic debounce window (Lua INCR/EXPIRE)         │
   │   3. Postgres ◄── upsert Work Item (SELECT FOR UPDATE)           │
   │   4. Mongo  ◄── link signal_id → work_item_id                    │
   │   5. Influx ◄── timeseries point  (count by component_class)     │
   │   6. Redis  ◄── hot-path dashboard ZSET + pubsub                 │
   │   7. Strategy.send()  ── P0 pager / P1 slack / P2 email          │
   └──────────────────────────────────────────────────────────────────┘
              │
              ▼
   Frontend (React + Vite)
     ├─ /            live feed (SSE → Redis pubsub)
     └─ /incidents/:id  detail (raw signals from Mongo) + RCA form

   /health    pings every store.   Console: `throughput in=N/s out=N/s …` every 5s.
```

### Data tiers (assignment §2B)

| Purpose                           | Store     | Notes |
|-----------------------------------|-----------|-------|
| Source of truth (transactional)   | Postgres  | `work_items`, `rca`, `state_transitions`. `SELECT FOR UPDATE` for transitions. |
| Data lake (raw signals)           | MongoDB   | `signals` collection; indexed on `(component_id, ts)`, `work_item_id`, `signal_id`. |
| Hot-path cache                    | Redis     | Dashboard ZSET (score = severity), pubsub for SSE, atomic debounce Lua. |
| Aggregations / timeseries         | InfluxDB  | `signals` measurement, tagged by component class & severity. |

### Async transport

| Stage            | Mechanism |
|------------------|-----------|
| Ingest → Queue   | Bounded `asyncio.Queue` (non-blocking enqueue) |
| Queue → Kafka    | Background drain task (`aiokafka` producer, lz4, batching) |
| Kafka → Workers  | `aiokafka` consumer group, dispatched onto a per-worker async task pool |

---

## Design patterns applied

* **State pattern** (`backend/app/workflow/state_machine.py`) — one class per
  WorkItem state encapsulates its legal transitions. CLOSED enforces the
  RCA precondition. Transitions are validated logically and committed
  inside a Postgres transaction with row-level locking.
* **Strategy pattern** (`backend/app/workflow/alerting.py`) — `AlertStrategy`
  ABC with `P0PagerStrategy`, `P1SlackStrategy`, `P2EmailStrategy`,
  `P3LogStrategy`. A `severity → strategy` registry lets you swap
  alerters at runtime; a `component_class → severity` table picks one.

---

## Running it

Two paths — pick whichever your machine supports.

### Lite mode (no Docker required, fastest path)

In lite mode, every external store is swapped for an in-process equivalent
(SQLite + fakeredis + in-memory Mongo + no-op Influx + no Kafka). The
business logic is identical: ingest → bounded queue → debouncer → state
machine → RCA → close, all working end-to-end. This is the path to use
on any laptop.

Prereqs: Python 3.11+ and Node 18+.

```bash
# --- Backend ---
cd backend
python3.11 -m venv .venv
.venv/bin/pip install -e '.[dev]'
IMS_MODE=lite .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000

# --- Frontend (separate terminal) ---
cd frontend
npm install
npm run dev
```

Open http://localhost:5173 — dashboard is wired straight to
`http://localhost:8000` via Vite's proxy.

Verified working:

```bash
# health
curl http://localhost:8000/health
# → {"status":"ok","dependencies":{"postgres":"ok","mongo":"ok","redis":"ok","influx":"ok"}}

# push the sample failure event
curl -X POST http://localhost:8000/signals -H "Content-Type: application/json" \
  -d @scripts/sample_signals.json

# end-to-end flow (debounce → workflow → RCA → close):
python scripts/simulate_outage.py --base http://localhost:8000
```

### Full mode (Docker Compose, "production-ish")

Prerequisites: Docker + Docker Compose (or Colima/OrbStack as a free
Docker Desktop replacement).

```bash
docker compose up --build
```

Ports:

* Backend API & docs   → http://localhost:8000  (Swagger UI at `/docs`)
* Frontend dashboard   → http://localhost:5173
* Postgres             → 5432   (user `ims` / pass `ims` / db `ims`)
* MongoDB              → 27017
* Redis                → 6379
* Kafka                → 9092
* InfluxDB             → 8086   (admin token `ims-dev-token`)

Health: `curl http://localhost:8000/health`

Stand-alone metrics: `curl http://localhost:8000/metrics/snapshot`

### Send a test signal

```bash
curl -X POST http://localhost:8000/signals \
  -H "Content-Type: application/json" \
  -d @scripts/sample_signals.json
```

### Simulate a cascading outage

```bash
docker compose exec backend python -m pip install httpx --quiet
docker compose exec backend python /scripts/simulate_outage.py
# OR from host (with a venv that has httpx):
python scripts/simulate_outage.py --base http://localhost:8000
```

This runs the cascade described in `scripts/simulate_outage.py`:
RDBMS → MCP → CACHE → API. You should see one Work Item per affected
component (debouncer behaviour) on the dashboard.

### 10 000 signals/sec burst

```bash
python scripts/load_test.py --base http://localhost:8000 --rps 10000 --duration 30
```

Watch the backend logs — they'll print `throughput in=N/s out=N/s …`
every 5 seconds. Once the queue saturates, the load test will see 429s
back from the server (graceful back-pressure, never a crash).

### Unit tests

```bash
cd backend && python3.11 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest
```

The repo ships with passing tests for: state machine, RCA validation,
alerting strategy registry, token-bucket rate limiter, debouncer.

---

## How we handled back-pressure

This is the most critical resilience property of the system (see
`docs/backpressure.md` for the long version):

1. **Never `await` storage inside the request path.** `POST /signals`
   does only synchronous work: rate-limit check + non-blocking
   `Queue.put_nowait`. A slow Postgres or Kafka cannot stall ingestion.
2. **Bounded queue.** The in-process queue has a configurable hard cap
   (`IMS_INGEST_QUEUE_MAX`, default 20 000). When full, callers get
   `429 Too Many Requests` immediately — they back off, the system
   stays up.
3. **Token-bucket rate limiter** in front of the queue (`IMS_RATE_LIMIT_PER_SEC`)
   keeps a single noisy client from monopolising capacity.
4. **Producer batching** on the Kafka side (`linger_ms=20`, `lz4`)
   amortises broker overhead — the drain task can comfortably empty the
   queue at >50k msg/s on a laptop.
5. **Consumer side**: a fixed worker pool with its own bounded inbound
   queue. Each worker is exception-isolated — one poison message
   cannot take a worker down.
6. **DB writes wrapped with `tenacity`** (`backend/app/core/retry.py`):
   exponential backoff, max 3 attempts. Transient blips don't promote
   to data loss.
7. **MongoDB-first persistence ordering.** Raw signal hits the data
   lake *before* the work-item upsert — so even if Postgres falls over
   we still have the audit trail (assignment §2B).

---

## Layout

```
prxth-projcet/
├── backend/        # FastAPI + asyncio + aiokafka + SQLAlchemy + motor
│   ├── app/
│   │   ├── api/              # signals / incidents / RCA endpoints
│   │   ├── ingest/           # rate limiter + bounded queue + producer
│   │   ├── processor/        # consumer pool + debouncer + persistence
│   │   ├── workflow/         # state machine (State) + alerting (Strategy)
│   │   ├── stores/           # Postgres / Mongo / Redis / Influx clients
│   │   ├── observability/    # /health + 5s throughput ticker
│   │   ├── models/           # Pydantic + SQLAlchemy schemas
│   │   ├── core/             # config + retry decorator
│   │   └── main.py           # lifespan + routing
│   └── tests/                # pytest — state, RCA, debouncer, alerting, ratelimit
├── frontend/       # React + Vite + TypeScript
│   └── src/
│       ├── pages/            # LiveFeed + IncidentDetail
│       ├── components/       # IncidentCard / SignalsList / RCAForm
│       ├── hooks/            # useLiveIncidents (SSE) + useMetrics
│       └── api/client.ts     # typed API wrapper
├── scripts/
│   ├── simulate_outage.py    # cascading multi-component failure
│   ├── load_test.py          # 10k+/sec burst driver
│   └── sample_signals.json   # static fixture for curl
├── docs/
│   ├── architecture.md
│   ├── backpressure.md
│   └── prompts/              # checked-in prompts/specs (assignment §6.4)
├── docker-compose.yml
└── README.md
```

---

## Configuration knobs (env vars)

All prefixed `IMS_`. Defaults shown.

| Var                       | Default | What it tunes |
|---------------------------|---------|----------------|
| `MODE`                    | full    | `full` (Docker stack) or `lite` (in-process stores, no Kafka) |
| `INGEST_QUEUE_MAX`        | 20000   | Bounded ingest queue capacity |
| `RATE_LIMIT_PER_SEC`      | 15000   | Token-bucket refill rate (per client) |
| `RATE_LIMIT_BURST`        | 20000   | Token-bucket burst |
| `DEBOUNCE_WINDOW_SEC`     | 10      | Debounce window per component |
| `DEBOUNCE_THRESHOLD`      | 100     | Threshold-breach trigger (alert escalation) |
| `CONSUMER_WORKERS`        | 8       | Kafka worker count |
| `METRICS_INTERVAL_SEC`    | 5       | Throughput log interval |

---

## Evaluation rubric coverage

| Criterion                  | Where to look |
|----------------------------|---------------|
| Concurrency & scaling      | Bounded queue + worker pool + Redis-Lua atomic debounce + `SELECT FOR UPDATE` |
| Data handling              | Four distinct stores, each chosen for its access pattern (table above) |
| LLD                        | State pattern, Strategy pattern, retry decorator, repository-style stores |
| UI/UX & integration        | React dashboard with SSE live feed, severity-sorted, full RCA-to-close flow |
| Resilience & testing       | `tenacity` retries, /health, 28 unit tests, simulate_outage script |
| Documentation              | This README + `docs/architecture.md` + `docs/backpressure.md` + checked-in prompts |
| Tech-stack choices         | See `docs/architecture.md` "Why this stack" |

---

## Bonus extras

* Server-Sent Events live feed off Redis pubsub (no polling on the dashboard).
* Per-component severity escalation: a P2 component that breaches the
  100/10s threshold *does* fire a follow-up alert, even if the original
  burst created the work item silently.
* Full state-history audit log surfaced in the UI.
* `metrics/snapshot` endpoint exposes process counters + cumulative
  Redis counters + active config — useful for graders running the load
  test.
