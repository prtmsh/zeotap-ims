# Original assignment

This is the verbatim assignment text the project was built against.
Source: `Engineering_Assignment__Incident_Management_System.pdf`.

---

## 1. Overview

The goal of this assignment is to build a resilient Incident Management
System (IMS) designed to monitor a complex distributed stack (APIs, MCP
Hosts, Distributed Caches, Async Queues, RDBMS, and NoSQL stores) and
manage failure mediation workflow.

In a production environment, "signals" (errors / latency spikes) arrive
in high volumes. Your system must intelligently ingest these signals,
process and store them, alert the right responders, and provide a
workflow-driven UI to track the incident to a "Closed" state with a
mandatory Root Cause Analysis (RCA).

## 2. Technical Architecture

### A. Ingestion & In-Memory Processing (The Producer)
* Signal Ingestion — high throughput.
* Memory Management — bursts up to 10 000 signals/sec; cannot crash if
  persistence is slow.
* Debouncing — 100 signals for the same Component ID within 10 s
  produce a single Work Item; all 100 raw signals link to it in NoSQL.

### B. Distribution & Persistence
* Sink (Data Lake) — raw error payloads (audit log).
* Sink (Source of Truth) — structured Work Items + RCA, transactional
  transitions.
* Cache (Hot-path) — real-time dashboard state.
* Sink (Aggregations) — timeseries.

### C. Workflow Engine (Strategy & State patterns)
* Alerting Strategy — different alerts for different components.
* Work Item State — OPEN → INVESTIGATING → RESOLVED → CLOSED.

## 3. Functional Requirements
1. Async processing.
2. Mandatory RCA before CLOSED.
3. Auto-computed MTTR.
4. Live feed sorted by severity.
5. Incident detail with raw signals.
6. RCA form (date pickers, dropdown, text areas).

## 4. Technical Constraints & Resilience
* Modern concurrency primitives.
* Rate limiter on ingest.
* `/health` and 5 s console throughput metrics.

## 5. Evaluation Rubric
* Concurrency & Scaling (10%)
* Data Handling (20%)
* LLD (20%)
* UI/UX & Integration (20%)
* Resilience & Testing (10%)
* Documentation (10%)
* Tech Stack choices (10%)

## 6. Submission
* `/backend` + `/frontend` in one repo.
* README with architecture diagram, Docker Compose setup, backpressure
  section.
* Sample failure-event script/JSON.
* Checked-in prompts/specs/plans.
