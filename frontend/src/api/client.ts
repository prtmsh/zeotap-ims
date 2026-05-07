const API_BASE = import.meta.env.VITE_API_BASE ?? "/api";

export type Severity = "P0" | "P1" | "P2" | "P3";
export type WorkItemState = "OPEN" | "INVESTIGATING" | "RESOLVED" | "CLOSED";
export type ComponentClass =
  | "API"
  | "MCP_HOST"
  | "CACHE"
  | "QUEUE"
  | "RDBMS"
  | "NOSQL";

export interface Incident {
  id: string;
  component_id: string;
  component_class: ComponentClass;
  severity: Severity;
  state: WorkItemState;
  signal_count: number;
  first_signal_at: string;
  last_signal_at: string;
  closed_at: string | null;
  mttr_seconds: number | null;
  title: string;
}

export interface RCA {
  id?: string;
  started_at: string;
  ended_at: string;
  root_cause_category: string;
  fix_applied: string;
  prevention_steps: string;
  submitted_at?: string;
}

export interface Signal {
  signal_id: string;
  component_id: string;
  component_class: ComponentClass;
  severity: Severity;
  message: string;
  ts: string;
  metric?: string;
  value?: number;
  metadata?: Record<string, unknown>;
}

export interface IncidentDetail extends Incident {
  rca: RCA | null;
  transitions: { from: string; to: string; note: string; at: string }[];
  signals: Signal[];
}

export interface MetricsSnapshot {
  process: {
    signals_in: number;
    signals_processed: number;
    signals_dropped: number;
    rate_limited: number;
    work_items_created: number;
    work_items_closed: number;
    queue_depth: number;
    consumer_lag: number;
  };
  cumulative: Record<string, number>;
  config: Record<string, number>;
}

async function http<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
  });
  if (!res.ok) {
    const body = await res.text();
    throw new Error(`${res.status} ${res.statusText}: ${body}`);
  }
  return res.json() as Promise<T>;
}

export const api = {
  listIncidents: (state?: WorkItemState) =>
    http<Incident[]>(`/incidents${state ? `?state=${state}` : ""}`),
  getIncident: (id: string) => http<IncidentDetail>(`/incidents/${id}`),
  submitRCA: (id: string, rca: Omit<RCA, "id" | "submitted_at">) =>
    http(`/incidents/${id}/rca`, { method: "POST", body: JSON.stringify(rca) }),
  transitionState: (id: string, target: WorkItemState, note = "") =>
    http(`/incidents/${id}/state`, {
      method: "PATCH",
      body: JSON.stringify({ target, note }),
    }),
  metrics: () => http<MetricsSnapshot>("/metrics/snapshot"),
  liveStreamUrl: () => `${API_BASE}/incidents/stream/live`,
};
