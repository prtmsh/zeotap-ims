import { Fragment, useCallback, useEffect, useState } from "react";
import { Link, useParams } from "react-router-dom";
import { api, IncidentDetail as IncidentDetailT, WorkItemState } from "../api/client";
import { SignalsList } from "../components/SignalsList";
import { RCAForm } from "../components/RCAForm";

const NEXT_STATES: Record<WorkItemState, WorkItemState[]> = {
  OPEN: ["INVESTIGATING", "RESOLVED"],
  INVESTIGATING: ["RESOLVED", "OPEN"],
  RESOLVED: ["CLOSED", "INVESTIGATING"],
  CLOSED: [],
};

export function IncidentDetail() {
  const { id } = useParams<{ id: string }>();
  const [data, setData] = useState<IncidentDetailT | null>(null);
  const [err, setErr] = useState<string | null>(null);

  const load = useCallback(async () => {
    if (!id) return;
    try {
      const d = await api.getIncident(id);
      setData(d);
      setErr(null);
    } catch (e) {
      setErr((e as Error).message);
    }
  }, [id]);

  useEffect(() => {
    load();
    const t = window.setInterval(load, 4000);
    return () => clearInterval(t);
  }, [load]);

  const transition = async (target: WorkItemState) => {
    if (!id) return;
    try {
      await api.transitionState(id, target);
      await load();
    } catch (e) {
      setErr((e as Error).message);
    }
  };

  if (!data) {
    return (
      <div className="container">
        {err ? <div className="banner error">{err}</div> : <div className="empty">Loading…</div>}
      </div>
    );
  }

  return (
    <div className="container">
      <Link to="/" style={{ fontSize: 13 }}>← back to live feed</Link>

      <div style={{ display: "flex", alignItems: "center", gap: 12, marginTop: 8 }}>
        <h2 style={{ margin: 0 }}>{data.title}</h2>
        <span className={`badge ${data.severity}`}>{data.severity}</span>
        <span className={`state ${data.state}`}>{data.state}</span>
      </div>

      <div className="kv" style={{ marginTop: 16 }}>
        <b>Component</b>
        <span>
          {data.component_class} · {data.component_id}
        </span>
        <b>Signals</b>
        <span>{data.signal_count}</span>
        <b>First signal</b>
        <span>{new Date(data.first_signal_at).toLocaleString()}</span>
        <b>Last signal</b>
        <span>{new Date(data.last_signal_at).toLocaleString()}</span>
        {data.closed_at && (
          <>
            <b>Closed</b>
            <span>{new Date(data.closed_at).toLocaleString()}</span>
          </>
        )}
        {data.mttr_seconds != null && (
          <>
            <b>MTTR</b>
            <span>{Math.round(data.mttr_seconds)}s</span>
          </>
        )}
      </div>

      {err && <div className="banner error" style={{ marginTop: 12 }}>{err}</div>}

      <div className="actions" style={{ marginTop: 16 }}>
        {NEXT_STATES[data.state].map((target) => (
          <button
            key={target}
            className={`btn ${target === "CLOSED" ? "success" : "secondary"}`}
            onClick={() => transition(target)}
          >
            → {target}
          </button>
        ))}
      </div>

      <div className="detail" style={{ marginTop: 24 }}>
        <div className="panel">
          <h3>Raw signals (data lake)</h3>
          <SignalsList signals={data.signals} />
        </div>

        <div className="panel">
          <h3>RCA {data.rca ? "(submitted)" : "(required to close)"}</h3>
          <RCAForm incident={data} onSaved={load} />
        </div>
      </div>

      <div className="panel" style={{ marginTop: 24 }}>
        <h3>State history</h3>
        {data.transitions.length === 0 ? (
          <div className="empty">No transitions yet.</div>
        ) : (
          <div className="kv">
            {data.transitions.map((t, i) => (
              <Fragment key={i}>
                <b>{new Date(t.at).toLocaleTimeString()}</b>
                <span>
                  {t.from} → <strong>{t.to}</strong>
                  {t.note && <span style={{ color: "var(--muted)" }}> · {t.note}</span>}
                </span>
              </Fragment>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
