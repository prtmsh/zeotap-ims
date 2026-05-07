import { Signal } from "../api/client";

export function SignalsList({ signals }: { signals: Signal[] }) {
  if (!signals.length) {
    return <div className="empty">No raw signals yet.</div>;
  }
  return (
    <div className="signals">
      {signals.map((s) => (
        <div key={s.signal_id} className={`signal ${s.severity}`}>
          <div style={{ display: "flex", justifyContent: "space-between" }}>
            <strong>{s.component_id}</strong>
            <span className="ts">{new Date(s.ts).toLocaleTimeString()}</span>
          </div>
          <div>{s.message || "(no message)"}</div>
          {s.metric && (
            <div className="ts">
              {s.metric} = {s.value}
            </div>
          )}
        </div>
      ))}
    </div>
  );
}
