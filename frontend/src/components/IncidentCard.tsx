import { Link } from "react-router-dom";
import { Incident } from "../api/client";

export function IncidentCard({ incident }: { incident: Incident }) {
  const ts = new Date(incident.last_signal_at).toLocaleTimeString();
  return (
    <Link to={`/incidents/${incident.id}`} style={{ textDecoration: "none", color: "inherit" }}>
      <div className="card">
        <div className="row">
          <span className={`badge ${incident.severity}`}>{incident.severity}</span>
          <span className={`state ${incident.state}`}>{incident.state}</span>
        </div>
        <div className="title">{incident.title}</div>
        <div className="meta">
          {incident.component_class} · {incident.component_id}
        </div>
        <div className="meta" style={{ marginTop: 8 }}>
          {incident.signal_count} signals · last @ {ts}
        </div>
      </div>
    </Link>
  );
}
