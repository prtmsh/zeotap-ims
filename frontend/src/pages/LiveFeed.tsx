import { useLiveIncidents } from "../hooks/useLiveIncidents";
import { IncidentCard } from "../components/IncidentCard";

export function LiveFeed() {
  const { incidents, connected, error } = useLiveIncidents();
  const active = incidents.filter((i) => i.state !== "CLOSED");
  const closed = incidents.filter((i) => i.state === "CLOSED");

  return (
    <div className="container">
      <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}>
        <h2 style={{ margin: 0 }}>
          <span className={`live-dot ${connected ? "" : "off"}`} />
          Active incidents ({active.length})
        </h2>
      </div>

      {error && <div className="banner error">{error}</div>}

      {!active.length ? (
        <div className="empty">All clear. Nothing active.</div>
      ) : (
        <div className="grid" style={{ marginTop: 16 }}>
          {active.map((i) => (
            <IncidentCard key={i.id} incident={i} />
          ))}
        </div>
      )}

      {closed.length > 0 && (
        <>
          <h3 style={{ marginTop: 32, color: "var(--muted)" }}>Recently closed</h3>
          <div className="grid">
            {closed.map((i) => (
              <IncidentCard key={i.id} incident={i} />
            ))}
          </div>
        </>
      )}
    </div>
  );
}
