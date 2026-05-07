import { useState } from "react";
import { api, IncidentDetail } from "../api/client";

const CATEGORIES = [
  "DB_OUTAGE",
  "DEPLOY_REGRESSION",
  "CAPACITY",
  "DEPENDENCY_FAILURE",
  "CONFIG_DRIFT",
  "NETWORK",
  "DATA_CORRUPTION",
  "UNKNOWN",
];

interface Props {
  incident: IncidentDetail;
  onSaved: () => void;
}

function toLocalInput(d: string | Date | null) {
  const date = d ? new Date(d) : new Date();
  const off = date.getTimezoneOffset();
  const local = new Date(date.getTime() - off * 60000);
  return local.toISOString().slice(0, 16);
}

export function RCAForm({ incident, onSaved }: Props) {
  const existing = incident.rca;
  const [startedAt, setStartedAt] = useState(
    toLocalInput(existing?.started_at ?? incident.first_signal_at),
  );
  const [endedAt, setEndedAt] = useState(toLocalInput(existing?.ended_at ?? new Date()));
  const [category, setCategory] = useState(existing?.root_cause_category ?? CATEGORIES[0]);
  const [fix, setFix] = useState(existing?.fix_applied ?? "");
  const [prevention, setPrevention] = useState(existing?.prevention_steps ?? "");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<string | null>(null);
  const [ok, setOk] = useState<string | null>(null);

  const submit = async (then?: "RESOLVED" | "CLOSED") => {
    setBusy(true);
    setErr(null);
    setOk(null);
    try {
      await api.submitRCA(incident.id, {
        started_at: new Date(startedAt).toISOString(),
        ended_at: new Date(endedAt).toISOString(),
        root_cause_category: category,
        fix_applied: fix,
        prevention_steps: prevention,
      });
      if (then) {
        await api.transitionState(incident.id, then, "from RCA form");
      }
      setOk("Saved.");
      onSaved();
    } catch (e) {
      setErr((e as Error).message);
    } finally {
      setBusy(false);
    }
  };

  const fieldsValid = fix.trim() && prevention.trim() && new Date(endedAt) >= new Date(startedAt);

  return (
    <div>
      {err && <div className="banner error">{err}</div>}
      {ok && <div className="banner success">{ok}</div>}

      <div className="field">
        <label>Incident start</label>
        <input
          type="datetime-local"
          value={startedAt}
          onChange={(e) => setStartedAt(e.target.value)}
        />
      </div>
      <div className="field">
        <label>Incident end</label>
        <input
          type="datetime-local"
          value={endedAt}
          onChange={(e) => setEndedAt(e.target.value)}
        />
      </div>
      <div className="field">
        <label>Root cause category</label>
        <select value={category} onChange={(e) => setCategory(e.target.value)}>
          {CATEGORIES.map((c) => (
            <option key={c} value={c}>
              {c}
            </option>
          ))}
        </select>
      </div>
      <div className="field">
        <label>Fix applied</label>
        <textarea value={fix} onChange={(e) => setFix(e.target.value)} placeholder="What did we do to stop the bleeding?" />
      </div>
      <div className="field">
        <label>Prevention steps</label>
        <textarea
          value={prevention}
          onChange={(e) => setPrevention(e.target.value)}
          placeholder="What changes will keep this from happening again?"
        />
      </div>

      <div className="actions">
        <button className="btn secondary" disabled={!fieldsValid || busy} onClick={() => submit()}>
          Save RCA
        </button>
        {incident.state !== "CLOSED" && (
          <button
            className="btn success"
            disabled={!fieldsValid || busy}
            onClick={() => submit("CLOSED")}
            title="Saves RCA and closes the incident in one action"
          >
            Save & Close incident
          </button>
        )}
      </div>
    </div>
  );
}
