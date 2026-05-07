import { Link, Route, Routes } from "react-router-dom";
import { LiveFeed } from "./pages/LiveFeed";
import { IncidentDetail } from "./pages/IncidentDetail";
import { useMetrics } from "./hooks/useMetrics";

export default function App() {
  const m = useMetrics();
  return (
    <div className="app">
      <nav className="nav">
        <Link to="/" style={{ color: "inherit" }}>
          <h1>IMS · Incident Management System</h1>
        </Link>
        <div className="stats">
          <span>
            in <b>{m?.process.signals_in ?? 0}</b>
          </span>
          <span>
            processed <b>{m?.process.signals_processed ?? 0}</b>
          </span>
          <span>
            dropped <b>{m?.process.signals_dropped ?? 0}</b>
          </span>
          <span>
            qdepth <b>{m?.process.queue_depth ?? 0}</b>
          </span>
          <span>
            wi created <b>{m?.process.work_items_created ?? 0}</b>
          </span>
          <span>
            wi closed <b>{m?.process.work_items_closed ?? 0}</b>
          </span>
        </div>
      </nav>
      <Routes>
        <Route path="/" element={<LiveFeed />} />
        <Route path="/incidents/:id" element={<IncidentDetail />} />
      </Routes>
    </div>
  );
}
