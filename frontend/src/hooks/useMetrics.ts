import { useEffect, useState } from "react";
import { api, MetricsSnapshot } from "../api/client";

export function useMetrics(intervalMs = 2000) {
  const [snap, setSnap] = useState<MetricsSnapshot | null>(null);

  useEffect(() => {
    let cancelled = false;
    const tick = async () => {
      try {
        const m = await api.metrics();
        if (!cancelled) setSnap(m);
      } catch {}
    };
    tick();
    const t = window.setInterval(tick, intervalMs);
    return () => {
      cancelled = true;
      clearInterval(t);
    };
  }, [intervalMs]);

  return snap;
}
