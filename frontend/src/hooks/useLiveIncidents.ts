import { useEffect, useRef, useState } from "react";
import { api, Incident } from "../api/client";

const SEV_ORDER: Record<Incident["severity"], number> = { P0: 4, P1: 3, P2: 2, P3: 1 };

export function useLiveIncidents() {
  const [incidents, setIncidents] = useState<Incident[]>([]);
  const [connected, setConnected] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const sseRef = useRef<EventSource | null>(null);
  const pollRef = useRef<number | null>(null);

  // Initial load + SSE subscription. Falls back to polling on disconnect.
  useEffect(() => {
    let cancelled = false;

    const sortAndSet = (arr: Incident[]) => {
      const sorted = [...arr].sort((a, b) => {
        const s = SEV_ORDER[b.severity] - SEV_ORDER[a.severity];
        if (s !== 0) return s;
        return new Date(b.last_signal_at).getTime() - new Date(a.last_signal_at).getTime();
      });
      setIncidents(sorted);
    };

    const startPolling = () => {
      if (pollRef.current) return;
      pollRef.current = window.setInterval(async () => {
        try {
          const data = await api.listIncidents();
          if (!cancelled) sortAndSet(data as Incident[]);
        } catch (e) {
          if (!cancelled) setError((e as Error).message);
        }
      }, 5000);
    };

    const stopPolling = () => {
      if (pollRef.current) {
        clearInterval(pollRef.current);
        pollRef.current = null;
      }
    };

    api.listIncidents()
      .then((d) => !cancelled && sortAndSet(d as Incident[]))
      .catch((e) => !cancelled && setError(e.message));

    try {
      const es = new EventSource(api.liveStreamUrl());
      sseRef.current = es;

      es.addEventListener("snapshot", (ev) => {
        try {
          const data = JSON.parse((ev as MessageEvent).data);
          sortAndSet(data as Incident[]);
        } catch {}
      });

      es.addEventListener("update", () => {
        // any update: refetch the list (cheap; goes to Redis hot path).
        api
          .listIncidents()
          .then((d) => !cancelled && sortAndSet(d as Incident[]))
          .catch(() => {});
      });

      es.onopen = () => {
        setConnected(true);
        stopPolling();
        setError(null);
      };
      es.onerror = () => {
        setConnected(false);
        startPolling();
      };
    } catch {
      startPolling();
    }

    return () => {
      cancelled = true;
      stopPolling();
      sseRef.current?.close();
    };
  }, []);

  return { incidents, connected, error };
}
