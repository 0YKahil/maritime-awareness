import { useEffect, useRef, useState } from "react";
import type { LiveStats, LiveUpdate, LiveVessel, MaritimeEvent, Snapshot } from "./types";

const MAX_EVENTS = 500;
const RETRY_MS = 5000;

export type Connection = "loading" | "live" | "reconnecting" | "unreachable";

export interface LiveData {
  vessels: Map<string, LiveVessel>;
  events: MaritimeEvent[];
  stats: LiveStats | null;
  connection: Connection;
}

function mergeEvents(current: MaritimeEvent[], incoming: MaritimeEvent[]): MaritimeEvent[] {
  if (incoming.length === 0) return current;
  const byId = new Map(current.map((e) => [e.eventId, e]));
  for (const e of incoming) byId.set(e.eventId, e);
  const time = (e: MaritimeEvent) => e.endMs ?? e.startMs;
  return [...byId.values()].sort((a, b) => time(b) - time(a)).slice(0, MAX_EVENTS);
}

export function useLive(): LiveData {
  const [data, setData] = useState<LiveData>({ vessels: new Map(), events: [], stats: null, connection: "loading" });
  const source = useRef<EventSource | null>(null);

  useEffect(() => {
    let cancelled = false;
    let retry: number | undefined;

    async function loadSnapshot(): Promise<boolean> {
      try {
        const res = await fetch("/api/snapshot");
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const snap: Snapshot = await res.json();
        if (cancelled) return false;
        setData({
          vessels: new Map(snap.vessels.map((v) => [v.mmsi, v])),
          events: mergeEvents([], snap.events),
          stats: snap.stats,
          connection: "live",
        });
        return true;
      } catch {
        if (!cancelled) setData((d) => ({ ...d, connection: "unreachable" }));
        return false;
      }
    }

    function openStream() {
      const es = new EventSource("/api/stream");
      source.current = es;
      let dropped = false;
      es.addEventListener("update", (msg) => {
        const update: LiveUpdate = JSON.parse((msg as MessageEvent).data);
        setData((d) => {
          const vessels = new Map(d.vessels);
          for (const v of update.vessels) vessels.set(v.mmsi, v);
          for (const m of update.removed) vessels.delete(m);
          return { vessels, events: mergeEvents(d.events, update.events), stats: update.stats, connection: "live" };
        });
      });
      es.onerror = () => {
        dropped = true;
        setData((d) => ({ ...d, connection: "reconnecting" }));
      };
      es.onopen = () => {
        if (dropped) {
          dropped = false;
          void loadSnapshot();
        }
      };
    }

    async function start() {
      if (await loadSnapshot()) {
        openStream();
      } else if (!cancelled) {
        retry = window.setTimeout(start, RETRY_MS);
      }
    }

    void start();
    return () => {
      cancelled = true;
      window.clearTimeout(retry);
      source.current?.close();
    };
  }, []);

  return data;
}
