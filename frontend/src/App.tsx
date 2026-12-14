import { useCallback, useEffect, useMemo, useState } from "react";
import { useLive } from "./useLive";
import { Header } from "./Header";
import { MapView } from "./MapView";
import { Overview } from "./Overview";
import { EventList } from "./EventList";
import { VesselPanel } from "./VesselPanel";
import { ReplayBar } from "./ReplayBar";
import { useReplay } from "./useReplay";
import type { MaritimeEvent } from "./types";

export function App() {
  const live = useLive();
  const replay = useReplay();
  const replayInput = useMemo(
    () => (replay.tracks && replay.status !== "off" ? { tracks: replay.tracks.tracks, clock: replay.clock } : null),
    [replay.tracks, replay.status === "off", replay.clock],
  );
  const [selected, setSelected] = useState<string | null>(null);
  const [listedOnly, setListedOnly] = useState(() => localStorage.getItem("listedOnly") === "true");
  const [focus, setFocus] = useState<{ lat: number; lon: number; key: number } | null>(null);

  const select = useCallback((mmsi: string) => setSelected(mmsi), []);

  useEffect(() => {
    localStorage.setItem("listedOnly", String(listedOnly));
  }, [listedOnly]);

  const sanctioned = live.stats?.sanctionedInView ?? 0;
  useEffect(() => {
    document.title = sanctioned > 0 ? `(${sanctioned}) Maritime Awareness · Gulf of Finland` : "Maritime Awareness · Gulf of Finland";
  }, [sanctioned]);

  useEffect(() => {
    if (!selected) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setSelected(null);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [selected]);

  const selectEvent = (e: MaritimeEvent) => {
    const v = live.vessels.get(e.mmsi);
    setSelected(e.mmsi);
    const lat = v?.lat ?? e.lat;
    const lon = v?.lon ?? e.lon;
    if (lat !== 0 || lon !== 0) setFocus({ lat, lon, key: Date.now() });
  };

  const empty = live.connection === "live" && live.vessels.size === 0;

  return (
    <div className="app">
      <Header stats={live.stats} connection={live.connection} />
      <main className="main">
        <div className="map-wrap">
          <MapView
            vessels={live.vessels}
            events={live.events}
            selected={selected}
            listedOnly={listedOnly}
            onSelect={select}
            focus={focus}
            replay={replayInput}
          />
          {empty && (
            <div className="map-notice">
              No vessel positions in the last 30 minutes. Check that the ingestor and the Flink jobs are running.
            </div>
          )}
          <ReplayBar replay={replay} />
          <div className="legend" aria-label="Map legend">
            <span><i className="swatch swatch-danger" />Sanctioned</span>
            <span><i className="swatch swatch-accent" />Shadow fleet</span>
            <span><i className="swatch swatch-vessel" />Other vessel</span>
            <span><i className="swatch swatch-gap" />AIS gap</span>
          </div>
        </div>
        <aside className="sidebar">
          {selected ? (
            <VesselPanel mmsi={selected} live={live.vessels.get(selected)} onClose={() => setSelected(null)} />
          ) : (
            <>
              <Overview stats={live.stats} listedOnly={listedOnly} onListedOnly={setListedOnly} />
              <EventList events={live.events} loading={live.connection === "loading"} onSelect={selectEvent} />
            </>
          )}
        </aside>
      </main>
    </div>
  );
}
