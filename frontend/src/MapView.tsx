import { useEffect, useRef } from "react";
import maplibregl, { type GeoJSONSource, type Map as MlMap } from "maplibre-gl";
import type { LiveVessel, MaritimeEvent } from "./types";
import { replayFeatures, type Track } from "./replay";


const STYLE_URL = "https://tiles.openfreemap.org/styles/positron";
const REGION: [[number, number], [number, number]] = [[22.5, 59.0], [30.5, 60.8]];
const MAX_PROJECTION_MS = 3 * 60_000;
const FRAME_MS = 100;
const EASE = 0.15;

const COLORS = {
  vessel: "#4c5863",
  water: "#dfe7ea",
  sanctioned: "#a8322d",
  shadow: "#b5791f",
  primary: "#1d4e63",
  surface: "#fbfaf7",
};

interface Props {
  vessels: Map<string, LiveVessel>;
  events: MaritimeEvent[];
  selected: string | null;
  listedOnly: boolean;
  onSelect: (mmsi: string) => void;
  focus: { lat: number; lon: number; key: number } | null;
  replay: { tracks: Track[]; clock: React.RefObject<number> } | null;
}

const EMPTY: GeoJSON.FeatureCollection = { type: "FeatureCollection", features: [] };

function arrowIcon(): ImageData {
  const size = 48;
  const c = document.createElement("canvas");
  c.width = c.height = size;
  const ctx = c.getContext("2d")!;
  ctx.fillStyle = "#000";
  ctx.beginPath();
  ctx.moveTo(24, 4);
  ctx.lineTo(38, 42);
  ctx.lineTo(24, 34);
  ctx.lineTo(10, 42);
  ctx.closePath();
  ctx.fill();
  return ctx.getImageData(0, 0, size, size);
}

function dotIcon(): ImageData {
  const size = 48;
  const c = document.createElement("canvas");
  c.width = c.height = size;
  const ctx = c.getContext("2d")!;
  ctx.fillStyle = "#000";
  ctx.beginPath();
  ctx.arc(24, 24, 11, 0, Math.PI * 2);
  ctx.fill();
  return ctx.getImageData(0, 0, size, size);
}

/** Where the vessel should be now, projecting its last report forward along course at reported speed, for at most 3 minutes. */
function projected(v: LiveVessel, now: number): [number, number] {
  if (v.sogKn == null || v.sogKn < 0.5 || v.cogDeg == null) return [v.lon, v.lat];
  const elapsed = Math.min(Math.max(now - v.lastSeenMs, 0), MAX_PROJECTION_MS);
  const nm = v.sogKn * (elapsed / 3_600_000);
  const course = (v.cogDeg * Math.PI) / 180;
  const lat = v.lat + (nm * Math.cos(course)) / 60;
  const lon = v.lon + (nm * Math.sin(course)) / (60 * Math.cos((v.lat * Math.PI) / 180));
  return [lon, lat];
}

function vesselFeatures(
  vessels: Map<string, LiveVessel>,
  listedOnly: boolean,
  shown: Map<string, [number, number]>,
  animate: boolean,
): GeoJSON.FeatureCollection {
  const now = Date.now();
  const features: GeoJSON.Feature[] = [];
  for (const v of vessels.values()) {
    if (listedOnly && v.status === "NONE") continue;
    const rotation = v.headingDeg ?? v.cogDeg;
    const moving = (v.sogKn ?? 0) >= 0.5 && rotation != null;
    const target: [number, number] = animate ? projected(v, now) : [v.lon, v.lat];
    const prev = shown.get(v.mmsi);
    const pos: [number, number] = prev && animate
      ? [prev[0] + (target[0] - prev[0]) * EASE, prev[1] + (target[1] - prev[1]) * EASE]
      : target;
    shown.set(v.mmsi, pos);
    features.push({
      type: "Feature",
      geometry: { type: "Point", coordinates: pos },
      properties: {
        mmsi: v.mmsi,
        status: v.status,
        rotation: rotation ?? 0,
        moving,
        label: v.status === "NONE" ? "" : (v.name ?? v.mmsi),
        rank: v.status === "SANCTIONED" ? 2 : v.status === "SHADOW_FLEET" ? 1 : 0,
      },
    });
  }
  return { type: "FeatureCollection", features };
}

function gapFeatures(events: MaritimeEvent[]): GeoJSON.FeatureCollection {
  return {
    type: "FeatureCollection",
    features: events
      .filter((e) => e.type === "AIS_GAP")
      .map((e) => ({
        type: "Feature" as const,
        geometry: { type: "Point" as const, coordinates: [e.lon, e.lat] },
        properties: { eventId: e.eventId, open: e.endMs == null, mmsi: e.mmsi },
      })),
  };
}

export function MapView({ vessels, events, selected, listedOnly, onSelect, focus, replay }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<MlMap | null>(null);
  const ready = useRef(false);
  const latest = useRef({ vessels, events, listedOnly, selected, replay });
  latest.current = { vessels, events, listedOnly, selected, replay };
  const selectRef = useRef(onSelect);
  selectRef.current = onSelect;
  const shown = useRef(new Map<string, [number, number]>());

  useEffect(() => {
    const m = new maplibregl.Map({
      container: container.current!,
      style: STYLE_URL,
      bounds: REGION,
      fitBoundsOptions: { padding: 32 },
      attributionControl: false,
    });
    m.addControl(new maplibregl.AttributionControl({ compact: true }), "top-right");
    map.current = m;
    m.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-left");

    m.on("load", () => {
      for (const layer of m.getStyle().layers) {
        if (layer.id === "water" && layer.type === "fill") m.setPaintProperty(layer.id, "fill-color", COLORS.water);
      }
      m.addImage("vessel-moving", arrowIcon(), { sdf: true, pixelRatio: 2 });
      m.addImage("vessel-stopped", dotIcon(), { sdf: true, pixelRatio: 2 });

      m.addSource("gaps", { type: "geojson", data: gapFeatures(latest.current.events) });
      m.addSource("vessels", { type: "geojson", data: vesselFeatures(latest.current.vessels, latest.current.listedOnly, shown.current, false) });

      m.addSource("trails", { type: "geojson", data: EMPTY });
      m.addLayer({
        id: "trails",
        type: "line",
        source: "trails",
        layout: { "line-cap": "round", "line-join": "round" },
        paint: {
          "line-color": ["match", ["get", "status"], "SANCTIONED", COLORS.sanctioned, "SHADOW_FLEET", COLORS.shadow, COLORS.vessel],
          "line-width": 1.5,
          "line-opacity": 0.45,
        },
      });

      m.addLayer({
        id: "gaps",
        type: "circle",
        source: "gaps",
        paint: {
          "circle-radius": 7,
          "circle-color": COLORS.surface,
          "circle-stroke-color": COLORS.primary,
          "circle-stroke-width": ["case", ["get", "open"], 2, 1],
          "circle-opacity": 0.9,
        },
      });

      m.addLayer({
        id: "selected",
        type: "circle",
        source: "vessels",
        filter: ["==", ["get", "mmsi"], ""],
        paint: {
          "circle-radius": 15,
          "circle-opacity": 0,
          "circle-stroke-color": COLORS.primary,
          "circle-stroke-width": 2,
        },
      });

      m.addLayer({
        id: "vessels",
        type: "symbol",
        source: "vessels",
        layout: {
          "icon-image": ["case", ["get", "moving"], "vessel-moving", "vessel-stopped"],
          "icon-rotate": ["get", "rotation"],
          "icon-rotation-alignment": "map",
          "icon-allow-overlap": true,
          "icon-ignore-placement": true,
          "icon-size": ["match", ["get", "status"], "NONE", 0.55, 0.8],
          "symbol-sort-key": ["get", "rank"],
          "text-field": ["get", "label"],
          "text-font": ["Noto Sans Regular"],
          "text-size": 11,
          "text-offset": [0, 1.3],
          "text-anchor": "top",
          "text-optional": true,
        },
        paint: {
          "icon-color": ["match", ["get", "status"], "SANCTIONED", COLORS.sanctioned, "SHADOW_FLEET", COLORS.shadow, COLORS.vessel],
          "text-color": ["match", ["get", "status"], "SANCTIONED", COLORS.sanctioned, COLORS.shadow],
          "text-halo-color": COLORS.surface,
          "text-halo-width": 1.5,
        },
      });

      for (const layer of ["vessels", "gaps"]) {
        m.on("click", layer, (e) => {
          const mmsi = e.features?.[0]?.properties?.mmsi as string | undefined;
          if (mmsi) selectRef.current(mmsi);
        });
        m.on("mouseenter", layer, () => (m.getCanvas().style.cursor = "pointer"));
        m.on("mouseleave", layer, () => (m.getCanvas().style.cursor = ""));
      }
      ready.current = true;
      m.setFilter("selected", ["==", ["get", "mmsi"], latest.current.selected ?? ""]);
    });

    return () => {
      ready.current = false;
      m.remove();
    };
  }, []);

  useEffect(() => {
    if (replay) return;
    const animate = !window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    if (ready.current) (map.current!.getSource("trails") as GeoJSONSource).setData(EMPTY);
    shown.current.clear();
    const timer = window.setInterval(() => {
      if (!ready.current || document.hidden) return;
      const { vessels: vs, listedOnly: lo } = latest.current;
      for (const mmsi of shown.current.keys()) if (!vs.has(mmsi)) shown.current.delete(mmsi);
      (map.current!.getSource("vessels") as GeoJSONSource).setData(vesselFeatures(vs, lo, shown.current, animate));
    }, animate ? FRAME_MS : 1000);
    return () => window.clearInterval(timer);
  }, [replay]);

  useEffect(() => {
    if (!replay) return;
    let frame = 0;
    let last = 0;
    const draw = (now: number) => {
      frame = requestAnimationFrame(draw);
      if (!ready.current || now - last < 33) return;
      last = now;
      const { vessels: vs, listedOnly: lo } = latest.current;
      const f = replayFeatures(replay.tracks, replay.clock.current, vs, lo);
      (map.current!.getSource("vessels") as GeoJSONSource).setData(f.vessels);
      (map.current!.getSource("trails") as GeoJSONSource).setData(f.trails);
    };
    frame = requestAnimationFrame(draw);
    return () => cancelAnimationFrame(frame);
  }, [replay]);

  useEffect(() => {
    if (!ready.current) return;
    (map.current!.getSource("gaps") as GeoJSONSource).setData(gapFeatures(events));
  }, [events]);

  useEffect(() => {
    if (!ready.current) return;
    map.current!.setFilter("selected", ["==", ["get", "mmsi"], selected ?? ""]);
  }, [selected]);

  useEffect(() => {
    if (!focus || !map.current) return;
    map.current.easeTo({ center: [focus.lon, focus.lat], zoom: Math.max(map.current.getZoom(), 9), duration: 600 });
  }, [focus]);

  return <div ref={container} className="map" />;
}
