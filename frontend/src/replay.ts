import type { LiveVessel } from "./types";

/** [timeMs, lat, lon, cogDeg, headingDeg, sogKn] */
export type TrackPoint = [number, number, number, number | null, number | null, number | null];

export interface Track {
  mmsi: string;
  points: TrackPoint[];
}

export interface Tracks {
  fromMs: number;
  toMs: number;
  tracks: Track[];
}

const HOLD_AFTER_LAST_MS = 5 * 60_000;
const TRAIL_MS = 20 * 60_000;

function bearing(a: TrackPoint, b: TrackPoint): number {
  const toRad = Math.PI / 180;
  const y = Math.sin((b[2] - a[2]) * toRad) * Math.cos(b[1] * toRad);
  const x = Math.cos(a[1] * toRad) * Math.sin(b[1] * toRad) - Math.sin(a[1] * toRad) * Math.cos(b[1] * toRad) * Math.cos((b[2] - a[2]) * toRad);
  return ((Math.atan2(y, x) / toRad) + 360) % 360;
}

/** Index of the last point at or before t, or -1. */
function indexAt(points: TrackPoint[], t: number): number {
  let lo = 0;
  let hi = points.length - 1;
  if (t < points[0][0]) return -1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (points[mid][0] <= t) lo = mid;
    else hi = mid - 1;
  }
  return lo;
}

interface Placed {
  lon: number;
  lat: number;
  rotation: number;
  moving: boolean;
}

function placeAt(points: TrackPoint[], t: number): Placed | null {
  const i = indexAt(points, t);
  if (i < 0) return null;
  const a = points[i];
  if (i === points.length - 1) {
    if (t - a[0] > HOLD_AFTER_LAST_MS) return null;
    return { lon: a[2], lat: a[1], rotation: a[4] ?? a[3] ?? 0, moving: (a[5] ?? 0) >= 0.5 && (a[4] ?? a[3]) != null };
  }
  const b = points[i + 1];
  const f = (t - a[0]) / (b[0] - a[0]);
  const lat = a[1] + (b[1] - a[1]) * f;
  const lon = a[2] + (b[2] - a[2]) * f;
  const moved = a[1] !== b[1] || a[2] !== b[2];
  const rotation = a[4] ?? a[3] ?? (moved ? bearing(a, b) : 0);
  return { lon, lat, rotation, moving: (a[5] ?? 0) >= 0.5 || moved };
}

export function replayFeatures(
  tracks: Track[],
  t: number,
  live: Map<string, LiveVessel>,
  listedOnly: boolean,
): { vessels: GeoJSON.FeatureCollection; trails: GeoJSON.FeatureCollection } {
  const vessels: GeoJSON.Feature[] = [];
  const trails: GeoJSON.Feature[] = [];
  for (const track of tracks) {
    const v = live.get(track.mmsi);
    const status = v?.status ?? "NONE";
    if (listedOnly && status === "NONE") continue;
    const placed = placeAt(track.points, t);
    if (!placed) continue;
    vessels.push({
      type: "Feature",
      geometry: { type: "Point", coordinates: [placed.lon, placed.lat] },
      properties: {
        mmsi: track.mmsi,
        status,
        rotation: placed.rotation,
        moving: placed.moving,
        label: status === "NONE" ? "" : (v?.name ?? track.mmsi),
        rank: status === "SANCTIONED" ? 2 : status === "SHADOW_FLEET" ? 1 : 0,
      },
    });
    if (placed.moving) {
      const coords: [number, number][] = [];
      for (const p of track.points) {
        if (p[0] > t) break;
        if (p[0] >= t - TRAIL_MS) coords.push([p[2], p[1]]);
      }
      coords.push([placed.lon, placed.lat]);
      if (coords.length >= 2) {
        trails.push({ type: "Feature", geometry: { type: "LineString", coordinates: coords }, properties: { status } });
      }
    }
  }
  return {
    vessels: { type: "FeatureCollection", features: vessels },
    trails: { type: "FeatureCollection", features: trails },
  };
}
