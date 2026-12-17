import type { LiveVessel, MaritimeEvent, SanctionsMatch } from "./types";

export function shipTypeLabel(type: number | null): string {
  if (type == null) return "Unknown type";
  if (type === 30) return "Fishing";
  if (type === 31 || type === 32 || type === 52) return "Tug";
  if (type === 33) return "Dredger";
  if (type === 34) return "Diving operations";
  if (type === 35) return "Military";
  if (type === 36) return "Sailing";
  if (type === 37) return "Pleasure craft";
  if (type >= 40 && type <= 49) return "High-speed craft";
  if (type === 50) return "Pilot vessel";
  if (type === 51) return "Search and rescue";
  if (type === 53) return "Port tender";
  if (type === 54) return "Anti-pollution";
  if (type === 55) return "Law enforcement";
  if (type === 58) return "Medical transport";
  if (type >= 20 && type <= 29) return "Wing in ground";
  if (type >= 60 && type <= 69) return "Passenger";
  if (type >= 70 && type <= 79) return "Cargo";
  if (type >= 80 && type <= 89) return "Tanker";
  return `Other (${type})`;
}

const NAV_STATUS: Record<number, string> = {
  0: "Under way using engine",
  1: "At anchor",
  2: "Not under command",
  3: "Restricted manoeuvrability",
  4: "Constrained by draught",
  5: "Moored",
  6: "Aground",
  7: "Engaged in fishing",
  8: "Under way sailing",
  11: "Towing astern",
  12: "Pushing ahead or towing alongside",
  14: "AIS-SART active",
};

export function navStatusLabel(status: number | null): string | null {
  return status == null ? null : (NAV_STATUS[status] ?? null);
}

export function vesselLabel(v: Pick<LiveVessel, "name" | "mmsi">): string {
  return v.name ?? `MMSI ${v.mmsi}`;
}

export function utcTime(ms: number): string {
  const d = new Date(ms);
  return `${String(d.getUTCHours()).padStart(2, "0")}:${String(d.getUTCMinutes()).padStart(2, "0")}`;
}

export function utcDateTime(ms: number): string {
  const d = new Date(ms);
  const date = d.toISOString().slice(0, 10);
  return `${date} ${utcTime(ms)} UTC`;
}

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export function utcShort(ms: number): string {
  const d = new Date(ms);
  return `${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]} ${utcTime(ms)}`;
}

export function ago(ms: number, now = Date.now()): string {
  const s = Math.max(0, Math.round((now - ms) / 1000));
  if (s < 60) return `${s} s ago`;
  const m = Math.round(s / 60);
  if (m < 60) return `${m} min ago`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h} h ${m % 60} min ago`;
  return `${Math.floor(h / 24)} d ${h % 24} h ago`;
}

export function knots(v: number | null): string {
  return v == null ? "Not reported" : `${v.toFixed(1)} kn`;
}

const COMPASS = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"];

export function degrees(v: number | null): string {
  if (v == null) return "Not reported";
  return `${Math.round(v)}° ${COMPASS[Math.round(v / 45) % 8]}`;
}

export const EVENT_LABEL: Record<string, string> = {
  SANCTIONED_VESSEL_SEEN: "Sanctioned vessel",
  SHADOW_FLEET_VESSEL_SEEN: "Shadow fleet vessel",
  AIS_GAP: "AIS gap",
  IDENTITY_CHANGE: "Identity change",
};

/** The event explanation without the raw list ids, which the vessel panel shows in readable form. */
export function eventSummary(e: MaritimeEvent): string {
  const cut = e.explanation.indexOf("; lists: ");
  if (cut < 0) return e.explanation;
  const count = e.explanation.slice(cut + 9).split(",").length;
  return `${e.explanation.slice(0, cut)} · on ${count} ${count === 1 ? "list" : "lists"}`;
}

export function eventLabel(e: MaritimeEvent): string {
  if (e.type === "AIS_GAP") return e.endMs == null ? "AIS gap, still silent" : "AIS gap, reappeared";
  return EVENT_LABEL[e.type] ?? e.type;
}

export function eventTone(type: string): "danger" | "accent" | "primary" | "neutral" {
  if (type === "SANCTIONED_VESSEL_SEEN") return "danger";
  if (type === "SHADOW_FLEET_VESSEL_SEEN") return "accent";
  if (type === "AIS_GAP") return "primary";
  return "neutral";
}

export function datasetLabel(id: string): string {
  const known: Record<string, string> = {
    us_ofac_sdn: "US OFAC SDN",
    eu_journal_sanctions: "EU Official Journal",
    eu_sanctions_map: "EU Sanctions Map",
    gb_fcdo_sanctions: "UK FCDO",
    ca_dfatd_sema_sanctions: "Canada SEMA",
    ch_seco_sanctions: "Switzerland SECO",
    ua_war_sanctions: "Ukraine War & Sanctions",
    un_sc_sanctions: "UN Security Council",
    au_dfat_sanctions: "Australia DFAT",
    nz_russia_sanctions: "New Zealand",
    jp_mof_sanctions: "Japan MOF",
  };
  return known[id] ?? id.replace(/_/g, " ");
}

export interface Listing {
  name: string;
  method: SanctionsMatch["method"];
  confidence: number;
  datasets: string[];
  url: string | null;
}

/** OpenSanctions has one entry per source list; group entries for the same ship and method into one listing. */
export function groupListings(matches: SanctionsMatch[]): Listing[] {
  const groups = new Map<string, Listing>();
  for (const m of matches) {
    const name = m.entryName ?? m.entityId;
    const key = `${name.toUpperCase()}|${m.method}`;
    const g = groups.get(key);
    if (g) {
      for (const d of m.datasets) if (!g.datasets.includes(d)) g.datasets.push(d);
      g.confidence = Math.max(g.confidence, m.confidence);
    } else {
      groups.set(key, { name, method: m.method, confidence: m.confidence, datasets: [...m.datasets], url: m.url });
    }
  }
  return [...groups.values()];
}
