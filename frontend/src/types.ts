export type ListingStatus = "SANCTIONED" | "SHADOW_FLEET" | "NONE";

export interface LiveVessel {
  mmsi: string;
  vesselId: string | null;
  name: string | null;
  imo: string | null;
  callSign: string | null;
  shipType: number | null;
  flag: string | null;
  lengthM: number | null;
  lat: number;
  lon: number;
  sogKn: number | null;
  cogDeg: number | null;
  headingDeg: number | null;
  navStat: number | null;
  lastSeenMs: number;
  status: ListingStatus;
  possibleMatches: number;
}

export interface RawRef {
  topic: string;
  partition: number;
  offset: number;
}

export interface MaritimeEvent {
  eventId: string;
  type: "AIS_GAP" | "SANCTIONED_VESSEL_SEEN" | "SHADOW_FLEET_VESSEL_SEEN" | "IDENTITY_CHANGE" | string;
  mmsi: string;
  startMs: number;
  endMs: number | null;
  lat: number;
  lon: number;
  confidence: number;
  explanation: string;
  details: Record<string, unknown>;
  rawRefs: RawRef[];
}

export type FeedState = "LIVE" | "STALE" | "INGESTOR_DOWN" | "KAFKA_UNREACHABLE" | "STARTING";

export interface LiveStats {
  vesselsTracked: number;
  messagesPerSecond: number;
  sanctionedInView: number;
  shadowFleetInView: number;
  gapsLast24h: number;
  identityChangesLast24h: number;
  feed: { state: FeedState; lastMessageAgeSec: number | null; detail: string | null };
}

export interface Snapshot {
  vessels: LiveVessel[];
  events: MaritimeEvent[];
  stats: LiveStats;
}

export interface LiveUpdate {
  vessels: LiveVessel[];
  removed: string[];
  events: MaritimeEvent[];
  stats: LiveStats;
}

export interface IdentityObservation {
  mmsi: string;
  field: "NAME" | "CALL_SIGN" | "IMO";
  value: string;
  firstSeenMs: number;
  lastSeenMs: number;
}

export interface SanctionsMatch {
  entityId: string;
  method: "IMO" | "MMSI" | "NAME";
  confidence: number;
  entryName: string | null;
  sanctioned: boolean;
  shadowFleet: boolean;
  datasets: string[];
  url: string | null;
}

export interface VesselDetail {
  vessel: LiveVessel;
  identityHistory: IdentityObservation[];
  sanctionsMatches: SanctionsMatch[];
  possibleMatchIds: string[];
  events: MaritimeEvent[];
}
