import { useEffect, useState } from "react";
import { ArrowLeft, Check, Copy, ExternalLink } from "lucide-react";
import type { LiveVessel, VesselDetail } from "./types";
import { ago, datasetLabel, groupListings, degrees, eventLabel, eventSummary, eventTone, knots, navStatusLabel, shipTypeLabel, utcDateTime, utcShort, utcTime, vesselLabel } from "./format";

interface Props {
  mmsi: string;
  live: LiveVessel | undefined;
  onClose: () => void;
}

type Load = { state: "loading" } | { state: "ready"; detail: VesselDetail } | { state: "gone" } | { state: "error" };

const FIELD_LABEL = { NAME: "Name", CALL_SIGN: "Call sign", IMO: "IMO" } as const;
const FIELD_ORDER = ["NAME", "CALL_SIGN", "IMO"];

export function VesselPanel({ mmsi, live, onClose }: Props) {
  const [load, setLoad] = useState<Load>({ state: "loading" });
  const [copied, setCopied] = useState(false);

  const copyMmsi = () => {
    void navigator.clipboard.writeText(mmsi).then(() => {
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    });
  };

  useEffect(() => {
    let cancelled = false;
    setLoad({ state: "loading" });
    async function fetchDetail() {
      try {
        const res = await fetch(`/api/vessels/${mmsi}`);
        if (cancelled) return;
        if (res.status === 404) return setLoad({ state: "gone" });
        if (!res.ok) throw new Error();
        const detail: VesselDetail = await res.json();
        if (!cancelled) setLoad({ state: "ready", detail });
      } catch {
        if (!cancelled) setLoad({ state: "error" });
      }
    }
    void fetchDetail();
    const timer = window.setInterval(fetchDetail, 10_000);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [mmsi]);

  const detail = load.state === "ready" ? load.detail : null;
  const v = live ?? detail?.vessel;

  return (
    <div className="panel">
      <button className="back" onClick={onClose}>
        <ArrowLeft size={16} strokeWidth={1.75} aria-hidden /> All vessels
      </button>

      {!v ? (
        <section className="section">
          <p className="muted">
            {load.state === "gone"
              ? "This vessel hasn't reported a position in the last 30 minutes."
              : load.state === "error"
                ? "Couldn't load this vessel. Check that the API is running."
                : "Loading vessel"}
          </p>
        </section>
      ) : (
        <>
          <section className="section">
            <h1 className="vessel-name">{vesselLabel(v)}</h1>
            <p className={`vessel-status tone-${v.status === "SANCTIONED" ? "danger" : v.status === "SHADOW_FLEET" ? "accent" : "neutral"}`}>
              {v.status === "SANCTIONED"
                ? "On sanctions lists"
                : v.status === "SHADOW_FLEET"
                  ? "Listed as a shadow fleet vessel"
                  : v.possibleMatches > 0
                    ? `Not listed · ${v.possibleMatches} possible name ${v.possibleMatches === 1 ? "match" : "matches"}, unconfirmed`
                    : "Not on any list"}
            </p>
            <dl className="fields">
              <dt>MMSI</dt>
              <dd className="num">
                {v.mmsi}
                <button className="copy" onClick={copyMmsi} aria-label="Copy MMSI" title="Copy MMSI">
                  {copied ? <Check size={13} strokeWidth={1.75} /> : <Copy size={13} strokeWidth={1.75} />}
                </button>
              </dd>
              <dt>IMO</dt><dd className="num">{v.imo ?? "Not reported"}</dd>
              <dt>Call sign</dt><dd className="num">{v.callSign ?? "Not reported"}</dd>
              <dt>Flag</dt><dd>{v.flag ?? "Unknown"}</dd>
              <dt>Type</dt><dd>{shipTypeLabel(v.shipType)}{v.lengthM ? `, ${Math.round(v.lengthM)} m` : ""}</dd>
              <dt>Speed</dt><dd className="num">{knots(v.sogKn)}</dd>
              <dt>Course</dt><dd className="num">{degrees(v.cogDeg)}</dd>
              {v.headingDeg != null && (<><dt>Heading</dt><dd className="num">{degrees(v.headingDeg)}</dd></>)}
              {navStatusLabel(v.navStat) && (<><dt>Status</dt><dd>{navStatusLabel(v.navStat)}</dd></>)}
              <dt>Last report</dt><dd title={utcDateTime(v.lastSeenMs)}>{ago(v.lastSeenMs)}</dd>
              <dt>Position</dt><dd className="num">{v.lat.toFixed(4)}, {v.lon.toFixed(4)}</dd>
            </dl>
            <a className="link vessel-link" href={`https://www.marinetraffic.com/en/ais/details/ships/mmsi:${v.mmsi}`} target="_blank" rel="noreferrer">
              View on MarineTraffic <ExternalLink size={13} strokeWidth={1.75} aria-hidden />
            </a>
          </section>

          {detail && detail.sanctionsMatches.length > 0 && (
            <section className="section">
              <h2 className="section-title">Listings</h2>
              <ul className="matches">
                {groupListings(detail.sanctionsMatches).map((m) => (
                  <li key={m.name + m.method} className="match">
                    <div className="match-head">
                      <span className="match-name">{m.name}</span>
                      <span className="num muted">matched by {m.method} · {Math.round(m.confidence * 100)}%</span>
                    </div>
                    {v.name && m.name.toUpperCase() !== v.name.toUpperCase() && (
                      <p className="match-note">Broadcasting as {v.name}, listed as {m.name}</p>
                    )}
                    <p className="match-lists">{m.datasets.map(datasetLabel).join(", ")}</p>
                    {m.url && (
                      <a className="link" href={m.url} target="_blank" rel="noreferrer">
                        OpenSanctions record <ExternalLink size={13} strokeWidth={1.75} aria-hidden />
                      </a>
                    )}
                  </li>
                ))}
              </ul>
            </section>
          )}

          {detail && detail.identityHistory.length > 0 && (
            <section className="section">
              <h2 className="section-title">Reported identity</h2>
              <table className="history">
                <tbody>
                  {[...detail.identityHistory]
                    .sort((a, b) => FIELD_ORDER.indexOf(a.field) - FIELD_ORDER.indexOf(b.field) || b.firstSeenMs - a.firstSeenMs)
                    .map((o) => (
                    <tr key={o.field + o.value}>
                      <th>{FIELD_LABEL[o.field]}</th>
                      <td className="num">{o.value}</td>
                      <td className="muted num">since {utcShort(o.firstSeenMs)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          )}

          {detail && detail.events.length > 0 && (
            <section className="section">
              <h2 className="section-title">Events for this vessel</h2>
              <ol className="events">
                {detail.events.map((e) => (
                  <li key={e.eventId} className="event event-static">
                    <span className="event-meta">
                      <span className={`event-type tone-${eventTone(e.type)}`}>{eventLabel(e)}</span>
                      <span className="event-time num" title={utcDateTime(e.endMs ?? e.startMs)}>{utcTime(e.endMs ?? e.startMs)} UTC</span>
                    </span>
                    <span className="event-text">{eventSummary(e)}</span>
                  </li>
                ))}
              </ol>
            </section>
          )}
        </>
      )}
    </div>
  );
}
