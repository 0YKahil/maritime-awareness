import type { LiveStats } from "./types";

interface Props {
  stats: LiveStats | null;
  listedOnly: boolean;
  onListedOnly: (v: boolean) => void;
}

function Row({ label, value, tone }: { label: string; value: string; tone?: string }) {
  return (
    <div className="stat-row">
      <dt>{label}</dt>
      <dd className={tone ? `num tone-${tone}` : "num"}>{value}</dd>
    </div>
  );
}

export function Overview({ stats, listedOnly, onListedOnly }: Props) {
  const v = (n: number | undefined) => (n == null ? "–" : n.toLocaleString("en-US"));
  const listed = stats ? stats.sanctionedInView + stats.shadowFleetInView : null;
  return (
    <section className="section">
      <h2 className="section-title">Last 30 minutes</h2>
      <dl className="stats">
        <Row label="Vessels reporting" value={v(stats?.vesselsTracked)} />
        <Row label="Messages per second" value={stats ? stats.messagesPerSecond.toFixed(1) : "–"} />
        <Row label="Sanctioned vessels in view" value={v(stats?.sanctionedInView)} tone={stats?.sanctionedInView ? "danger" : undefined} />
        <Row label="Shadow fleet vessels in view" value={v(stats?.shadowFleetInView)} tone={stats?.shadowFleetInView ? "accent" : undefined} />
      </dl>
      <h2 className="section-title section-title-spaced">Last 24 hours</h2>
      <dl className="stats">
        <Row label="Confirmed AIS gaps" value={v(stats?.gapsLast24h)} />
        <Row label="Identity changes" value={v(stats?.identityChangesLast24h)} />
      </dl>
      <div className="toggle" role="group" aria-label="Vessels shown on map">
        <button className={!listedOnly ? "toggle-on" : ""} onClick={() => onListedOnly(false)}>All vessels</button>
        <button className={listedOnly ? "toggle-on" : ""} onClick={() => onListedOnly(true)}>
          Listed only{listed != null && <span className="num"> ({listed})</span>}
        </button>
      </div>
    </section>
  );
}
