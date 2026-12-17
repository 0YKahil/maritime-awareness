import { useState } from "react";
import type { MaritimeEvent } from "./types";
import { EVENT_LABEL, eventLabel, eventSummary, eventTone, utcDateTime, utcTime } from "./format";

interface Props {
  events: MaritimeEvent[];
  loading: boolean;
  onSelect: (e: MaritimeEvent) => void;
}

export function EventList({ events, loading, onSelect }: Props) {
  const [type, setType] = useState<string | null>(null);
  const shown = type ? events.filter((e) => e.type === type) : events;
  return (
    <section className="section section-fill">
      <h2 className="section-title">
        Events <span className="section-count num">{type ? `${shown.length} of ${events.length}` : events.length}</span>
      </h2>
      <div className="filters" role="group" aria-label="Filter events by type">
        <button className={type == null ? "filter-on" : ""} onClick={() => setType(null)}>All</button>
        {Object.entries(EVENT_LABEL).map(([t, label]) => (
          <button key={t} className={type === t ? "filter-on" : ""} onClick={() => setType(type === t ? null : t)}>
            {label}
          </button>
        ))}
      </div>
      {loading ? (
        <p className="muted">Loading events</p>
      ) : events.length === 0 ? (
        <p className="muted">
          No events yet. Sanctions alerts appear as soon as a listed vessel reports a position. AIS gaps need at least two hours
          of silence from a moving vessel before they can be confirmed.
        </p>
      ) : shown.length === 0 ? (
        <p className="muted">No events of this type yet.</p>
      ) : (
        <ol className="events">
          {shown.map((e) => (
            <li key={e.eventId}>
              <button className="event" onClick={() => onSelect(e)}>
                <span className="event-meta">
                  <span className={`event-type tone-${eventTone(e.type)}`}>{eventLabel(e)}</span>
                  <span className="event-time num" title={utcDateTime(e.endMs ?? e.startMs)}>{utcTime(e.endMs ?? e.startMs)} UTC</span>
                </span>
                <span className="event-text">{eventSummary(e)}</span>
              </button>
            </li>
          ))}
        </ol>
      )}
    </section>
  );
}
