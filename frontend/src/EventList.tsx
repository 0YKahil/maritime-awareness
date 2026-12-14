import type { MaritimeEvent } from "./types";
import { eventLabel, eventSummary, eventTone, utcDateTime, utcTime } from "./format";

interface Props {
  events: MaritimeEvent[];
  loading: boolean;
  onSelect: (e: MaritimeEvent) => void;
}

export function EventList({ events, loading, onSelect }: Props) {
  return (
    <section className="section section-fill">
      <h2 className="section-title">
        Events <span className="section-count num">{events.length}</span>
      </h2>
      {loading ? (
        <p className="muted">Loading events</p>
      ) : events.length === 0 ? (
        <p className="muted">
          No events yet. Sanctions alerts appear as soon as a listed vessel reports a position. AIS gaps need at least two hours
          of silence from a moving vessel before they can be confirmed.
        </p>
      ) : (
        <ol className="events">
          {events.map((e) => (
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
