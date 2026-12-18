import { useEffect, useState } from "react";
import type { LiveStats } from "./types";
import { utcTime } from "./format";
import type { Connection } from "./useLive";

interface Props {
  stats: LiveStats | null;
  connection: Connection;
}

function feedText(stats: LiveStats | null, connection: Connection): { tone: string; text: string } {
  if (connection === "loading") return { tone: "neutral", text: "Connecting to the API" };
  if (connection === "unreachable") return { tone: "danger", text: "API unreachable, retrying every 5 s" };
  if (connection === "reconnecting") return { tone: "accent", text: "Stream interrupted, reconnecting" };
  if (!stats) return { tone: "neutral", text: "Waiting for data" };
  const f = stats.feed;
  switch (f.state) {
    case "LIVE":
      return { tone: "ok", text: `Receiving AIS · last message ${f.lastMessageAgeSec ?? 0} s ago` };
    case "STALE":
      return { tone: "accent", text: f.lastMessageAgeSec == null ? "Ingestor running, no AIS received yet" : `No AIS for ${f.lastMessageAgeSec} s` };
    case "INGESTOR_DOWN":
      return { tone: "danger", text: "Ingestor is not sending heartbeats" };
    case "KAFKA_UNREACHABLE":
      return { tone: "danger", text: "API cannot read from Kafka" };
    default:
      return { tone: "neutral", text: "Starting up" };
  }
}

export function Header({ stats, connection }: Props) {
  const feed = feedText(stats, connection);
  const [now, setNow] = useState(Date.now());

  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 15_000);
    return () => window.clearInterval(timer);
  }, []);
  return (
    <header className="header">
      <div className="header-title">
        <span className="wordmark">Maritime Awareness</span>
        <span className="header-region">Gulf of Finland</span>
        <span className="header-region num">{utcTime(now)} UTC</span>
      </div>
      <div className={`feed feed-${feed.tone}`} role="status">
        <span className="feed-mark" aria-hidden />
        {feed.text}
      </div>
    </header>
  );
}
