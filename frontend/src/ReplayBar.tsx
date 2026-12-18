import { useEffect } from "react";
import { History, Pause, Play, X } from "lucide-react";
import { SPEEDS, type Replay } from "./useReplay";
import { utcTime } from "./format";

export function ReplayBar({ replay }: { replay: Replay }) {
  const { status, tracks } = replay;
  const active = status === "playing" || status === "paused";

  useEffect(() => {
    if (!active) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.target instanceof HTMLInputElement) return;
      const speed = SPEEDS[Number(e.key) - 1];
      if (speed) return replay.setSpeed(speed);
      if (e.code !== "Space") return;
      e.preventDefault();
      if (status === "playing") replay.pause();
      else replay.play();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [active, status, replay.play, replay.pause, replay.setSpeed]);

  if (status === "off" || status === "error" || status === "loading") {
    return (
      <div className="replay">
        <button className="replay-start" onClick={replay.start} disabled={status === "loading"}>
          <History size={16} strokeWidth={1.75} aria-hidden />
          {status === "loading" ? "Loading tracks" : "Replay last 2 hours"}
        </button>
        {status === "error" && <span className="replay-error">No recorded tracks yet. Try again in a minute.</span>}
      </div>
    );
  }

  const from = tracks!.fromMs;
  const to = tracks!.toMs;
  const minutesIn = Math.round((replay.timeMs - from) / 60_000);
  const playing = status === "playing";

  return (
    <div className="replay replay-active" aria-label="Replay controls">
      <button className="icon-button" onClick={playing ? replay.pause : replay.play} aria-label={playing ? "Pause" : "Play"}>
        {playing ? <Pause size={16} strokeWidth={1.75} /> : <Play size={16} strokeWidth={1.75} />}
      </button>
      <div className="replay-time">
        <span className="replay-label">Replay</span>
        <span className="num">{utcTime(replay.timeMs)} UTC</span>
        <span className="num muted">+{minutesIn} min · {tracks!.tracks.length} vessels</span>
      </div>
      <input
        className="scrubber"
        type="range"
        min={from}
        max={to}
        step={1000}
        value={replay.timeMs}
        onChange={(e) => replay.seek(Number(e.target.value))}
        aria-label="Replay time"
      />
      <div className="speeds" role="group" aria-label="Playback speed">
        {SPEEDS.map((s) => (
          <button key={s} className={s === replay.speed ? "speed-on num" : "num"} onClick={() => replay.setSpeed(s)} title={`Key ${SPEEDS.indexOf(s) + 1}`}>
            {s}×
          </button>
        ))}
      </div>
      <button className="replay-exit" onClick={replay.stop}>
        <X size={14} strokeWidth={1.75} aria-hidden /> Back to live
      </button>
    </div>
  );
}
