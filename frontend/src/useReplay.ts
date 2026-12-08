import { useCallback, useEffect, useRef, useState } from "react";
import type { Tracks } from "./replay";

export type ReplayStatus = "off" | "loading" | "playing" | "paused" | "error";

export interface Replay {
  status: ReplayStatus;
  tracks: Tracks | null;
  speed: number;
  timeMs: number;
  /** Current replay time, updated every frame; read this in animation loops instead of timeMs. */
  clock: React.RefObject<number>;
  start: () => void;
  stop: () => void;
  play: () => void;
  pause: () => void;
  seek: (t: number) => void;
  setSpeed: (s: number) => void;
}

export const SPEEDS = [60, 120, 240];

export function useReplay(): Replay {
  const [status, setStatus] = useState<ReplayStatus>("off");
  const [tracks, setTracks] = useState<Tracks | null>(null);
  const [speed, setSpeedState] = useState(120);
  const [timeMs, setTimeMs] = useState(0);
  const clock = useRef(0);
  const speedRef = useRef(120);

  const start = useCallback(async () => {
    setStatus("loading");
    try {
      const res = await fetch("/api/tracks");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data: Tracks = await res.json();
      if (data.tracks.length === 0) throw new Error("no tracks");
      setTracks(data);
      clock.current = data.fromMs;
      setTimeMs(data.fromMs);
      setStatus("playing");
    } catch {
      setStatus("error");
    }
  }, []);

  const stop = useCallback(() => {
    setStatus("off");
    setTracks(null);
  }, []);

  const play = useCallback(() => {
    if (tracks && clock.current >= tracks.toMs) clock.current = tracks.fromMs;
    setStatus("playing");
  }, [tracks]);

  const pause = useCallback(() => setStatus("paused"), []);

  const seek = useCallback((t: number) => {
    clock.current = t;
    setTimeMs(t);
  }, []);

  const setSpeed = useCallback((s: number) => {
    speedRef.current = s;
    setSpeedState(s);
  }, []);

  useEffect(() => {
    if (status !== "playing" || !tracks) return;
    let frame = 0;
    let last = performance.now();
    let lastUi = 0;
    const tick = (now: number) => {
      clock.current = Math.min(tracks.toMs, clock.current + (now - last) * speedRef.current);
      last = now;
      if (now - lastUi > 200) {
        setTimeMs(clock.current);
        lastUi = now;
      }
      if (clock.current >= tracks.toMs) {
        setTimeMs(tracks.toMs);
        setStatus("paused");
        return;
      }
      frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(frame);
  }, [status, tracks]);

  return { status, tracks, speed, timeMs, clock, start, stop, play, pause, seek, setSpeed };
}
