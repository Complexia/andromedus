/** One scalar component of an absolute position, on a common time base. */
export type StreamPoint = { timeMs: number; value: number };

/** Interpolate between two ordered samples. By default hold the last value.
 * A positive prediction horizon allows bounded constant-velocity motion. */
export function sampleStreamValue(
  previous: StreamPoint,
  latest: StreamPoint,
  timeMs: number,
  predictMs = 0,
): number {
  const span = latest.timeMs - previous.timeMs;
  if (span <= 0) return latest.value;
  const elapsed = Math.max(
    0,
    Math.min(timeMs - previous.timeMs, span + Math.max(0, predictMs)),
  );
  return previous.value + (latest.value - previous.value) * (elapsed / span);
}

/** Decay a visual prediction error. Add the result to the authoritative
 * position for display only. A nonpositive half-life snaps to authority. */
export function decayStreamCorrection(
  error: number,
  elapsedMs: number,
  halfLifeMs: number,
): number {
  return halfLifeMs > 0
    ? error * 2 ** (-Math.max(0, elapsedMs) / halfLifeMs)
    : 0;
}
