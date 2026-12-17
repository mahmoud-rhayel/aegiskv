export function fmtRate(v: number): string {
  if (!Number.isFinite(v)) return "–";
  if (v >= 10_000) return `${(v / 1000).toFixed(1)}k`;
  if (v >= 1000) return `${(v / 1000).toFixed(2)}k`;
  return v >= 100 ? v.toFixed(0) : v.toFixed(v >= 10 ? 0 : 1);
}

export function fmtMs(v: number): string {
  if (!Number.isFinite(v) || v <= 0) return "–";
  if (v >= 1000) return `${(v / 1000).toFixed(2)} s`;
  if (v >= 100) return `${v.toFixed(0)} ms`;
  return `${v.toFixed(v >= 10 ? 1 : 2)} ms`;
}

export function fmtClock(t: number): string {
  const d = new Date(t);
  return d.toLocaleTimeString(undefined, { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

/** Rounds a maximum up to a "nice" axis bound (1, 2, 2.5, 5 × 10^n). */
export function niceMax(v: number): number {
  if (!(v > 0)) return 1;
  const exp = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 2.5, 5, 10]) {
    if (v <= m * exp) return m * exp;
  }
  return 10 * exp;
}
