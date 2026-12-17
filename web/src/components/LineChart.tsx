import { memo, useState } from "react";
import { fmtClock, niceMax } from "../lib/format";
import { useWidth } from "../lib/useSize";

export interface Series {
  key: string;
  label: string;
  color: string;
  values: number[];
}

interface Props {
  title: string;
  times: number[];
  series: Series[];
  format: (v: number) => string;
  height?: number;
  /** Accessible summary of what the chart shows. */
  description: string;
  /** Minimum y-axis maximum, so an idle chart does not exaggerate noise. */
  minMax?: number;
}

const PAD = { top: 12, right: 76, bottom: 24, left: 48 };

function LineChartImpl({ title, times, series, format, height = 190, description, minMax = 1 }: Props) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const [hover, setHover] = useState<number | null>(null);
  const n = times.length;
  const innerW = Math.max(10, width - PAD.left - PAD.right);
  const innerH = height - PAD.top - PAD.bottom;
  const max = niceMax(Math.max(minMax, ...series.flatMap((s) => s.values)));
  const t0 = times[0] ?? 0;
  const t1 = times[n - 1] ?? 1;
  const span = Math.max(1, t1 - t0);
  const x = (t: number) => PAD.left + ((t - t0) / span) * innerW;
  const y = (v: number) => PAD.top + innerH - (Math.max(0, v) / max) * innerH;
  const ticks = [0, 0.25, 0.5, 0.75, 1].map((f) => f * max);

  const path = (vals: number[]) =>
    vals.map((v, i) => `${i === 0 ? "M" : "L"}${x(times[i]!).toFixed(1)} ${y(v).toFixed(1)}`).join(" ");

  // Direct labels at the line ends, nudged apart so they never collide.
  const ends = series
    .map((s) => ({ s, v: s.values[n - 1] ?? 0 }))
    .map((e) => ({ ...e, y: y(e.v) }))
    .sort((a, b) => a.y - b.y);
  for (let i = 1; i < ends.length; i++) {
    if (ends[i]!.y - ends[i - 1]!.y < 14) ends[i]!.y = ends[i - 1]!.y + 14;
  }

  const onMove = (e: React.PointerEvent<SVGRectElement>) => {
    if (n < 2) return;
    const rect = e.currentTarget.getBoundingClientRect();
    const px = ((e.clientX - rect.left) / rect.width) * innerW;
    const t = t0 + (px / innerW) * span;
    let best = 0;
    for (let i = 1; i < n; i++) if (Math.abs(times[i]! - t) < Math.abs(times[best]! - t)) best = i;
    setHover(best);
  };

  const hi = hover !== null && hover < n ? hover : null;
  const tipLeft = hi !== null ? x(times[hi]!) : 0;
  const tipOnLeft = hi !== null && tipLeft > width - 190;

  return (
    <div ref={ref} className="relative w-full">
      {series.length > 1 && (
        <div className="mb-1 flex flex-wrap gap-4 text-[11px] text-text-2" aria-hidden="true">
          {series.map((s) => (
            <span key={s.key} className="inline-flex items-center gap-1.5">
              <span className="inline-block h-0.5 w-4 rounded-full" style={{ background: s.color }} />
              {s.label}
            </span>
          ))}
        </div>
      )}
      <svg width={width} height={height} role="img" aria-label={`${title}. ${description}`} className="block">
        {ticks.map((v) => (
          <g key={v}>
            <line x1={PAD.left} x2={PAD.left + innerW} y1={y(v)} y2={y(v)} stroke={v === 0 ? "#3a4868" : "#1c2740"} strokeWidth={1} />
            <text x={PAD.left - 8} y={y(v) + 3.5} textAnchor="end" fontSize={10} fill="#7584a3" className="tabular">
              {format(v)}
            </text>
          </g>
        ))}
        {n > 1 && (
          <>
            <text x={PAD.left} y={height - 6} fontSize={10} fill="#7584a3">
              −{Math.round(span / 1000)}s
            </text>
            <text x={PAD.left + innerW} y={height - 6} fontSize={10} fill="#7584a3" textAnchor="end">
              now
            </text>
          </>
        )}
        {n > 1 &&
          series.map((s) => (
            <path key={s.key} d={path(s.values)} fill="none" stroke={s.color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
          ))}
        {n > 1 &&
          ends.map((e) => (
            <g key={e.s.key}>
              <circle cx={x(t1)} cy={y(e.v)} r={3.5} fill={e.s.color} stroke="#0d1322" strokeWidth={2} />
              <text x={x(t1) + 8} y={e.y + 3.5} fontSize={11} fill="#e6ebf5" className="tabular">
                {format(e.v)}
                <tspan fill="#7584a3"> {series.length > 1 ? e.s.label.toLowerCase() : ""}</tspan>
              </text>
            </g>
          ))}
        {hi !== null && (
          <g pointerEvents="none">
            <line x1={x(times[hi]!)} x2={x(times[hi]!)} y1={PAD.top} y2={PAD.top + innerH} stroke="#7584a3" strokeDasharray="3 3" />
            {series.map((s) => (
              <circle key={s.key} cx={x(times[hi]!)} cy={y(s.values[hi] ?? 0)} r={4} fill={s.color} stroke="#0d1322" strokeWidth={2} />
            ))}
          </g>
        )}
        <rect
          x={PAD.left}
          y={PAD.top}
          width={innerW}
          height={innerH}
          fill="transparent"
          onPointerMove={onMove}
          onPointerLeave={() => setHover(null)}
        />
      </svg>
      {hi !== null && (
        <div
          className="pointer-events-none absolute z-10 min-w-36 rounded-lg border border-line bg-surface-3/95 px-3 py-2 text-[11px] shadow-xl backdrop-blur"
          style={{ top: 24, left: tipOnLeft ? tipLeft - 170 : tipLeft + 12 }}
        >
          <div className="mb-1 text-text-3 tabular">{fmtClock(times[hi]!)}</div>
          {series.map((s) => (
            <div key={s.key} className="flex items-center justify-between gap-4">
              <span className="inline-flex items-center gap-1.5 text-text-2">
                <span className="inline-block h-2 w-2 rounded-full" style={{ background: s.color }} />
                {s.label}
              </span>
              <span className="font-semibold text-text tabular">{format(s.values[hi] ?? 0)}</span>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

export const LineChart = memo(LineChartImpl);
