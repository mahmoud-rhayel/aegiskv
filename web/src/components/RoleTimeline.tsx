import { memo, useState } from "react";
import type { Role, RoleSample } from "../model";
import { ROLE_LABEL } from "../model";
import { fmtClock } from "../lib/format";
import { ROLE_COLOR } from "../lib/theme";
import { useWidth } from "../lib/useSize";

interface Props {
  samples: RoleSample[];
  ids: number[];
}

const LANE = 22;
const GAP = 8;
const LEFT = 34;

interface Run {
  role: Role;
  from: number;
  to: number;
}

function runs(samples: RoleSample[], id: number): Run[] {
  const out: Run[] = [];
  for (let i = 0; i < samples.length; i++) {
    const s = samples[i]!;
    const role = s.roles[id] ?? "down";
    const next = samples[i + 1]?.t ?? s.t;
    const last = out[out.length - 1];
    if (last && last.role === role) last.to = next;
    else out.push({ role, from: s.t, to: next });
  }
  return out;
}

function RoleTimelineImpl({ samples, ids }: Props) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const [hover, setHover] = useState<number | null>(null);
  const h = ids.length * (LANE + GAP) + 18;
  const innerW = Math.max(10, width - LEFT - 4);
  const t0 = samples[0]?.t ?? 0;
  const t1 = samples[samples.length - 1]?.t ?? 1;
  const span = Math.max(1, t1 - t0);
  const x = (t: number) => LEFT + ((t - t0) / span) * innerW;

  const hi = hover !== null ? samples[hover] : undefined;
  const leaderChanges = samples.reduce((acc, s, i) => {
    if (i === 0) return acc;
    const prev = Object.entries(samples[i - 1]!.roles).find(([, r]) => r === "leader")?.[0];
    const cur = Object.entries(s.roles).find(([, r]) => r === "leader")?.[0];
    return cur !== undefined && cur !== prev ? acc + 1 : acc;
  }, 0);

  return (
    <section className="card p-4" aria-labelledby="timeline-title">
      <div className="mb-3 flex items-baseline justify-between">
        <h2 id="timeline-title" className="card-title">
          Role timeline
        </h2>
        <span className="text-[11px] text-text-3 tabular">
          {leaderChanges} leader change{leaderChanges === 1 ? "" : "s"} in view
        </span>
      </div>
      <div ref={ref} className="relative">
        <svg
          width={width}
          height={h}
          role="img"
          aria-label={`Role of each node over the last minute. ${leaderChanges} leader changes.`}
          className="block"
        >
          {ids.map((id, row) => {
            const y = row * (LANE + GAP);
            return (
              <g key={id}>
                <text x={0} y={y + LANE / 2 + 4} fontSize={11} fill="#a7b2c9" fontWeight={600}>
                  N{id}
                </text>
                <rect x={LEFT} y={y} width={innerW} height={LANE} rx={4} fill="#121a2d" />
                {runs(samples, id).map((r) => {
                  const rx = x(r.from);
                  const rw = Math.max(1, x(r.to) - rx - 1);
                  return (
                    <rect
                      key={`${r.from}-${r.role}`}
                      x={rx}
                      y={y + (r.role === "follower" ? 7 : r.role === "down" ? 9 : 2)}
                      width={rw}
                      height={r.role === "follower" ? LANE - 14 : r.role === "down" ? LANE - 18 : LANE - 4}
                      rx={3}
                      fill={ROLE_COLOR[r.role]}
                      opacity={r.role === "down" ? 0.7 : 1}
                    />
                  );
                })}
              </g>
            );
          })}
          <text x={LEFT} y={h - 2} fontSize={10} fill="#7584a3">
            −{Math.round(span / 1000)}s
          </text>
          <text x={LEFT + innerW} y={h - 2} fontSize={10} fill="#7584a3" textAnchor="end">
            now
          </text>
          {hi && (
            <line x1={x(hi.t)} x2={x(hi.t)} y1={0} y2={h - 16} stroke="#e6ebf5" strokeOpacity={0.6} strokeDasharray="3 3" />
          )}
          <rect
            x={LEFT}
            y={0}
            width={innerW}
            height={h - 16}
            fill="transparent"
            onPointerMove={(e) => {
              if (samples.length < 2) return;
              const rect = e.currentTarget.getBoundingClientRect();
              const t = t0 + ((e.clientX - rect.left) / rect.width) * span;
              let best = 0;
              for (let i = 1; i < samples.length; i++) {
                if (Math.abs(samples[i]!.t - t) < Math.abs(samples[best]!.t - t)) best = i;
              }
              setHover(best);
            }}
            onPointerLeave={() => setHover(null)}
          />
        </svg>
        {hi && (
          <div
            className="pointer-events-none absolute top-0 z-10 rounded-lg border border-line bg-surface-3/95 px-3 py-2 text-[11px] shadow-xl"
            style={x(hi.t) > width - 170 ? { right: width - x(hi.t) + 10 } : { left: x(hi.t) + 10 }}
          >
            <div className="mb-1 text-text-3 tabular">{fmtClock(hi.t)}</div>
            {ids.map((id) => {
              const r = hi.roles[id] ?? "down";
              return (
                <div key={id} className="flex items-center gap-2 text-text-2">
                  <span className="inline-block h-2 w-2 rounded-sm" style={{ background: ROLE_COLOR[r] }} />
                  <span className="w-6 font-semibold text-text">N{id}</span>
                  {ROLE_LABEL[r]}
                </div>
              );
            })}
          </div>
        )}
      </div>
      <p className="mt-2 text-[11px] text-text-3">
        Bar height also encodes role: full = leader or candidate, medium = follower, thin = down.
      </p>
    </section>
  );
}

export const RoleTimeline = memo(RoleTimelineImpl);
