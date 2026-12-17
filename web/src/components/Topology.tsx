import { memo } from "react";
import type { NodeView, PacketView } from "../model";
import { ROLE_LABEL } from "../model";
import { CRITICAL, PACKET_COLOR, ROLE_COLOR, WARNING } from "../lib/theme";

const W = 640;
const H = 500;
const CX = W / 2;
const CY = H / 2 + 6;
const RING = 178;
const R = 40;

interface Props {
  nodes: NodeView[];
  packets: PacketView[];
  latencyInjected: boolean;
  partitioned: boolean;
  blasting: boolean;
  now: number;
  onNodeClick?: (id: number) => void;
}

interface Pt {
  x: number;
  y: number;
}

function layout(n: number): Map<number, Pt> {
  return new Map(
    Array.from({ length: n }, (_, i) => {
      const a = -Math.PI / 2 + (i * 2 * Math.PI) / n;
      return [i + 1, { x: CX + RING * Math.cos(a), y: CY + RING * Math.sin(a) }] as const;
    }),
  );
}

function edgeKey(a: number, b: number): string {
  return a < b ? `${a}-${b}` : `${b}-${a}`;
}

function Packet({ p, pos }: { p: PacketView; pos: Map<number, Pt> }) {
  const a = pos.get(p.from);
  const b = pos.get(p.to);
  if (!a || !b) return null;
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1;
  const ux = dx / len;
  const uy = dy / len;
  // Requests and responses travel in separate lanes so they don't overlap.
  const lane = p.response ? -5 : 5;
  const sx = a.x + ux * (R + 4) - uy * lane;
  const sy = a.y + uy * (R + 4) + ux * lane;
  const span = len - 2 * (R + 4);
  const color = PACKET_COLOR[p.kind];

  if (p.dropped && p.progress > 0.5) {
    // Lost on the wire: burst at the cut point, then vanish.
    const t = (p.progress - 0.5) / 0.3;
    if (t >= 1) return null;
    const mx = sx + ux * span * 0.5;
    const my = sy + uy * span * 0.5;
    return (
      <g opacity={1 - t}>
        <circle cx={mx} cy={my} r={4 + t * 12} fill="none" stroke={CRITICAL} strokeWidth={2} />
        <path
          d={`M${mx - 4} ${my - 4} L${mx + 4} ${my + 4} M${mx + 4} ${my - 4} L${mx - 4} ${my + 4}`}
          stroke={CRITICAL}
          strokeWidth={2}
          strokeLinecap="round"
        />
      </g>
    );
  }

  const x = sx + ux * span * p.progress;
  const y = sy + uy * span * p.progress;
  const hollow = p.response;
  // A short comet tail keeps fast packets readable.
  const tail = Math.max(0, p.progress - 0.14);
  const trail = (
    <line
      x1={sx + ux * span * tail}
      y1={sy + uy * span * tail}
      x2={x}
      y2={y}
      stroke={color}
      strokeOpacity={p.kind === "heartbeat" ? 0.25 : 0.4}
      strokeWidth={p.kind === "heartbeat" ? 1.5 : 2.5}
      strokeLinecap="round"
    />
  );
  const fill = hollow ? "#0d1322" : color;
  const common = { fill, stroke: color, strokeWidth: hollow ? 1.6 : 0 };

  switch (p.kind) {
    case "heartbeat":
      return (
        <g>
          {trail}
          <circle cx={x} cy={y} r={hollow ? 2.4 : 3} {...common} opacity={0.9} />
        </g>
      );
    case "append": {
      const r = 4 + Math.min(p.size, 12) * 0.35;
      return (
        <g filter={hollow ? undefined : "url(#packet-glow)"}>
          {trail}
          <circle cx={x} cy={y} r={hollow ? 3.2 : r} {...common} />
        </g>
      );
    }
    case "vote": {
      const s = hollow ? 4 : 5.5;
      return (
        <g filter={hollow ? undefined : "url(#packet-glow)"}>
          {trail}
          <rect x={x - s} y={y - s} width={2 * s} height={2 * s} transform={`rotate(45 ${x} ${y})`} {...common} />
        </g>
      );
    }
    case "snapshot":
      return (
        <g filter="url(#packet-glow)">
          {trail}
          <rect x={x - 6} y={y - 6} width={12} height={12} rx={2} {...common} />
        </g>
      );
  }
}

function NodeGlyph({ n, p, now, onClick }: { n: NodeView; p: Pt; now: number; onClick?: (id: number) => void }) {
  const color = ROLE_COLOR[n.role];
  const down = n.role === "down";
  const electing = n.role === "candidate" || n.role === "pre-candidate";
  const leader = n.role === "leader";
  const remaining = n.recoversAt !== undefined ? Math.max(0, (n.recoversAt - now) / 1000) : undefined;
  const label = `Node ${n.id}: ${ROLE_LABEL[n.role]}, term ${n.term}, commit ${n.commitIndex}, last index ${n.lastIndex}, ${n.keys} keys`;

  return (
    <g
      transform={`translate(${p.x} ${p.y})`}
      role={onClick ? "button" : "img"}
      tabIndex={onClick ? 0 : undefined}
      aria-label={onClick ? `${label}. Activate to crash this node.` : label}
      style={{ cursor: onClick && !down ? "pointer" : "default", outline: "none" }}
      onClick={() => onClick?.(n.id)}
      onKeyDown={(e) => {
        if (onClick && (e.key === "Enter" || e.key === " ")) {
          e.preventDefault();
          onClick(n.id);
        }
      }}
    >
      <title>{`${label}${onClick ? " — click to crash" : ""}`}</title>
      {leader && <circle r={R + 16} fill={color} opacity={0.14} filter="url(#halo)" />}
      {electing && <circle className="pulse-ring" r={R + 4} fill="none" stroke={color} strokeWidth={2} />}
      <circle
        r={R}
        fill="url(#node-fill)"
        stroke={color}
        strokeWidth={leader ? 3.5 : 2.5}
        strokeDasharray={down ? "5 5" : undefined}
        style={{ transition: "stroke 300ms ease" }}
      />
      {leader && (
        <g transform={`translate(-11 ${-R - 26})`} color={color}>
          <path d="M1 7l5 5 6-8 6 8 5-5-2.5 13h-17L1 7Z" fill="currentColor" />
        </g>
      )}
      {down ? (
        <>
          <path d="M-10 -18 L10 2 M10 -18 L-10 2" stroke="#8a97b4" strokeWidth={3} strokeLinecap="round" />
          <text y={22} textAnchor="middle" fontSize={11} fontWeight={700} fill="#a7b2c9" letterSpacing="0.1em">
            DOWN
          </text>
        </>
      ) : (
        <>
          <text y={-2} textAnchor="middle" fontSize={20} fontWeight={700} fill="#e6ebf5">
            N{n.id}
          </text>
          <text
            y={16}
            textAnchor="middle"
            fontSize={ROLE_LABEL[n.role].length > 10 ? 8.5 : 10}
            fontWeight={600}
            fill="#a7b2c9"
            letterSpacing={ROLE_LABEL[n.role].length > 10 ? "0.02em" : "0.08em"}
          >
            {ROLE_LABEL[n.role].toUpperCase()}
          </text>
        </>
      )}
      <text
        y={R + 18}
        textAnchor="middle"
        fontSize={11}
        fill="#a7b2c9"
        fontFamily="var(--font-mono)"
        stroke="#0b111e"
        strokeWidth={4}
        paintOrder="stroke"
        strokeLinejoin="round"
      >
        {down && remaining !== undefined && remaining > 0
          ? `restart in ${remaining.toFixed(1)}s`
          : `term ${n.term} · commit ${n.commitIndex}`}
      </text>
      {!down && (n.latencyMs > 0 || n.blocked.length > 0) && (
        <text
          y={R + 32}
          textAnchor="middle"
          fontSize={10}
          fill="#7584a3"
          fontFamily="var(--font-mono)"
          stroke="#0b111e"
          strokeWidth={4}
          paintOrder="stroke"
          strokeLinejoin="round"
        >
          {n.blocked.length > 0 ? `cut off from ${n.blocked.join(",")}` : `+${n.latencyMs}ms link delay`}
        </text>
      )}
    </g>
  );
}

function TopologyImpl({ nodes, packets, latencyInjected, partitioned, blasting, now, onNodeClick }: Props) {
  const pos = layout(nodes.length);
  const byId = new Map(nodes.map((n) => [n.id, n]));
  const blocked = new Set<string>();
  for (const n of nodes) for (const b of n.blocked) blocked.add(edgeKey(n.id, b));
  const leader = nodes.find((n) => n.role === "leader");

  const edges: React.ReactNode[] = [];
  for (let i = 0; i < nodes.length; i++) {
    for (let j = i + 1; j < nodes.length; j++) {
      const a = nodes[i]!;
      const b = nodes[j]!;
      const pa = pos.get(a.id)!;
      const pb = pos.get(b.id)!;
      const key = edgeKey(a.id, b.id);
      const cut = blocked.has(key);
      const dead = a.role === "down" || b.role === "down";
      const hot = leader !== undefined && (a.id === leader.id || b.id === leader.id) && !cut && !dead;
      // Pentagon sides mark the cut at the midpoint; diagonals mark it nearer
      // the more isolated node so markers stay clear of the centre label.
      const side = j - i === 1 || (i === 0 && j === nodes.length - 1);
      const aMoreCut = a.blocked.length >= b.blocked.length;
      const t = side ? 0.5 : aMoreCut ? 0.27 : 0.73;
      const mx = pa.x + (pb.x - pa.x) * t;
      const my = pa.y + (pb.y - pa.y) * t;
      edges.push(
        <g key={key} opacity={dead ? 0.3 : 1}>
          <line
            x1={pa.x}
            y1={pa.y}
            x2={pb.x}
            y2={pb.y}
            stroke={cut ? CRITICAL : hot ? "#34507f" : "#1f2b47"}
            strokeWidth={cut ? 2 : hot ? 2 : 1.5}
            strokeDasharray={cut ? "7 6" : latencyInjected ? "3 9" : undefined}
            className={latencyInjected && !cut ? "edge-slow" : undefined}
            opacity={cut ? 0.75 : 1}
          />
          {cut && (
            <g transform={`translate(${mx} ${my})`}>
              <circle r={8} fill="#0d1322" stroke={CRITICAL} strokeWidth={1.5} />
              <path d="M-3.5 -3.5 L3.5 3.5 M3.5 -3.5 L-3.5 3.5" stroke={CRITICAL} strokeWidth={1.8} strokeLinecap="round" />
            </g>
          )}
        </g>,
      );
    }
  }

  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="block h-auto w-full" role="group" aria-label="Cluster topology">
      <defs>
        <radialGradient id="node-fill" cx="50%" cy="35%" r="70%">
          <stop offset="0%" stopColor="#1c2742" />
          <stop offset="100%" stopColor="#0f1628" />
        </radialGradient>
        <filter id="halo" x="-50%" y="-50%" width="200%" height="200%">
          <feGaussianBlur stdDeviation="10" />
        </filter>
        <filter id="packet-glow" x="-200%" y="-200%" width="500%" height="500%">
          <feGaussianBlur stdDeviation="2.4" result="b" />
          <feMerge>
            <feMergeNode in="b" />
            <feMergeNode in="SourceGraphic" />
          </feMerge>
        </filter>
      </defs>
      <circle cx={CX} cy={CY} r={RING} fill="none" stroke="#18223a" strokeWidth={1} strokeDasharray="2 6" />
      {edges}
      <g>
        {packets.map((p) => (
          <Packet key={p.id} p={p} pos={pos} />
        ))}
      </g>
      {[...pos.entries()].map(([id, p]) => {
        const n = byId.get(id);
        return n ? <NodeGlyph key={id} n={n} p={p} now={now} onClick={onNodeClick} /> : null;
      })}
      <g transform={`translate(${CX} ${CY})`} pointerEvents="none">
        <rect x={-62} y={-24} width={124} height={partitioned || blasting ? 70 : 54} rx={12} fill="#0d1322" opacity={0.88} />
        <text y={-6} textAnchor="middle" fontSize={11} fill="#7584a3" letterSpacing="0.14em">
          {leader ? "LEADER" : "NO LEADER"}
        </text>
        <text y={18} textAnchor="middle" fontSize={22} fontWeight={700} fill={leader ? "#e6ebf5" : WARNING}>
          {leader ? `N${leader.id} · T${leader.term}` : "electing…"}
        </text>
        {(partitioned || blasting) && (
          <text y={38} textAnchor="middle" fontSize={10} fill="#7584a3" letterSpacing="0.1em">
            {[partitioned ? "PARTITIONED" : "", blasting ? "WRITE BLAST" : ""].filter(Boolean).join(" · ")}
          </text>
        )}
      </g>
    </svg>
  );
}

export const Topology = memo(TopologyImpl);

export function TopologyLegend() {
  const roles = [
    ["leader", "Leader"],
    ["follower", "Follower"],
    ["candidate", "Candidate"],
    ["down", "Down"],
  ] as const;
  const kinds = [
    { k: "heartbeat", label: "Heartbeat", shape: <circle cx="7" cy="7" r="3" fill={PACKET_COLOR.heartbeat} /> },
    { k: "append", label: "Replicate", shape: <circle cx="7" cy="7" r="5" fill={PACKET_COLOR.append} /> },
    {
      k: "vote",
      label: "Vote",
      shape: <rect x="3" y="3" width="8" height="8" transform="rotate(45 7 7)" fill={PACKET_COLOR.vote} />,
    },
    { k: "snapshot", label: "Snapshot", shape: <rect x="2" y="2" width="10" height="10" rx="2" fill={PACKET_COLOR.snapshot} /> },
  ];
  return (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-[11px] text-text-2">
      {roles.map(([r, label]) => (
        <span key={r} className="inline-flex items-center gap-1.5">
          <svg width="12" height="12" aria-hidden="true">
            <circle
              cx="6"
              cy="6"
              r="4.5"
              fill="none"
              stroke={ROLE_COLOR[r]}
              strokeWidth="2"
              strokeDasharray={r === "down" ? "2 2" : undefined}
            />
          </svg>
          {label}
        </span>
      ))}
      <span className="h-3 w-px bg-line" aria-hidden="true" />
      {kinds.map((k) => (
        <span key={k.k} className="inline-flex items-center gap-1.5">
          <svg width="14" height="14" aria-hidden="true">
            {k.shape}
          </svg>
          {k.label}
        </span>
      ))}
      <span className="inline-flex items-center gap-1.5">
        <svg width="14" height="14" aria-hidden="true">
          <circle cx="7" cy="7" r="3.5" fill="#0d1322" stroke="#c9d3e6" strokeWidth="1.6" />
        </svg>
        Response (hollow)
      </span>
    </div>
  );
}
