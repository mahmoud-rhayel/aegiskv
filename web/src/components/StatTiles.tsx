import type { NodeView, TelemetryPoint } from "../model";
import { fmtMs, fmtRate } from "../lib/format";
import { ROLE_COLOR } from "../lib/theme";
import { CrownIcon } from "./icons";

interface Props {
  nodes: NodeView[];
  last: TelemetryPoint | undefined;
  simulated: boolean;
}

function Tile({ label, value, sub, accent }: { label: string; value: React.ReactNode; sub?: string; accent?: React.ReactNode }) {
  return (
    <div className="rounded-xl border border-line bg-surface-2/70 px-3 py-2.5">
      <div className="flex items-center justify-between text-[10px] font-semibold uppercase tracking-[0.1em] text-text-3">
        {label}
        {accent}
      </div>
      <div className="mt-1 text-[22px] leading-tight font-semibold text-text tabular">{value}</div>
      {sub && <div className="truncate text-[11px] text-text-3 tabular">{sub}</div>}
    </div>
  );
}

export function StatTiles({ nodes, last, simulated }: Props) {
  const leader = nodes.find((n) => n.role === "leader");
  const up = nodes.filter((n) => n.role !== "down").length;
  const term = Math.max(0, ...nodes.map((n) => n.term));
  const commit = Math.max(0, ...nodes.map((n) => n.commitIndex));
  const keys = leader?.keys ?? Math.max(0, ...nodes.map((n) => n.keys));
  const ops = (last?.writes ?? 0) + (last?.reads ?? 0);
  const quorum = Math.floor(nodes.length / 2) + 1;
  return (
    <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-6">
      <Tile
        label="Leader"
        value={leader ? `N${leader.id}` : "—"}
        sub={leader ? `term ${leader.term}` : "election in progress"}
        accent={leader ? <CrownIcon size={13} style={{ color: ROLE_COLOR.leader }} /> : undefined}
      />
      <Tile label="Nodes up" value={`${up}/${nodes.length}`} sub={up >= quorum ? `quorum ${quorum} ✓` : `below quorum (${quorum})`} />
      <Tile label="Term" value={term} sub="highest seen" />
      <Tile label="Commit index" value={commit.toLocaleString()} sub={`${keys.toLocaleString()} keys`} />
      <Tile label="Throughput" value={fmtRate(ops)} sub={simulated ? "ops/s · model time" : "ops/s · cluster"} />
      <Tile label="p99 latency" value={fmtMs(last?.p99 ?? 0)} sub={`p50 ${fmtMs(last?.p50 ?? 0)}`} />
    </div>
  );
}
