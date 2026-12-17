import type { LogSlot, NodeView } from "../model";
import { ROLE_LABEL } from "../model";
import { ROLE_COLOR, WARNING } from "../lib/theme";

interface Props {
  nodes: NodeView[];
  cols?: number;
  /** Live clusters are sampled per node, so rows can be taken at different moments. */
  sampled?: boolean;
}

type CellState = "empty" | "snap" | "committed" | "pending" | "divergent";

function cellOf(n: NodeView, index: number, leaderLog: Map<number, LogSlot> | undefined): { state: CellState; slot?: LogSlot } {
  if (index <= n.snapshotIndex) return { state: "snap" };
  if (index > n.lastIndex) return { state: "empty" };
  const slot = n.log.find((s) => s.index === index);
  if (!slot) return { state: index <= n.commitIndex ? "committed" : "pending" };
  const lead = leaderLog?.get(index);
  if (lead && lead.term !== slot.term && index > n.commitIndex) return { state: "divergent", slot };
  return { state: index <= n.commitIndex ? "committed" : "pending", slot };
}

export function RaftLog({ nodes, cols = 16, sampled = false }: Props) {
  // Anchor the window just past the leader's commit index (the highest one
  // when there is no leader) so followers stay in view while the leader's
  // uncommitted tail grows; the right column shows how far each log extends.
  const leader = nodes.find((n) => n.role === "leader");
  const maxLast = Math.max(cols, ...nodes.map((n) => n.lastIndex));
  const anchor = leader ? leader.commitIndex : Math.max(0, ...nodes.map((n) => n.commitIndex));
  const end = Math.min(maxLast, Math.max(cols, anchor + Math.floor(cols / 3)));
  const start = end - cols + 1;
  const indexes = Array.from({ length: cols }, (_, i) => start + i);
  const leaderLog = leader ? new Map(leader.log.map((s) => [s.index, s])) : undefined;

  return (
    <section className="card p-4" aria-labelledby="raftlog-title">
      <div className="mb-3 flex flex-wrap items-baseline justify-between gap-2">
        <h2 id="raftlog-title" className="card-title">
          Replicated log
        </h2>
        <div className="flex flex-wrap items-center gap-3 text-[11px] text-text-2">
          <span className="inline-flex items-center gap-1.5">
            <span className="inline-block h-3 w-3 rounded-[3px] bg-[#2a3b60]" /> committed
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="inline-block h-3 w-3 rounded-[3px] border border-dashed border-[#6b7ea6]" /> uncommitted
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="inline-block h-3 w-3 rounded-[3px] border-2" style={{ borderColor: WARNING }} /> divergent
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span
              className="inline-block h-3 w-3 rounded-[3px]"
              style={{ background: "repeating-linear-gradient(45deg,#1b2540 0 3px,#24314f 3px 6px)" }}
            />{" "}
            snapshot
          </span>
        </div>
      </div>
      <div className="overflow-x-auto">
        <div
          className="grid min-w-[560px] gap-[3px] text-[10px] tabular"
          style={{ gridTemplateColumns: `52px repeat(${cols}, minmax(0, 1fr)) minmax(92px, max-content)` }}
          role="table"
          aria-label="Last log entries of every node, aligned by index. Each cell shows the entry's term."
        >
          <div role="columnheader" className="text-text-3">
            index
          </div>
          {indexes.map((i) => (
            <div key={i} role="columnheader" className="text-center text-text-3">
              {i % 4 === 0 || i === start ? i : ""}
            </div>
          ))}
          <div role="columnheader" className="whitespace-nowrap pl-2 text-right text-text-3">
            commit / last
          </div>
          {nodes.map((n) => {
            const down = n.role === "down";
            return (
              <div key={n.id} role="row" className="contents">
                <div role="rowheader" className="flex items-center gap-1.5 font-semibold text-text">
                  <span
                    className="inline-block h-2.5 w-2.5 rounded-full border-2"
                    style={{ borderColor: ROLE_COLOR[n.role], background: n.role === "leader" ? ROLE_COLOR.leader : "transparent" }}
                    title={ROLE_LABEL[n.role]}
                  />
                  N{n.id}
                </div>
                {indexes.map((i) => {
                  const { state, slot } = cellOf(n, i, leaderLog);
                  const isCommitEdge = i === n.commitIndex;
                  const base = "relative flex h-6 items-center justify-center rounded-[4px]";
                  const style: React.CSSProperties = {};
                  let cls = base;
                  if (state === "empty") cls += " bg-[#0f1628]";
                  else if (state === "snap") style.background = "repeating-linear-gradient(45deg,#1b2540 0 3px,#24314f 3px 6px)";
                  else if (state === "committed") cls += " bg-[#2a3b60] text-text";
                  else if (state === "pending") cls += " border border-dashed border-[#6b7ea6] text-text-2";
                  else {
                    cls += " border-2 text-text";
                    style.borderColor = WARNING;
                  }
                  const title = slot
                    ? `#${slot.index} term ${slot.term} ${slot.kind}${slot.key ? ` ${slot.key}` : ""} (${state})`
                    : `#${i} ${state}`;
                  return (
                    <div key={i} role="cell" className={cls} style={{ ...style, opacity: down ? 0.45 : 1 }} title={title}>
                      {slot ? (slot.kind === "noop" ? `·${slot.term}` : slot.term) : ""}
                      {isCommitEdge && (
                        <span
                          aria-hidden="true"
                          className="absolute -right-[3px] top-[-3px] bottom-[-3px] w-[2px] rounded-full bg-text"
                        />
                      )}
                    </div>
                  );
                })}
                <div role="cell" className="flex items-center justify-end gap-1 whitespace-nowrap pl-2 font-mono text-text-2">
                  {n.commitIndex}
                  <span className="text-text-3">/</span>
                  <span className={n.lastIndex > end ? "text-text" : "text-text-3"}>{n.lastIndex}</span>
                  {n.lastIndex > end && <span aria-label="log continues beyond the window">›</span>}
                </div>
              </div>
            );
          })}
        </div>
      </div>
      <p className="mt-2 text-[11px] text-text-3">
        Numbers are entry terms (· marks the no-op a new leader appends). The white tick is each node&apos;s commit index.
        {sampled &&
          " Each node is sampled separately, so under heavy write load a row can sit outside this window; its commit and last index stay on the right."}
      </p>
    </section>
  );
}
