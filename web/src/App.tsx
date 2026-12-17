import { useCallback, useEffect, useMemo, useState } from "react";
import { motion } from "motion/react";
import type { ClusterSource, ClusterView } from "./model";
import { SimSource } from "./sim/source";
import { LiveSource } from "./live/source";
import { Header, REPO_URL } from "./components/Header";
import { Topology, TopologyLegend } from "./components/Topology";
import { ChaosPanel } from "./components/ChaosPanel";
import { StatTiles } from "./components/StatTiles";
import { Telemetry } from "./components/Telemetry";
import { RoleTimeline } from "./components/RoleTimeline";
import { RaftLog } from "./components/RaftLog";
import { EventFeed } from "./components/EventFeed";

type Mode = "sim" | "live";
const LIVE_AVAILABLE = !__PAGES__;

function initialMode(): Mode {
  const q = new URLSearchParams(window.location.search).get("mode");
  if (q === "sim") return "sim";
  if (q === "live" && LIVE_AVAILABLE) return "live";
  return LIVE_AVAILABLE ? "live" : "sim";
}

function makeSource(mode: Mode): ClusterSource {
  return mode === "live" ? new LiveSource() : new SimSource();
}

export function App() {
  const [mode, setMode] = useState<Mode>(initialMode);
  const source = useMemo(() => makeSource(mode), [mode]);
  const [view, setView] = useState<ClusterView | null>(null);
  const [speed, setSpeed] = useState(1 / 12);
  const [paused, setPaused] = useState(false);

  useEffect(() => {
    if (source instanceof SimSource) source.configure({ speed, paused });
  }, [source, speed, paused]);

  useEffect(() => {
    source.start();
    let raf = 0;
    const loop = (now: number) => {
      setView(source.frame(now));
      raf = requestAnimationFrame(loop);
    };
    raf = requestAnimationFrame(loop);
    return () => {
      cancelAnimationFrame(raf);
      source.stop();
    };
  }, [source]);

  const changeMode = useCallback((m: Mode) => {
    setMode(m);
    const url = new URL(window.location.href);
    url.searchParams.set("mode", m);
    window.history.replaceState(null, "", url);
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.metaKey || e.ctrlKey || e.altKey || e.repeat) return;
      const t = e.target as HTMLElement | null;
      if (t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.isContentEditable)) return;
      const actions: Record<string, () => Promise<void>> = {
        k: () => source.killLeader(),
        p: () => source.partition(),
        l: () => source.toggleLatency(),
        h: () => source.heal(),
        b: () => source.blast(),
      };
      const run = actions[e.key.toLowerCase()];
      if (run) {
        e.preventDefault();
        void run();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [source]);

  const crashNode = useCallback((id: number) => void source.crashNode(id), [source]);

  if (!view || view.mode !== source.mode) {
    return <div className="grid min-h-screen place-items-center text-text-2">Starting…</div>;
  }

  const simulated = view.mode === "sim";
  const hasLeader = view.nodes.some((n) => n.role === "leader");
  const ids = view.nodes.map((n) => n.id);

  return (
    <div className="mx-auto max-w-[1480px] px-4 py-5 sm:px-6">
      <Header
        mode={mode}
        onMode={changeMode}
        liveAvailable={LIVE_AVAILABLE}
        status={view.status}
        speed={speed}
        onSpeed={setSpeed}
        paused={paused}
        onPause={() => setPaused((p) => !p)}
      />

      {__PAGES__ && (
        <p className="mt-4 rounded-xl border border-line bg-surface-2/70 px-4 py-2.5 text-[12px] text-text-2">
          This public demo runs a faithful Raft model in your browser: PreVote, CheckQuorum, leader leases,
          ReadIndex reads, pipelined replication and snapshots. Every number shown is <strong className="text-text">simulated</strong>.
          To drive the real Go cluster over mTLS, run <code className="rounded bg-surface-3 px-1.5 py-0.5 text-text">docker compose up --build</code>{" "}
          from the{" "}
          <a className="text-follower underline-offset-2 hover:underline" href={REPO_URL} target="_blank" rel="noreferrer noopener">
            repository
          </a>{" "}
          and open http://localhost:3000.
        </p>
      )}

      <div className="mt-5">
        <StatTiles nodes={view.nodes} last={view.telemetry[view.telemetry.length - 1]} simulated={simulated} />
      </div>

      <main className="mt-4 grid gap-4 xl:grid-cols-12">
        <motion.section
          initial={{ opacity: 0, y: 8 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ duration: 0.4 }}
          className="card grid-bg relative flex flex-col overflow-hidden p-4 xl:col-span-7"
          aria-labelledby="topology-title"
        >
          <div className="flex flex-wrap items-baseline justify-between gap-2">
            <h2 id="topology-title" className="card-title">
              Cluster topology
            </h2>
            <span className="text-[11px] text-text-3">
              {simulated ? "Simulated · model time" : "Live · packets derived from transport counters"}
            </span>
          </div>
          <div className="mx-auto flex w-full max-w-[760px] flex-1 items-center">
            <Topology
              nodes={view.nodes}
              packets={view.packets}
              latencyInjected={view.latencyInjected}
              partitioned={view.partitioned}
              blasting={view.blasting}
              now={view.wallTime}
              onNodeClick={crashNode}
            />
          </div>
          <TopologyLegend />
        </motion.section>

        <div className="flex flex-col gap-4 xl:col-span-5">
          <ChaosPanel
            actions={source}
            latencyInjected={view.latencyInjected}
            partitioned={view.partitioned}
            blasting={view.blasting}
            hasLeader={hasLeader}
            live={!simulated}
          />
          {/* The feed fills whatever height the topology card sets for this row. */}
          <div className="relative min-h-[280px] flex-1">
            <div className="absolute inset-0 [&>section]:h-full">
              <EventFeed events={view.events} />
            </div>
          </div>
        </div>

        <div className="xl:col-span-12">
          <Telemetry telemetry={view.telemetry} simulated={simulated} />
        </div>

        <div className="xl:col-span-7">
          <RaftLog nodes={view.nodes} sampled={!simulated} />
        </div>
        <div className="xl:col-span-5">
          <RoleTimeline samples={view.roles} ids={ids} />
        </div>
      </main>

      <footer className="mt-8 flex flex-wrap items-center justify-between gap-2 border-t border-line pt-4 text-[11px] text-text-3">
        <span>AegisKV · Apache-2.0 · Raft over gRPC with TLS 1.3 mutual authentication</span>
        <a className="hover:text-text-2" href={REPO_URL} target="_blank" rel="noreferrer noopener">
          {REPO_URL.replace("https://", "")}
        </a>
      </footer>
    </div>
  );
}
