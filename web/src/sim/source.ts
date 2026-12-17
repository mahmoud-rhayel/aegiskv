import type { ClusterEvent, ClusterSource, ClusterView, NodeView, RoleSample, TelemetryPoint } from "../model";
import { RaftSim } from "./raft";

const SAMPLE_MS = 500;
const HISTORY = 120; // 60 s of samples

function quantile(sorted: number[], q: number): number {
  if (sorted.length === 0) return 0;
  const i = Math.min(sorted.length - 1, Math.max(0, Math.ceil(q * sorted.length) - 1));
  return sorted[i]!;
}

/**
 * Drives the in-browser Raft model in slow motion. One real millisecond
 * advances `speed` model milliseconds, so messages are visible in flight.
 */
export class SimSource implements ClusterSource {
  readonly mode = "sim" as const;
  speed = 1 / 12;
  paused = false;
  private sim = new RaftSim({ seed: (Date.now() & 0xffff) | 1 });
  private last = 0;
  private nextSample = 0;
  private telemetry: TelemetryPoint[] = [];
  private roles: RoleSample[] = [];
  private events: ClusterEvent[] = [];
  private eventId = 1;
  private latencyOn = false;
  private running = false;

  configure(opts: { speed: number; paused: boolean }): void {
    this.speed = Math.min(1, Math.max(0.01, opts.speed));
    this.paused = opts.paused;
  }

  start(): void {
    this.running = true;
    this.last = 0;
    if (this.events.length === 0) this.pushEvent("info", "Simulation started: 5-node Raft cluster (model time, slow motion)");
  }

  stop(): void {
    this.running = false;
  }

  private pushEvent(level: ClusterEvent["level"], text: string, t = Date.now()): void {
    this.events = [{ id: this.eventId++, t, level, text }, ...this.events].slice(0, 60);
  }

  frame(now: number): ClusterView {
    if (this.running) {
      // Cap the per-frame step so a backgrounded tab does not fast-forward.
      const dt = this.last === 0 ? 16 : Math.min(now - this.last, 100);
      this.last = now;
      if (!this.paused) this.sim.step(dt * this.speed);
    }
    const wall = Date.now();
    for (const e of this.sim.drainEvents()) this.pushEvent(e.level, e.text, wall);
    if (wall >= this.nextSample) {
      this.nextSample = wall + SAMPLE_MS;
      this.sample(wall);
    }
    return {
      mode: "sim",
      wallTime: wall,
      nodes: this.nodes(),
      packets: this.sim.packets(),
      telemetry: this.telemetry,
      roles: this.roles,
      events: this.events,
      latencyInjected: this.latencyOn,
      partitioned: this.sim.partitioned,
      blasting: this.sim.now < this.sim.blastUntil,
      status: {
        ok: true,
        text: this.paused
          ? "Simulation paused"
          : `Simulated in your browser · ${this.speed >= 1 ? "real time" : `${Math.round(1 / this.speed)}× slow motion`}`,
      },
    };
  }

  private nodes(): NodeView[] {
    const msPerModelMs = 1 / this.speed;
    // Export the entries around the cluster's commit point plus each log's
    // tail, so the log view can show lagging followers and a growing leader.
    const maxCommit = Math.max(...this.sim.nodes.map((n) => n.commitIndex));
    const window = (id: number) => {
      const around = this.sim.logRange(id, maxCommit - 24, maxCommit + 24);
      const tail = this.sim.logTail(id, 24).filter((e) => e.index > maxCommit + 24);
      return [...around, ...tail];
    };
    return this.sim.nodes.map((n) => ({
      id: n.id,
      role: n.role,
      term: n.term,
      leaderId: n.leaderId,
      commitIndex: n.commitIndex,
      appliedIndex: n.appliedIndex,
      lastIndex: n.lastIndex(),
      snapshotIndex: n.snapIndex,
      keys: n.kv.size,
      log: window(n.id),
      recoversAt: n.role === "down" ? Date.now() + (n.downUntil - this.sim.now) * msPerModelMs : undefined,
      blocked: this.sim.blockedPeers(n.id),
      latencyMs: this.sim.extraLatency,
      reachable: n.role !== "down",
    }));
  }

  private sample(wall: number): void {
    const windowMs = 250; // model ms
    const { completions, errors } = this.sim.recent(windowMs);
    const perSec = 1000 / windowMs;
    const lat = completions.map((c) => c.latency).sort((a, b) => a - b);
    const writes = completions.filter((c) => c.kind === "write").length;
    this.telemetry = [
      ...this.telemetry,
      {
        t: wall,
        writes: writes * perSec,
        reads: (completions.length - writes) * perSec,
        errors: errors * perSec,
        p50: quantile(lat, 0.5),
        p99: quantile(lat, 0.99),
      },
    ].slice(-HISTORY);
    const roles: RoleSample["roles"] = {};
    for (const n of this.sim.nodes) roles[n.id] = n.role;
    this.roles = [...this.roles, { t: wall, roles }].slice(-HISTORY);
  }

  async killLeader(): Promise<void> {
    const lead = this.sim.leader();
    if (!lead) {
      this.pushEvent("warn", "No leader to kill right now");
      return;
    }
    this.sim.crash(lead.id, 700);
  }

  async crashNode(id: number): Promise<void> {
    if (!this.sim.isUp(id)) {
      this.pushEvent("info", `Node ${id} is already down`);
      return;
    }
    this.sim.crash(id, 700);
  }

  async partition(): Promise<void> {
    const lead = this.sim.leader();
    const ids = this.sim.nodes.map((n) => n.id);
    const a = lead?.id ?? 1;
    const others = ids.filter((id) => id !== a);
    const b = others[Math.floor(Math.random() * others.length)]!;
    this.sim.partition([a, b]);
  }

  async toggleLatency(): Promise<void> {
    this.latencyOn = !this.latencyOn;
    this.sim.setLatency(this.latencyOn);
  }

  async heal(): Promise<void> {
    this.latencyOn = false;
    this.sim.heal();
  }

  async blast(): Promise<void> {
    this.sim.blast(900);
  }
}
