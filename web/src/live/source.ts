import type {
  ClusterEvent,
  ClusterSource,
  ClusterView,
  LogSlot,
  NodeView,
  PacketKind,
  PacketView,
  Role,
  RoleSample,
  TelemetryPoint,
} from "../model";

// Shape of GET /v1/cluster/status (internal/server/httpapi.go StatusJSON).
interface PeerStats {
  sent: Record<string, number>;
  received: Record<string, number>;
  dropped: number;
  connected: boolean;
}

interface StatusJSON {
  node_id: number;
  up: boolean;
  down_until?: string;
  voters: number[];
  raft: {
    id: number;
    role: string;
    term: number;
    leader_id: number;
    commit_index: number;
    applied_index: number;
    first_index: number;
    last_index: number;
    snapshot_index: number;
    keys: number;
    log_window: { index: number; term: number; kind: string; key?: string }[] | null;
  };
  transport: Record<string, PeerStats>;
  faults: { blocked_peers: number[] | null; latency_ms: number; jitter_ms: number; drop_rate: number; isolated: boolean };
  telemetry: { ops_per_sec: number; by_op: Record<string, number> | null; errors_per_sec: number; p50_ms: number; p99_ms: number };
  load: { running: boolean };
}

const POLL_MS = 500;
const HISTORY = 120;
const PACKET_MS = 450;
const MAX_PACKETS = 160;
const KINDS: PacketKind[] = ["heartbeat", "append", "vote", "snapshot"];

interface LivePacket {
  id: number;
  from: number;
  to: number;
  kind: PacketKind;
  start: number;
  dropped: boolean;
}

function asRole(s: string): Role {
  switch (s) {
    case "leader":
    case "follower":
    case "candidate":
    case "pre-candidate":
    case "down":
      return s;
    default:
      return "follower";
  }
}

function asKind(s: string): LogSlot["kind"] {
  return s === "put" || s === "delete" ? s : "noop";
}

export class ApiError extends Error {}

/**
 * Adapter for a real AegisKV cluster. The dashboard container's reverse proxy
 * exposes each node's HTTPS admin API at /api/nodes/{id}/ over mTLS and adds
 * the dashboard's bearer token, so this code never sees a credential.
 */
export class LiveSource implements ClusterSource {
  readonly mode = "live" as const;
  private ids: number[] = [1, 2, 3, 4, 5];
  private status = new Map<number, StatusJSON>();
  private reachable = new Map<number, boolean>();
  private prevSent = new Map<string, number>();
  private livePackets: LivePacket[] = [];
  private packetId = 1;
  private telemetry: TelemetryPoint[] = [];
  private roles: RoleSample[] = [];
  private events: ClusterEvent[] = [];
  private eventId = 1;
  private timer: ReturnType<typeof setInterval> | undefined;
  private inFlight = false;
  private failures = 0;
  private latencyOn = false;
  private partitionOn = false;
  private blastUntil = 0;
  private lastRole = new Map<number, Role>();
  private lastLeaderSeen = 0;

  constructor(private readonly base = "/api/nodes") {}

  start(): void {
    if (this.timer !== undefined) return;
    if (this.events.length === 0) this.pushEvent("info", "Connecting to the live cluster through the dashboard gateway…");
    void this.poll();
    this.timer = setInterval(() => void this.poll(), POLL_MS);
  }

  stop(): void {
    if (this.timer !== undefined) clearInterval(this.timer);
    this.timer = undefined;
  }

  private pushEvent(level: ClusterEvent["level"], text: string): void {
    this.events = [{ id: this.eventId++, t: Date.now(), level, text }, ...this.events].slice(0, 60);
  }

  private async request(id: number, method: string, path: string, body?: unknown): Promise<unknown> {
    const res = await fetch(`${this.base}/${id}${path}`, {
      method,
      // The gateway requires X-Aegis-Console (a header no other origin can
      // send without a CORS preflight); the nodes require JSON on chaos calls.
      headers: { "X-Aegis-Console": "1", ...(method === "GET" ? {} : { "Content-Type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(2500),
    });
    const text = await res.text();
    let parsed: unknown = null;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }
    if (!res.ok) {
      const msg =
        typeof parsed === "object" && parsed !== null && "error" in parsed
          ? String((parsed as { error: { message?: string } }).error.message ?? res.statusText)
          : res.statusText;
      throw new ApiError(`node ${id}: ${res.status} ${msg}`);
    }
    return parsed;
  }

  private async poll(): Promise<void> {
    if (this.inFlight) return;
    this.inFlight = true;
    try {
      const results = await Promise.allSettled(
        this.ids.map((id) => this.request(id, "GET", "/v1/cluster/status") as Promise<StatusJSON>),
      );
      const now = Date.now();
      let any = false;
      results.forEach((r, i) => {
        const id = this.ids[i]!;
        if (r.status === "fulfilled") {
          any = true;
          this.reachable.set(id, true);
          this.ingest(id, r.value, now);
        } else {
          if (this.reachable.get(id) !== false) this.pushEvent("bad", `Node ${id} is unreachable`);
          this.reachable.set(id, false);
        }
      });
      if (any) {
        if (this.failures > 0 || this.status.size === 0) this.failures = 0;
        const first = results.find((r): r is PromiseFulfilledResult<StatusJSON> => r.status === "fulfilled");
        const voters = first?.value.voters;
        if (voters && voters.length > 0 && voters.join() !== this.ids.join()) this.ids = [...voters].sort((a, b) => a - b);
      } else {
        this.failures++;
      }
      this.sample(now);
      this.detectChanges();
    } finally {
      this.inFlight = false;
    }
  }

  private ingest(id: number, st: StatusJSON, now: number): void {
    this.status.set(id, st);
    for (const [peer, ps] of Object.entries(st.transport)) {
      const to = Number(peer);
      for (const kind of KINDS) {
        const key = `${id}>${to}:${kind}`;
        const cur = ps.sent[kind] ?? 0;
        const prev = this.prevSent.get(key);
        this.prevSent.set(key, cur);
        if (prev === undefined || cur <= prev) continue;
        // Show a representative, capped number of packets per edge and kind.
        const n = Math.min(cur - prev, kind === "append" ? 4 : 2);
        for (let k = 0; k < n; k++) {
          this.livePackets.push({
            id: this.packetId++,
            from: id,
            to,
            kind,
            start: now + (k * POLL_MS) / n,
            dropped: (st.faults.blocked_peers ?? []).includes(to) || st.faults.isolated,
          });
        }
      }
    }
    if (this.livePackets.length > MAX_PACKETS) this.livePackets = this.livePackets.slice(-MAX_PACKETS);
  }

  private nodeRole(id: number): Role {
    if (this.reachable.get(id) === false) return "down";
    const st = this.status.get(id);
    if (!st) return "down";
    return st.up ? asRole(st.raft.role) : "down";
  }

  private detectChanges(): void {
    for (const id of this.ids) {
      const role = this.nodeRole(id);
      const prev = this.lastRole.get(id);
      if (prev !== undefined && prev !== role) {
        const st = this.status.get(id);
        if (role === "leader") this.pushEvent("good", `Node ${id} became leader for term ${st?.raft.term ?? "?"}`);
        else if (role === "down") this.pushEvent("bad", `Node ${id} is down`);
        else if (prev === "down") this.pushEvent("good", `Node ${id} recovered and rejoined as ${role}`);
        else if (role === "candidate") this.pushEvent("warn", `Node ${id} started an election (term ${st?.raft.term ?? "?"})`);
      }
      this.lastRole.set(id, role);
    }
    const leaders = this.ids.filter((id) => this.nodeRole(id) === "leader");
    const lead = leaders.length === 1 ? leaders[0]! : 0;
    if (lead === 0 && this.lastLeaderSeen !== 0) this.pushEvent("warn", "Cluster has no leader: election in progress");
    this.lastLeaderSeen = lead;
  }

  private sample(now: number): void {
    let writes = 0;
    let reads = 0;
    let errors = 0;
    let p50 = 0;
    let p99 = 0;
    for (const id of this.ids) {
      const st = this.status.get(id);
      if (!st || this.reachable.get(id) === false) continue;
      const by = st.telemetry.by_op ?? {};
      writes += (by.put ?? 0) + (by.delete ?? 0);
      reads += (by.get ?? 0) + (by.scan ?? 0);
      errors += st.telemetry.errors_per_sec;
      if (st.telemetry.ops_per_sec > 0) {
        p50 = Math.max(p50, st.telemetry.p50_ms);
        p99 = Math.max(p99, st.telemetry.p99_ms);
      }
    }
    this.telemetry = [...this.telemetry, { t: now, writes, reads, errors, p50, p99 }].slice(-HISTORY);
    const roles: RoleSample["roles"] = {};
    for (const id of this.ids) roles[id] = this.nodeRole(id);
    this.roles = [...this.roles, { t: now, roles }].slice(-HISTORY);
  }

  frame(): ClusterView {
    const now = Date.now();
    this.livePackets = this.livePackets.filter((p) => now - p.start < PACKET_MS);
    const packets: PacketView[] = [];
    for (const p of this.livePackets) {
      if (p.start > now) continue;
      packets.push({
        id: p.id,
        from: p.from,
        to: p.to,
        kind: p.kind,
        response: false,
        progress: Math.min(1, (now - p.start) / PACKET_MS),
        dropped: p.dropped,
        size: p.kind === "append" ? 1 : 0,
      });
    }
    const nodes: NodeView[] = this.ids.map((id) => {
      const st = this.status.get(id);
      const role = this.nodeRole(id);
      const r = st?.raft;
      return {
        id,
        role,
        term: r?.term ?? 0,
        leaderId: r?.leader_id ?? 0,
        commitIndex: r?.commit_index ?? 0,
        appliedIndex: r?.applied_index ?? 0,
        lastIndex: r?.last_index ?? 0,
        snapshotIndex: r?.snapshot_index ?? 0,
        keys: r?.keys ?? 0,
        log: (r?.log_window ?? []).map((e) => ({ index: e.index, term: e.term, kind: asKind(e.kind), key: e.key })),
        recoversAt: st?.down_until ? Date.parse(st.down_until) : undefined,
        blocked: st?.faults.isolated ? this.ids.filter((x) => x !== id) : (st?.faults.blocked_peers ?? []),
        latencyMs: st?.faults.latency_ms ?? 0,
        reachable: this.reachable.get(id) !== false && st !== undefined,
      };
    });
    const loadRunning = [...this.status.values()].some((s) => s.load.running);
    const ok = this.failures === 0 && this.status.size > 0;
    const text =
      this.status.size === 0 && this.failures === 0
        ? "Connecting to live cluster…"
        : ok
          ? `Live cluster · ${nodes.filter((n) => n.reachable).length}/${nodes.length} nodes reporting`
          : "Live cluster unreachable. Start it with `docker compose up --build` and open http://localhost:3000";
    return {
      mode: "live",
      wallTime: now,
      nodes,
      packets,
      telemetry: this.telemetry,
      roles: this.roles,
      events: this.events,
      latencyInjected: this.latencyOn || nodes.some((n) => n.latencyMs > 0),
      partitioned: this.partitionOn || nodes.some((n) => n.blocked.length > 0),
      blasting: loadRunning || Date.now() < this.blastUntil,
      status: { ok, text },
    };
  }

  private leaderId(): number | undefined {
    return this.ids.find((id) => this.nodeRole(id) === "leader");
  }

  private async all(method: string, path: string, body?: unknown): Promise<void> {
    const results = await Promise.allSettled(this.ids.map((id) => this.request(id, method, path, body)));
    const failed = results.filter((r): r is PromiseRejectedResult => r.status === "rejected");
    for (const f of failed) this.pushEvent("warn", String(f.reason instanceof Error ? f.reason.message : f.reason));
  }

  private async guarded(label: string, fn: () => Promise<void>): Promise<void> {
    try {
      await fn();
    } catch (err) {
      this.pushEvent("bad", `${label} failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async killLeader(): Promise<void> {
    const lead = this.leaderId();
    if (lead === undefined) {
      this.pushEvent("warn", "No leader to kill right now");
      return;
    }
    await this.crashNode(lead);
  }

  async crashNode(id: number): Promise<void> {
    if (this.nodeRole(id) === "down") {
      this.pushEvent("info", `Node ${id} is already down`);
      return;
    }
    const wasLeader = this.nodeRole(id) === "leader";
    await this.guarded(`Crash node ${id}`, async () => {
      await this.request(id, "POST", "/v1/chaos/crash", { down_ms: 8000 });
      this.pushEvent("bad", `Crashed ${wasLeader ? "leader " : ""}node ${id} (restarts in 8 s)`);
    });
  }

  async partition(): Promise<void> {
    const lead = this.leaderId() ?? this.ids[0]!;
    const rest = this.ids.filter((id) => id !== lead);
    const buddy = rest[Math.floor(Math.random() * rest.length)]!;
    const minority = [lead, buddy];
    const majority = this.ids.filter((id) => !minority.includes(id));
    await this.guarded("Partition", async () => {
      await Promise.all(
        this.ids.map((id) =>
          this.request(id, "PUT", "/v1/chaos/faults", {
            blocked_peers: minority.includes(id) ? majority : minority,
            latency_ms: this.latencyOn ? 120 : 0,
            jitter_ms: this.latencyOn ? 60 : 0,
          }),
        ),
      );
      this.partitionOn = true;
      this.pushEvent("bad", `Network partition: {${minority.join(", ")}} | {${majority.join(", ")}}`);
    });
  }

  async toggleLatency(): Promise<void> {
    const on = !this.latencyOn;
    await this.guarded("Latency", async () => {
      await Promise.all(
        this.ids.map((id) => {
          const blocked = this.status.get(id)?.faults.blocked_peers ?? [];
          return this.request(id, "PUT", "/v1/chaos/faults", {
            blocked_peers: blocked,
            latency_ms: on ? 120 : 0,
            jitter_ms: on ? 60 : 0,
          });
        }),
      );
      this.latencyOn = on;
      this.pushEvent(on ? "warn" : "info", on ? "Injected 120 ± 60 ms latency on every link" : "Latency injection removed");
    });
  }

  async heal(): Promise<void> {
    await this.guarded("Heal", async () => {
      await this.all("DELETE", "/v1/chaos/faults");
      await this.all("POST", "/v1/chaos/recover");
      this.latencyOn = false;
      this.partitionOn = false;
      this.pushEvent("good", "Healed: faults cleared and crashed nodes restarted");
    });
  }

  async blast(): Promise<void> {
    await this.guarded("Blast", async () => {
      await this.all("POST", "/v1/chaos/load", { duration_ms: 10000, concurrency: 32 });
      this.blastUntil = Date.now() + 10000;
      this.pushEvent("warn", "Blasting write traffic from every node for 10 s");
    });
  }
}
