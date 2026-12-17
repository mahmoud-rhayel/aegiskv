// Shared view model rendered by the dashboard. Both data sources (the
// in-browser Raft simulation and the live cluster adapter) produce it.

export type Role = "follower" | "pre-candidate" | "candidate" | "leader" | "down";

export type PacketKind = "heartbeat" | "append" | "vote" | "snapshot";

export interface LogSlot {
  index: number;
  term: number;
  kind: "noop" | "put" | "delete";
  key?: string;
}

export interface NodeView {
  id: number;
  role: Role;
  term: number;
  leaderId: number;
  commitIndex: number;
  appliedIndex: number;
  lastIndex: number;
  snapshotIndex: number;
  keys: number;
  log: LogSlot[];
  /** Epoch ms when a crashed node recovers, if known. */
  recoversAt?: number;
  /** Peers this node cannot reach (fault-injected). */
  blocked: number[];
  latencyMs: number;
  reachable: boolean;
}

export interface PacketView {
  id: number;
  from: number;
  to: number;
  kind: PacketKind;
  response: boolean;
  /** 0..1 along the edge. */
  progress: number;
  dropped: boolean;
  size: number;
}

export interface TelemetryPoint {
  t: number; // epoch ms (wall clock)
  writes: number; // ops/s
  reads: number; // ops/s
  errors: number; // ops/s
  p50: number; // ms
  p99: number; // ms
}

export interface RoleSample {
  t: number;
  roles: Record<number, Role>;
}

export type EventLevel = "info" | "good" | "warn" | "bad";

export interface ClusterEvent {
  id: number;
  t: number;
  level: EventLevel;
  text: string;
}

export interface ClusterView {
  mode: "sim" | "live";
  /** Wall-clock time (epoch ms) this frame was produced. */
  wallTime: number;
  nodes: NodeView[];
  packets: PacketView[];
  telemetry: TelemetryPoint[];
  roles: RoleSample[];
  events: ClusterEvent[];
  latencyInjected: boolean;
  partitioned: boolean;
  blasting: boolean;
  /** Human-readable data-source status (e.g. connection problems). */
  status: { ok: boolean; text: string };
}

export interface ChaosActions {
  killLeader(): Promise<void>;
  crashNode(id: number): Promise<void>;
  partition(): Promise<void>;
  toggleLatency(): Promise<void>;
  heal(): Promise<void>;
  blast(): Promise<void>;
}

export interface ClusterSource extends ChaosActions {
  readonly mode: "sim" | "live";
  start(): void;
  stop(): void;
  /** Called once per animation frame; returns the current view. */
  frame(now: number): ClusterView;
}

export const ROLE_LABEL: Record<Role, string> = {
  leader: "Leader",
  follower: "Follower",
  candidate: "Candidate",
  "pre-candidate": "Pre-candidate",
  down: "Down",
};
