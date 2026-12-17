// A faithful, deterministic Raft model for the browser. It mirrors the Go
// implementation's behaviour — PreVote, CheckQuorum, leader-lease vote
// rejection, ReadIndex reads, pipelined AppendEntries, fast log
// backtracking, snapshots/InstallSnapshot and fault injection — so the
// GitHub Pages demo shows the same dynamics as the real cluster.
//
// Time is "model time" in milliseconds. The dashboard advances it in slow
// motion so individual messages are visible.

import type { LogSlot, PacketKind, PacketView, Role } from "../model";

export interface SimConfig {
  nodes: number;
  heartbeatMs: number;
  electionMinMs: number;
  electionMaxMs: number;
  netBaseMs: number;
  netJitterMs: number;
  maxBatch: number;
  maxInflight: number;
  compactThreshold: number;
  seed: number;
}

export const DEFAULT_CONFIG: SimConfig = {
  nodes: 5,
  // Election timeouts are ~20x the one-way delay, as Raft requires (election
  // timeout >> broadcast time); tuned so failover completes in ~250 ms of
  // model time with a low split-vote rate.
  heartbeatMs: 35,
  electionMinMs: 160,
  electionMaxMs: 360,
  netBaseMs: 8,
  netJitterMs: 3,
  maxBatch: 64,
  maxInflight: 2,
  compactThreshold: 400,
  seed: 0x5eed,
};

type MsgType = "app" | "appResp" | "vote" | "voteResp" | "prevote" | "prevoteResp" | "snap" | "snapResp";

interface Entry {
  term: number;
  kind: "noop" | "put";
  key?: string;
}

interface Msg {
  id: number;
  type: MsgType;
  from: number;
  to: number;
  term: number;
  prevIndex: number;
  prevTerm: number;
  entries: Entry[];
  commit: number;
  success: boolean;
  matchIndex: number;
  rejectHint: number;
  lastIndex: number;
  lastTerm: number;
  granted: boolean;
  round: number;
  snapIndex: number;
  snapTerm: number;
  snapKeys: Set<string> | null;
  /** Entries carried by the request (echoed in responses for flow control). */
  carried: number;
  sentAt: number;
  deliverAt: number;
  fullDelay: number;
  dropped: boolean;
}

interface PendingWrite {
  term: number;
  start: number;
}

interface PendingRead {
  start: number;
  round: number;
}

class SimNode {
  role: Role = "follower";
  term = 0;
  votedFor = 0;
  leaderId = 0;
  snapIndex = 0;
  snapTerm = 0;
  snapKeys = new Set<string>();
  entries: Entry[] = [];
  commitIndex = 0;
  kv = new Set<string>();
  appliedIndex = 0;
  electionDeadline = 0;
  heartbeatDue = 0;
  lastLeaderContact = -Infinity;
  votes = new Set<number>();
  next = new Map<number, number>();
  match = new Map<number, number>();
  inflight = new Map<number, number>();
  lastAck = new Map<number, number>();
  lastQuorumCheck = 0;
  round = 0;
  roundAcks = new Map<number, Set<number>>();
  pendingWrites = new Map<number, PendingWrite>();
  pendingReads: PendingRead[] = [];
  downUntil = 0;
  constructor(readonly id: number) {}

  lastIndex(): number {
    return this.snapIndex + this.entries.length;
  }
  /** Term at index i, or -1 if unknown (compacted or beyond the log). */
  termAt(i: number): number {
    if (i === this.snapIndex) return this.snapTerm;
    if (i < this.snapIndex || i > this.lastIndex()) return -1;
    return this.entries[i - this.snapIndex - 1]!.term;
  }
  entryAt(i: number): Entry | undefined {
    return this.entries[i - this.snapIndex - 1];
  }
  lastTerm(): number {
    return this.termAt(this.lastIndex());
  }
}

export type SimEventLevel = "info" | "good" | "warn" | "bad";

export interface SimEvent {
  at: number;
  level: SimEventLevel;
  text: string;
}

export interface Completion {
  at: number;
  latency: number;
  kind: "write" | "read";
}

/** Mulberry32: small, fast, deterministic PRNG. */
function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const KIND_OF: Record<MsgType, PacketKind> = {
  app: "append",
  appResp: "append",
  vote: "vote",
  voteResp: "vote",
  prevote: "vote",
  prevoteResp: "vote",
  snap: "snapshot",
  snapResp: "snapshot",
};

export class RaftSim {
  readonly cfg: SimConfig;
  now = 0;
  /** Sub-tick model time not yet simulated (0 <= carry < 1). */
  private carry = 0;
  readonly nodes: SimNode[];
  private msgs: Msg[] = [];
  private nextMsgId = 1;
  private readonly rng: () => number;
  private blocked = new Set<string>();
  extraLatency = 0;
  extraJitter = 0;
  writeRate = 120; // per model second
  readRate = 150;
  blastRate = 900;
  blastUntil = 0;
  private writeAcc = 0;
  private readAcc = 0;
  private keySeq = 0;

  /** Raft safety monitors (exercised by the test-suite). */
  readonly leadersByTerm = new Map<number, number>();
  readonly committedTerms = new Map<number, number>();
  readonly violations: string[] = [];

  private eventQueue: SimEvent[] = [];
  private completions: Completion[] = [];
  private errorTimes: number[] = [];

  constructor(cfg: Partial<SimConfig> = {}) {
    this.cfg = { ...DEFAULT_CONFIG, ...cfg };
    this.rng = mulberry32(this.cfg.seed);
    this.nodes = [];
    for (let i = 1; i <= this.cfg.nodes; i++) {
      const n = new SimNode(i);
      n.electionDeadline = this.electionTimeout();
      this.nodes.push(n);
    }
  }

  // ------------------------------------------------------------ helpers

  private quorum(): number {
    return Math.floor(this.cfg.nodes / 2) + 1;
  }
  private node(id: number): SimNode {
    return this.nodes[id - 1]!;
  }
  private electionTimeout(): number {
    const { electionMinMs: lo, electionMaxMs: hi } = this.cfg;
    return this.now + lo + this.rng() * (hi - lo);
  }
  private emit(level: SimEventLevel, text: string): void {
    this.eventQueue.push({ at: this.now, level, text });
  }
  private linkKey(a: number, b: number): string {
    return a < b ? `${a}-${b}` : `${b}-${a}`;
  }
  isBlocked(a: number, b: number): boolean {
    return this.blocked.has(this.linkKey(a, b));
  }
  get partitioned(): boolean {
    return this.blocked.size > 0;
  }
  isUp(id: number): boolean {
    return this.node(id).role !== "down";
  }

  private send(partial: Partial<Msg> & Pick<Msg, "type" | "from" | "to" | "term">): void {
    const delay = this.cfg.netBaseMs + this.extraLatency + this.rng() * (this.cfg.netJitterMs + this.extraJitter);
    const dropped = this.isBlocked(partial.from, partial.to);
    const m: Msg = {
      id: this.nextMsgId++,
      prevIndex: 0,
      prevTerm: 0,
      entries: [],
      commit: 0,
      success: false,
      matchIndex: 0,
      rejectHint: 0,
      lastIndex: 0,
      lastTerm: 0,
      granted: false,
      round: 0,
      snapIndex: 0,
      snapTerm: 0,
      snapKeys: null,
      carried: 0,
      ...partial,
      sentAt: this.now,
      fullDelay: delay,
      deliverAt: this.now + (dropped ? delay / 2 : delay),
      dropped,
    };
    this.msgs.push(m);
  }

  // ------------------------------------------------------------ main loop

  /**
   * Advance model time by dt milliseconds. The model runs in fixed 1 ms ticks;
   * a fractional remainder carries over to the next call so per-tick work
   * (client load, timers) stays exact at any playback speed.
   */
  step(dt: number): void {
    this.carry += dt;
    while (this.carry >= 1) {
      this.carry -= 1;
      this.now += 1;
      this.tick();
    }
  }

  private tick(): void {
    // Deliver due messages in send order.
    if (this.msgs.length > 0) {
      const due: Msg[] = [];
      const rest: Msg[] = [];
      for (const m of this.msgs) (m.deliverAt <= this.now ? due : rest).push(m);
      this.msgs = rest;
      for (const m of due) {
        if (m.dropped) continue;
        const to = this.node(m.to);
        if (to.role === "down") continue;
        this.receive(to, m);
      }
    }
    for (const n of this.nodes) {
      if (n.role === "down") {
        if (n.downUntil > 0 && this.now >= n.downUntil) this.recover(n);
        continue;
      }
      if (n.role === "leader") {
        if (this.now >= n.heartbeatDue) this.broadcast(n);
        this.checkQuorum(n);
      } else if (this.now >= n.electionDeadline) {
        this.startPreVote(n);
      }
    }
    this.clientLoad();
  }

  private clientLoad(): void {
    const writeRate = this.now < this.blastUntil ? this.blastRate : this.writeRate;
    this.writeAcc += writeRate / 1000;
    this.readAcc += this.readRate / 1000;
    const leader = this.leader();
    while (this.writeAcc >= 1) {
      this.writeAcc -= 1;
      if (!leader) {
        this.errorTimes.push(this.now);
        continue;
      }
      this.propose(leader, `user:${String(this.keySeq++ % 1000).padStart(4, "0")}`);
    }
    while (this.readAcc >= 1) {
      this.readAcc -= 1;
      if (!leader) {
        this.errorTimes.push(this.now);
        continue;
      }
      leader.pendingReads.push({ start: this.now, round: leader.round + 1 });
    }
  }

  /** The node clients currently believe is leader (the highest-term one). */
  leader(): SimNode | undefined {
    let best: SimNode | undefined;
    for (const n of this.nodes) {
      if (n.role === "leader" && (!best || n.term > best.term)) best = n;
    }
    return best;
  }

  // ------------------------------------------------------------ roles

  private becomeFollower(n: SimNode, term: number, leader: number): void {
    const wasLeader = n.role === "leader";
    if (term > n.term) {
      n.term = term;
      n.votedFor = 0;
    }
    n.role = "follower";
    n.leaderId = leader;
    n.votes.clear();
    n.electionDeadline = this.electionTimeout();
    if (wasLeader) this.failPending(n);
  }

  private failPending(n: SimNode): void {
    for (let i = 0; i < n.pendingWrites.size; i++) this.errorTimes.push(this.now);
    for (let i = 0; i < n.pendingReads.length; i++) this.errorTimes.push(this.now);
    n.pendingWrites.clear();
    n.pendingReads = [];
    n.roundAcks.clear();
  }

  private startPreVote(n: SimNode): void {
    n.role = "pre-candidate";
    n.leaderId = 0;
    n.votes = new Set([n.id]);
    n.electionDeadline = this.electionTimeout();
    for (const p of this.nodes) {
      if (p.id === n.id) continue;
      this.send({ type: "prevote", from: n.id, to: p.id, term: n.term + 1, lastIndex: n.lastIndex(), lastTerm: n.lastTerm() });
    }
  }

  private startElection(n: SimNode): void {
    n.term += 1;
    n.role = "candidate";
    n.votedFor = n.id;
    n.leaderId = 0;
    n.votes = new Set([n.id]);
    n.electionDeadline = this.electionTimeout();
    this.emit("warn", `Node ${n.id} started an election for term ${n.term}`);
    for (const p of this.nodes) {
      if (p.id === n.id) continue;
      this.send({ type: "vote", from: n.id, to: p.id, term: n.term, lastIndex: n.lastIndex(), lastTerm: n.lastTerm() });
    }
  }

  private becomeLeader(n: SimNode): void {
    n.role = "leader";
    n.leaderId = n.id;
    const prev = this.leadersByTerm.get(n.term);
    if (prev !== undefined && prev !== n.id) {
      this.violations.push(`two leaders in term ${n.term}: ${prev} and ${n.id}`);
    }
    this.leadersByTerm.set(n.term, n.id);
    for (const p of this.nodes) {
      if (p.id === n.id) continue;
      n.next.set(p.id, n.lastIndex() + 1);
      n.match.set(p.id, 0);
      n.inflight.set(p.id, 0);
      n.lastAck.set(p.id, this.now);
    }
    n.lastQuorumCheck = this.now;
    n.round = 0;
    n.roundAcks.clear();
    // A no-op from the new term lets the leader commit earlier entries.
    n.entries.push({ term: n.term, kind: "noop" });
    this.emit("good", `Node ${n.id} elected leader for term ${n.term}`);
    this.broadcast(n);
  }

  private upToDate(n: SimNode, lastIndex: number, lastTerm: number): boolean {
    return lastTerm > n.lastTerm() || (lastTerm === n.lastTerm() && lastIndex >= n.lastIndex());
  }

  /** Leader-lease rule: ignore campaigns while a live leader is heard. */
  private inLease(n: SimNode): boolean {
    return n.role === "leader" || this.now - n.lastLeaderContact < this.cfg.electionMinMs;
  }

  private checkQuorum(n: SimNode): void {
    if (this.now - n.lastQuorumCheck < this.cfg.electionMinMs) return;
    n.lastQuorumCheck = this.now;
    let active = 1;
    for (const [, t] of n.lastAck) if (this.now - t <= this.cfg.electionMinMs) active++;
    if (active < this.quorum()) {
      this.emit("bad", `Leader ${n.id} lost its quorum and stepped down (CheckQuorum)`);
      this.becomeFollower(n, n.term, 0);
    }
  }

  // ------------------------------------------------------------ replication

  private propose(leader: SimNode, key: string): void {
    leader.entries.push({ term: leader.term, kind: "put", key });
    leader.pendingWrites.set(leader.lastIndex(), { term: leader.term, start: this.now });
    for (const p of this.nodes) {
      if (p.id !== leader.id && (leader.inflight.get(p.id) ?? 0) < this.cfg.maxInflight) {
        this.sendAppend(leader, p.id, false);
      }
    }
    this.maybeCommit(leader);
  }

  private broadcast(n: SimNode): void {
    n.round += 1;
    n.roundAcks.set(n.round, new Set([n.id]));
    n.heartbeatDue = this.now + this.cfg.heartbeatMs;
    for (const p of this.nodes) if (p.id !== n.id) this.sendAppend(n, p.id, true);
  }

  private sendAppend(n: SimNode, to: number, heartbeat: boolean): void {
    const next = n.next.get(to) ?? n.lastIndex() + 1;
    if (next <= n.snapIndex) {
      if ((n.inflight.get(to) ?? 0) > 0 && !heartbeat) return;
      n.inflight.set(to, (n.inflight.get(to) ?? 0) + 1);
      this.send({
        type: "snap", from: n.id, to, term: n.term, snapIndex: n.snapIndex, snapTerm: n.snapTerm,
        snapKeys: new Set(n.snapKeys), round: n.round, carried: 1,
      });
      return;
    }
    const prevIndex = next - 1;
    const last = Math.min(n.lastIndex(), prevIndex + this.cfg.maxBatch);
    const entries: Entry[] = [];
    for (let i = next; i <= last; i++) entries.push(n.entryAt(i)!);
    if (!heartbeat && entries.length === 0) return;
    if (entries.length > 0) {
      n.inflight.set(to, (n.inflight.get(to) ?? 0) + 1);
      n.next.set(to, last + 1); // optimistic pipelining
    }
    this.send({
      type: "app", from: n.id, to, term: n.term, prevIndex, prevTerm: n.termAt(prevIndex),
      entries, commit: n.commitIndex, round: n.round, carried: entries.length,
    });
  }

  private maybeCommit(n: SimNode): void {
    for (let idx = n.lastIndex(); idx > n.commitIndex; idx--) {
      if (n.termAt(idx) !== n.term) break; // only current-term entries commit by counting
      let count = 1;
      for (const [, m] of n.match) if (m >= idx) count++;
      if (count >= this.quorum()) {
        this.advanceCommit(n, idx);
        break;
      }
    }
  }

  private advanceCommit(n: SimNode, idx: number): void {
    if (idx <= n.commitIndex) return;
    for (let i = n.commitIndex + 1; i <= idx; i++) {
      const t = n.termAt(i);
      const known = this.committedTerms.get(i);
      if (known !== undefined && known !== t) {
        this.violations.push(`node ${n.id} committed index ${i} with term ${t}, previously ${known}`);
      }
      this.committedTerms.set(i, t);
      const e = n.entryAt(i);
      if (e?.kind === "put" && e.key) n.kv.add(e.key);
      if (n.role === "leader") {
        const p = n.pendingWrites.get(i);
        if (p) {
          n.pendingWrites.delete(i);
          if (p.term === t) this.completions.push({ at: this.now, latency: this.now - p.start, kind: "write" });
          else this.errorTimes.push(this.now);
        }
      }
    }
    n.commitIndex = idx;
    n.appliedIndex = idx;
    if (n.entries.length > this.cfg.compactThreshold) this.compact(n);
  }

  /**
   * Snapshot and truncate the log. A leader keeps entries that recently
   * active followers still need, so only nodes that were down or cut off
   * fall behind the snapshot and must install it.
   */
  private compact(n: SimNode): void {
    let upTo = n.commitIndex;
    if (n.role === "leader") {
      for (const [id, m] of n.match) {
        if (this.now - (n.lastAck.get(id) ?? -Infinity) <= this.cfg.electionMaxMs) upTo = Math.min(upTo, m);
      }
    }
    if (upTo - n.snapIndex < this.cfg.compactThreshold / 2) return;
    // The model only has puts, so the snapshot's key set is exactly the old
    // snapshot plus every key written up to the new snapshot index.
    for (let i = n.snapIndex + 1; i <= upTo; i++) {
      const e = n.entryAt(i);
      if (e?.kind === "put" && e.key) n.snapKeys.add(e.key);
    }
    n.snapTerm = n.termAt(upTo);
    n.entries = n.entries.slice(upTo - n.snapIndex);
    n.snapIndex = upTo;
  }

  private completeReads(n: SimNode, round: number): void {
    const acks = n.roundAcks.get(round);
    if (!acks || acks.size < this.quorum()) return;
    // ReadIndex: leadership confirmed for this round; serve reads queued
    // before it (the leader's state machine is current once it has
    // committed an entry from its own term).
    if (n.termAt(n.commitIndex) !== n.term) return;
    const keep: PendingRead[] = [];
    for (const r of n.pendingReads) {
      if (r.round <= round) this.completions.push({ at: this.now, latency: this.now - r.start, kind: "read" });
      else keep.push(r);
    }
    n.pendingReads = keep;
    for (const k of [...n.roundAcks.keys()]) if (k <= round) n.roundAcks.delete(k);
  }

  // ------------------------------------------------------------ message handling

  private receive(n: SimNode, m: Msg): void {
    switch (m.type) {
      case "prevote": {
        const grant = m.term > n.term && !this.inLease(n) && this.upToDate(n, m.lastIndex, m.lastTerm);
        this.send({ type: "prevoteResp", from: n.id, to: m.from, term: grant ? m.term : n.term, granted: grant });
        return;
      }
      case "prevoteResp": {
        if (n.role !== "pre-candidate") return;
        if (m.granted && m.term === n.term + 1) {
          n.votes.add(m.from);
          if (n.votes.size >= this.quorum()) this.startElection(n);
        } else if (!m.granted && m.term > n.term) {
          this.becomeFollower(n, m.term, 0);
        }
        return;
      }
      case "vote": {
        if (m.term > n.term) {
          if (this.inLease(n)) return; // a live leader exists; ignore the disruptive campaign
          this.becomeFollower(n, m.term, 0);
        }
        const grant = m.term === n.term && (n.votedFor === 0 || n.votedFor === m.from) && this.upToDate(n, m.lastIndex, m.lastTerm);
        if (grant) {
          n.votedFor = m.from;
          n.electionDeadline = this.electionTimeout();
        }
        this.send({ type: "voteResp", from: n.id, to: m.from, term: n.term, granted: grant });
        return;
      }
      case "voteResp": {
        if (m.term > n.term) {
          this.becomeFollower(n, m.term, 0);
          return;
        }
        if (n.role !== "candidate" || m.term !== n.term || !m.granted) return;
        n.votes.add(m.from);
        if (n.votes.size >= this.quorum()) this.becomeLeader(n);
        return;
      }
      case "app":
      case "snap": {
        if (m.term < n.term) {
          this.send({ type: m.type === "app" ? "appResp" : "snapResp", from: n.id, to: m.from, term: n.term, success: false, round: m.round, carried: m.carried });
          return;
        }
        if (n.role !== "follower" || m.term > n.term || n.leaderId !== m.from) this.becomeFollower(n, m.term, m.from);
        n.lastLeaderContact = this.now;
        n.electionDeadline = this.electionTimeout();
        if (m.type === "snap") this.handleSnapshot(n, m);
        else this.handleAppend(n, m);
        return;
      }
      case "appResp":
      case "snapResp": {
        if (m.term > n.term) {
          this.becomeFollower(n, m.term, 0);
          return;
        }
        if (n.role !== "leader" || m.term < n.term) return;
        n.lastAck.set(m.from, this.now);
        if (m.carried > 0) n.inflight.set(m.from, Math.max(0, (n.inflight.get(m.from) ?? 0) - 1));
        const acks = n.roundAcks.get(m.round);
        if (acks) {
          acks.add(m.from);
          this.completeReads(n, m.round);
        }
        if (m.success) {
          const match = Math.max(n.match.get(m.from) ?? 0, m.matchIndex);
          n.match.set(m.from, match);
          n.next.set(m.from, Math.max(n.next.get(m.from) ?? 0, match + 1));
          this.maybeCommit(n);
          if ((n.next.get(m.from) ?? 0) <= n.lastIndex()) this.sendAppend(n, m.from, false);
        } else {
          n.inflight.set(m.from, 0);
          const match = n.match.get(m.from) ?? 0;
          n.next.set(m.from, Math.max(match + 1, Math.min((n.next.get(m.from) ?? 1) - 1, m.rejectHint + 1)));
          this.sendAppend(n, m.from, true);
        }
        return;
      }
    }
  }

  private handleAppend(n: SimNode, m: Msg): void {
    const reply = (success: boolean, matchIndex: number, rejectHint = 0) =>
      this.send({ type: "appResp", from: n.id, to: m.from, term: n.term, success, matchIndex, rejectHint, round: m.round, carried: m.carried });
    if (m.prevIndex < n.commitIndex) {
      // Already committed locally (a duplicate or reordered append): report
      // the commit index so the leader can move on.
      reply(true, n.commitIndex);
      return;
    }
    if (n.termAt(m.prevIndex) !== m.prevTerm) {
      reply(false, 0, Math.min(m.prevIndex - 1, n.lastIndex()));
      return;
    }
    let idx = m.prevIndex;
    for (const e of m.entries) {
      idx++;
      const existing = n.termAt(idx);
      if (existing === e.term) continue;
      if (existing !== -1) {
        if (idx <= n.commitIndex) {
          this.violations.push(`node ${n.id} asked to overwrite committed index ${idx}`);
          return;
        }
        n.entries = n.entries.slice(0, idx - n.snapIndex - 1);
      }
      n.entries.push(e);
    }
    const lastNew = m.prevIndex + m.entries.length;
    if (m.commit > n.commitIndex) this.advanceCommit(n, Math.min(m.commit, lastNew));
    reply(true, lastNew);
  }

  private handleSnapshot(n: SimNode, m: Msg): void {
    if (m.snapIndex <= n.commitIndex) {
      this.send({ type: "snapResp", from: n.id, to: m.from, term: n.term, success: true, matchIndex: n.commitIndex, round: m.round, carried: 1 });
      return;
    }
    if (n.termAt(m.snapIndex) === m.snapTerm) {
      n.entries = n.entries.slice(m.snapIndex - n.snapIndex);
    } else {
      n.entries = [];
    }
    n.snapIndex = m.snapIndex;
    n.snapTerm = m.snapTerm;
    n.snapKeys = new Set(m.snapKeys ?? []);
    n.kv = new Set(n.snapKeys);
    for (let i = n.commitIndex + 1; i <= m.snapIndex; i++) {
      const known = this.committedTerms.get(i);
      if (i === m.snapIndex && known !== undefined && known !== m.snapTerm) {
        this.violations.push(`snapshot at ${i} has term ${m.snapTerm}, committed ${known}`);
      }
    }
    n.commitIndex = m.snapIndex;
    n.appliedIndex = m.snapIndex;
    this.emit("info", `Node ${n.id} installed a snapshot at index ${m.snapIndex}`);
    this.send({ type: "snapResp", from: n.id, to: m.from, term: n.term, success: true, matchIndex: m.snapIndex, round: m.round, carried: 1 });
  }

  // ------------------------------------------------------------ chaos

  crash(id: number, downFor: number): void {
    const n = this.node(id);
    if (n.role === "down") return;
    if (n.role === "leader") this.failPending(n);
    n.role = "down";
    n.leaderId = 0;
    n.downUntil = this.now + downFor;
    this.emit("bad", `Node ${id} crashed`);
  }

  private recover(n: SimNode): void {
    // Persistent state (term, vote, log, snapshot) survives; volatile
    // state (commit index, state machine beyond the snapshot) does not.
    n.role = "follower";
    n.leaderId = 0;
    n.downUntil = 0;
    n.commitIndex = n.snapIndex;
    n.appliedIndex = n.snapIndex;
    n.kv = new Set(n.snapKeys);
    n.lastLeaderContact = -Infinity;
    n.electionDeadline = this.electionTimeout();
    n.votes.clear();
    this.emit("good", `Node ${n.id} recovered from disk (term ${n.term}, log ${n.lastIndex()})`);
  }

  recoverAll(): void {
    for (const n of this.nodes) if (n.role === "down") this.recover(n);
  }

  partition(groupA: number[]): void {
    const inA = new Set(groupA);
    this.blocked.clear();
    for (const a of this.nodes) {
      for (const b of this.nodes) {
        if (a.id < b.id && inA.has(a.id) !== inA.has(b.id)) this.blocked.add(this.linkKey(a.id, b.id));
      }
    }
    const rest = this.nodes.map((n) => n.id).filter((id) => !inA.has(id));
    this.emit("bad", `Network partition: {${groupA.join(", ")}} | {${rest.join(", ")}}`);
  }

  heal(): void {
    const had = this.blocked.size > 0 || this.extraLatency > 0 || this.nodes.some((n) => n.role === "down");
    this.blocked.clear();
    this.extraLatency = 0;
    this.extraJitter = 0;
    this.recoverAll();
    if (had) this.emit("good", "Cluster healed: network restored, crashed nodes recovered");
  }

  setLatency(on: boolean): void {
    this.extraLatency = on ? 45 : 0;
    this.extraJitter = on ? 25 : 0;
    this.emit(on ? "warn" : "good", on ? "Injected +45ms ±25ms network latency" : "Network latency removed");
  }

  blast(duration: number): void {
    this.blastUntil = this.now + duration;
    this.emit("info", `Blasting writes at ${this.blastRate}/s (model time)`);
  }

  // ------------------------------------------------------------ observation

  drainEvents(): SimEvent[] {
    const e = this.eventQueue;
    this.eventQueue = [];
    return e;
  }

  /** Completions and errors within the last `window` model ms. */
  recent(window: number): { completions: Completion[]; errors: number } {
    const cutoff = this.now - window;
    this.completions = this.completions.filter((c) => c.at >= cutoff);
    this.errorTimes = this.errorTimes.filter((t) => t >= cutoff);
    return { completions: this.completions, errors: this.errorTimes.length };
  }

  packets(): PacketView[] {
    const out: PacketView[] = [];
    for (const m of this.msgs) {
      // Interpolate with the sub-tick remainder so motion is smooth.
      const progress = Math.min(1, (this.now + this.carry - m.sentAt) / m.fullDelay);
      const isResp = m.type.endsWith("Resp");
      let kind = KIND_OF[m.type];
      if ((m.type === "app" || m.type === "appResp") && m.carried === 0) kind = "heartbeat";
      out.push({ id: m.id, from: m.from, to: m.to, kind, response: isResp, progress, dropped: m.dropped, size: m.entries.length });
    }
    return out;
  }

  /** Entries with from <= index <= to that this node still holds (not compacted). */
  logRange(id: number, from: number, to: number): LogSlot[] {
    const n = this.node(id);
    const out: LogSlot[] = [];
    for (let i = Math.max(n.snapIndex + 1, from); i <= Math.min(n.lastIndex(), to); i++) {
      const e = n.entryAt(i)!;
      out.push({ index: i, term: e.term, kind: e.kind, key: e.key });
    }
    return out;
  }

  logTail(id: number, count: number): LogSlot[] {
    const n = this.node(id);
    const out: LogSlot[] = [];
    const from = Math.max(n.snapIndex + 1, n.lastIndex() - count + 1);
    for (let i = from; i <= n.lastIndex(); i++) {
      const e = n.entryAt(i)!;
      out.push({ index: i, term: e.term, kind: e.kind, key: e.key });
    }
    return out;
  }

  blockedPeers(id: number): number[] {
    return this.nodes.filter((p) => p.id !== id && this.isBlocked(id, p.id)).map((p) => p.id);
  }
}
