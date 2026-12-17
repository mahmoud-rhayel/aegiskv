import { describe, expect, it } from "vitest";
import { RaftSim } from "./raft";

function leaderOf(sim: RaftSim): number {
  return sim.leader()?.id ?? 0;
}

function runUntil(sim: RaftSim, cond: () => boolean, limit = 20_000): boolean {
  for (let i = 0; i < limit; i += 10) {
    if (cond()) return true;
    sim.step(10);
  }
  return cond();
}

/** Committed prefixes must be identical on every node (Log Matching). */
function assertLogsMatch(sim: RaftSim): void {
  const nodes = sim.nodes;
  for (const a of nodes) {
    for (const b of nodes) {
      const upTo = Math.min(a.commitIndex, b.commitIndex);
      const from = Math.max(a.snapIndex, b.snapIndex) + 1;
      for (let i = from; i <= upTo; i++) expect(a.termAt(i), `index ${i} on ${a.id} vs ${b.id}`).toBe(b.termAt(i));
    }
  }
}

describe("RaftSim", () => {
  it("elects a single leader and replicates client writes", () => {
    const sim = new RaftSim({ seed: 1 });
    expect(runUntil(sim, () => leaderOf(sim) !== 0)).toBe(true);
    sim.step(2000);
    const lead = sim.leader()!;
    expect(lead.commitIndex).toBeGreaterThan(100);
    expect(sim.recent(1000).completions.length).toBeGreaterThan(50);
    expect(sim.violations).toEqual([]);
    assertLogsMatch(sim);
  });

  it("fails over when the leader crashes and the old leader catches up", () => {
    const sim = new RaftSim({ seed: 7 });
    runUntil(sim, () => leaderOf(sim) !== 0);
    sim.step(500);
    const old = leaderOf(sim);
    const oldTerm = sim.leader()!.term;
    sim.crash(old, 3000);
    expect(runUntil(sim, () => leaderOf(sim) !== 0 && leaderOf(sim) !== old)).toBe(true);
    expect(sim.leader()!.term).toBeGreaterThan(oldTerm);
    sim.step(4000); // old leader recovers (needs a snapshot after compaction)
    const lead = sim.leader()!;
    const recovered = sim.nodes[old - 1]!;
    expect(runUntil(sim, () => recovered.commitIndex >= lead.commitIndex - 50)).toBe(true);
    expect(sim.violations).toEqual([]);
    assertLogsMatch(sim);
  });

  it("keeps the minority from electing a leader during a partition (PreVote + CheckQuorum)", () => {
    const sim = new RaftSim({ seed: 11 });
    runUntil(sim, () => leaderOf(sim) !== 0);
    sim.step(300);
    const old = leaderOf(sim);
    const buddy = old === 1 ? 2 : 1;
    sim.partition([old, buddy]);
    sim.step(3000);
    const minority = [sim.nodes[old - 1]!, sim.nodes[buddy - 1]!];
    for (const n of minority) expect(n.role).not.toBe("leader");
    const minorityTerms = minority.map((n) => n.term);
    sim.step(3000);
    // PreVote: the minority never inflates its term while cut off.
    expect(minority.map((n) => n.term)).toEqual(minorityTerms);
    expect(leaderOf(sim)).not.toBe(0);
    sim.heal();
    sim.step(3000);
    expect(sim.violations).toEqual([]);
    assertLogsMatch(sim);
  });

  it("never violates safety under randomized chaos", () => {
    for (let seed = 100; seed < 140; seed++) {
      const sim = new RaftSim({ seed, compactThreshold: 200 });
      let rnd = seed * 7919;
      const next = () => {
        rnd = (rnd * 1103515245 + 12345) % 2147483648;
        return rnd / 2147483648;
      };
      for (let round = 0; round < 25; round++) {
        sim.step(150 + next() * 300);
        const action = Math.floor(next() * 6);
        const id = 1 + Math.floor(next() * 5);
        if (action === 0) sim.crash(leaderOf(sim) || id, 200 + next() * 800);
        else if (action === 1) sim.partition([id, (id % 5) + 1]);
        else if (action === 2) sim.setLatency(next() < 0.5);
        else if (action === 3) sim.heal();
        else if (action === 4) sim.blast(300);
        else sim.crash(id, 300);
      }
      sim.heal();
      sim.step(4000);
      expect(sim.violations, `seed ${seed}`).toEqual([]);
      expect(leaderOf(sim), `seed ${seed} has no leader after healing`).not.toBe(0);
      assertLogsMatch(sim);
      const lead = sim.leader()!;
      for (const n of sim.nodes) {
        expect(n.commitIndex, `seed ${seed} node ${n.id} did not converge`).toBeGreaterThan(lead.commitIndex - 200);
      }
    }
  });
});

describe("fixed-step clock", () => {
  it("fractional frames simulate exactly the same history as whole ticks", () => {
    const a = new RaftSim({ seed: 42 });
    const b = new RaftSim({ seed: 42 });
    for (let i = 0; i < 1500; i++) a.step(1);
    for (let i = 0; i < 6000; i++) b.step(0.25);
    expect(b.now).toBe(a.now);
    const ra = a.recent(500);
    const rb = b.recent(500);
    expect(rb.completions.length).toBe(ra.completions.length);
    expect(rb.errors).toBe(ra.errors);
    expect(b.nodes.map((n) => [n.role, n.term, n.commitIndex])).toEqual(a.nodes.map((n) => [n.role, n.term, n.commitIndex]));
    // Offered load must match the configured rate (120 writes + 150 reads per model second).
    const total = ra.completions.length + ra.errors;
    expect(total).toBeGreaterThan(100);
    expect(total).toBeLessThan(160);
  });
});
