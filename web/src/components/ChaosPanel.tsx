import { useState } from "react";
import { motion } from "motion/react";
import type { ChaosActions } from "../model";
import { BoltIcon, ClockIcon, HealIcon, SkullIcon, SplitIcon } from "./icons";

interface Props {
  actions: ChaosActions;
  latencyInjected: boolean;
  partitioned: boolean;
  blasting: boolean;
  hasLeader: boolean;
  live: boolean;
}

type Key = "kill" | "partition" | "latency" | "heal" | "blast";

interface Btn {
  key: Key;
  label: string;
  hint: string;
  shortcut: string;
  icon: React.ReactElement;
  tone: string;
  run: () => Promise<void>;
  active?: boolean;
  disabled?: boolean;
}

export function ChaosPanel({ actions, latencyInjected, partitioned, blasting, hasLeader, live }: Props) {
  const [busy, setBusy] = useState<Key | null>(null);
  const buttons: Btn[] = [
    {
      key: "kill",
      label: "Kill Leader",
      hint: live ? "Crash the leader; it restarts from disk after 8 s" : "Crash the leader; it restarts from disk",
      shortcut: "K",
      icon: <SkullIcon size={20} />,
      tone: "from-[#3a1420] to-[#21101a] hover:border-[#dc3c3d]",
      run: () => actions.killLeader(),
      disabled: !hasLeader,
    },
    {
      key: "partition",
      label: "Split-Brain Partition",
      hint: "Cut the leader + 1 follower off from the majority",
      shortcut: "P",
      icon: <SplitIcon size={20} />,
      tone: "from-[#33162a] to-[#1d1022] hover:border-[#e24d8b]",
      run: () => actions.partition(),
      active: partitioned,
    },
    {
      key: "latency",
      label: latencyInjected ? "Remove Latency" : "Inject Latency",
      hint: live ? "Add 120 ± 60 ms to every link" : "Add 45 ± 25 ms to every link",
      shortcut: "L",
      icon: <ClockIcon size={20} />,
      tone: "from-[#33260b] to-[#1f1a0d] hover:border-[#fbb315]",
      run: () => actions.toggleLatency(),
      active: latencyInjected,
    },
    {
      key: "heal",
      label: "Heal Cluster",
      hint: "Clear all faults and restart crashed nodes",
      shortcut: "H",
      icon: <HealIcon size={20} />,
      tone: "from-[#0e2b1c] to-[#0c1d17] hover:border-[#0aac23]",
      run: () => actions.heal(),
    },
    {
      key: "blast",
      label: "Blast Write Traffic",
      hint: live ? "32 writers per node for 10 s" : "Burst of 900 writes/s",
      shortcut: "B",
      icon: <BoltIcon size={20} />,
      tone: "from-[#0f2440] to-[#0d1a2e] hover:border-[#338ced]",
      run: () => actions.blast(),
      active: blasting,
    },
  ];

  const click = async (b: Btn) => {
    if (busy) return;
    setBusy(b.key);
    try {
      await b.run();
    } finally {
      setBusy(null);
    }
  };

  return (
    <section className="card p-4" aria-labelledby="chaos-title">
      <div className="mb-3 flex items-baseline justify-between">
        <h2 id="chaos-title" className="card-title">
          Chaos controls
        </h2>
        <span className="text-[11px] text-text-3">keyboard: K P L H B · click a node to crash it</span>
      </div>
      <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
        {buttons.map((b, i) => (
          <motion.button
            key={b.key}
            type="button"
            whileTap={{ scale: 0.97 }}
            disabled={b.disabled || busy !== null}
            onClick={() => void click(b)}
            aria-pressed={b.key === "latency" ? b.active : undefined}
            aria-keyshortcuts={b.shortcut}
            data-action={b.key}
            className={`group relative flex items-center gap-3 overflow-hidden rounded-xl border bg-gradient-to-br px-3 py-2.5 text-left transition disabled:cursor-not-allowed disabled:opacity-45 ${b.tone} ${
              b.active ? "border-text-2" : "border-line"
            } ${i === buttons.length - 1 ? "sm:col-span-2" : ""}`}
          >
            <span className="grid h-9 w-9 shrink-0 place-items-center rounded-lg bg-black/25 text-text">{b.icon}</span>
            <span className="min-w-0 flex-1">
              <span className="flex items-center gap-2 text-[13px] font-semibold text-text">
                {b.label}
                {b.active && (
                  <span className="rounded-full bg-white/10 px-1.5 py-px text-[9px] font-bold tracking-wider text-text">
                    ACTIVE
                  </span>
                )}
              </span>
              <span className="block truncate text-[11px] text-text-2">{b.hint}</span>
            </span>
            <kbd className="hidden rounded border border-line px-1.5 text-[10px] text-text-3 sm:inline">{b.shortcut}</kbd>
            {busy === b.key && (
              <motion.span
                className="absolute inset-x-0 bottom-0 h-0.5 bg-text/70"
                initial={{ scaleX: 0 }}
                animate={{ scaleX: 1 }}
                transition={{ duration: 0.6, repeat: Infinity }}
                style={{ transformOrigin: "left" }}
              />
            )}
          </motion.button>
        ))}
      </div>
    </section>
  );
}
