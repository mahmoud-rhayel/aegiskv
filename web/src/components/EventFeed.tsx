import { memo } from "react";
import { AnimatePresence, motion } from "motion/react";
import type { ClusterEvent, EventLevel } from "../model";
import { fmtClock } from "../lib/format";
import { LEVEL_COLOR } from "../lib/theme";
import { AlertIcon, CheckIcon, InfoIcon, XIcon } from "./icons";

const ICON: Record<EventLevel, (p: { size?: number }) => React.ReactElement> = {
  info: InfoIcon,
  good: CheckIcon,
  warn: AlertIcon,
  bad: XIcon,
};

const LEVEL_NAME: Record<EventLevel, string> = { info: "Info", good: "Recovered", warn: "Warning", bad: "Fault" };

function EventFeedImpl({ events }: { events: ClusterEvent[] }) {
  return (
    <section className="card flex min-h-0 flex-col p-4" aria-labelledby="events-title">
      <h2 id="events-title" className="card-title mb-3">
        Event log
      </h2>
      <ol className="-mr-2 flex-1 space-y-1 overflow-y-auto pr-2" aria-live="polite" aria-relevant="additions">
        <AnimatePresence initial={false}>
          {events.slice(0, 40).map((e) => {
            const Icon = ICON[e.level];
            return (
              <motion.li
                key={e.id}
                layout="position"
                initial={{ opacity: 0, x: -12 }}
                animate={{ opacity: 1, x: 0 }}
                exit={{ opacity: 0 }}
                transition={{ duration: 0.25 }}
                className="flex items-start gap-2 rounded-md px-2 py-1.5 text-[12px] hover:bg-surface-3/60"
              >
                <span className="mt-[1px] shrink-0" style={{ color: LEVEL_COLOR[e.level] }} title={LEVEL_NAME[e.level]}>
                  <Icon size={14} />
                  <span className="sr-only">{LEVEL_NAME[e.level]}: </span>
                </span>
                <span className="flex-1 text-text">{e.text}</span>
                <time className="shrink-0 font-mono text-[10px] text-text-3" dateTime={new Date(e.t).toISOString()}>
                  {fmtClock(e.t)}
                </time>
              </motion.li>
            );
          })}
        </AnimatePresence>
      </ol>
    </section>
  );
}

export const EventFeed = memo(EventFeedImpl);
