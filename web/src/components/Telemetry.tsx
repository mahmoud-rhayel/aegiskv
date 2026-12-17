import { memo, useMemo, useState } from "react";
import type { TelemetryPoint } from "../model";
import { fmtClock, fmtMs, fmtRate } from "../lib/format";
import { SERIES } from "../lib/theme";
import { LineChart } from "./LineChart";
import { ChartIcon, TableIcon } from "./icons";

interface Props {
  telemetry: TelemetryPoint[];
  simulated: boolean;
}

function TelemetryImpl({ telemetry, simulated }: Props) {
  const [table, setTable] = useState(false);
  const times = useMemo(() => telemetry.map((p) => p.t), [telemetry]);
  const throughput = useMemo(
    () => [
      { key: "writes", label: "Writes", color: SERIES.writes, values: telemetry.map((p) => p.writes) },
      { key: "reads", label: "Reads", color: SERIES.reads, values: telemetry.map((p) => p.reads) },
    ],
    [telemetry],
  );
  const latency = useMemo(
    () => [{ key: "p99", label: "p99", color: SERIES.p99, values: telemetry.map((p) => p.p99) }],
    [telemetry],
  );
  const last = telemetry[telemetry.length - 1];
  const unit = simulated ? "ops/s (model time)" : "ops/s";

  return (
    <section className="card p-4" aria-labelledby="telemetry-title">
      <div className="mb-3 flex items-center justify-between gap-3">
        <div>
          <h2 id="telemetry-title" className="card-title">
            Telemetry
          </h2>
          <p className="mt-0.5 text-[11px] text-text-3">
            {simulated ? "Simulated · rates and latencies in model time" : "Cluster-wide, from each node's 3 s sliding window"}
          </p>
        </div>
        <button
          type="button"
          onClick={() => setTable((v) => !v)}
          className="inline-flex items-center gap-1.5 rounded-md border border-line px-2.5 py-1 text-[11px] text-text-2 transition hover:border-axis hover:text-text"
          aria-pressed={table}
        >
          {table ? <ChartIcon size={13} /> : <TableIcon size={13} />}
          {table ? "Chart view" : "Table view"}
        </button>
      </div>
      {table ? (
        <div className="max-h-[420px] overflow-auto rounded-lg border border-line">
          <table className="w-full text-left text-[12px] tabular">
            <caption className="sr-only">Recent telemetry samples, newest first</caption>
            <thead className="sticky top-0 bg-surface-3 text-text-2">
              <tr>
                <th className="px-3 py-2 font-medium">Time</th>
                <th className="px-3 py-2 text-right font-medium">Writes/s</th>
                <th className="px-3 py-2 text-right font-medium">Reads/s</th>
                <th className="px-3 py-2 text-right font-medium">Errors/s</th>
                <th className="px-3 py-2 text-right font-medium">p50</th>
                <th className="px-3 py-2 text-right font-medium">p99</th>
              </tr>
            </thead>
            <tbody>
              {[...telemetry]
                .reverse()
                .slice(0, 40)
                .map((p) => (
                  <tr key={p.t} className="border-t border-grid text-text">
                    <td className="px-3 py-1.5 text-text-2">{fmtClock(p.t)}</td>
                    <td className="px-3 py-1.5 text-right">{fmtRate(p.writes)}</td>
                    <td className="px-3 py-1.5 text-right">{fmtRate(p.reads)}</td>
                    <td className="px-3 py-1.5 text-right">{fmtRate(p.errors)}</td>
                    <td className="px-3 py-1.5 text-right">{fmtMs(p.p50)}</td>
                    <td className="px-3 py-1.5 text-right">{fmtMs(p.p99)}</td>
                  </tr>
                ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="grid gap-5 lg:grid-cols-2">
          <div>
            <div className="mb-1 flex items-baseline justify-between">
              <h3 className="text-[13px] font-semibold text-text">Throughput</h3>
              <span className="text-[11px] text-text-3">{unit}</span>
            </div>
            <LineChart
              title="Throughput"
              times={times}
              series={throughput}
              format={fmtRate}
              minMax={10}
              description={`Writes and reads per second over the last minute. Latest: ${fmtRate(last?.writes ?? 0)} writes/s, ${fmtRate(last?.reads ?? 0)} reads/s.`}
            />
          </div>
          <div>
            <div className="mb-1 flex items-baseline justify-between">
              <h3 className="text-[13px] font-semibold text-text">p99 latency</h3>
              <span className="text-[11px] text-text-3 tabular">
                p50 {fmtMs(last?.p50 ?? 0)} · errors {fmtRate(last?.errors ?? 0)}/s
              </span>
            </div>
            <div className="h-[18px]" aria-hidden="true" />
            <LineChart
              title="p99 latency"
              times={times}
              series={latency}
              format={fmtMs}
              minMax={simulated ? 50 : 5}
              description={`99th percentile request latency over the last minute. Latest: ${fmtMs(last?.p99 ?? 0)}.`}
            />
          </div>
        </div>
      )}
    </section>
  );
}

export const Telemetry = memo(TelemetryImpl);
