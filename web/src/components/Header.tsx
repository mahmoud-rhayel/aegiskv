import { GithubIcon, PauseIcon, PlayIcon, ShieldIcon } from "./icons";

export const REPO_URL = "https://github.com/mahmoud-rhayel/aegiskv";

interface Props {
  mode: "sim" | "live";
  onMode: (m: "sim" | "live") => void;
  liveAvailable: boolean;
  status: { ok: boolean; text: string };
  speed: number;
  onSpeed: (s: number) => void;
  paused: boolean;
  onPause: () => void;
}

const SPEEDS: { v: number; label: string }[] = [
  { v: 1 / 25, label: "25×" },
  { v: 1 / 12, label: "12×" },
  { v: 1 / 5, label: "5×" },
  { v: 1, label: "1×" },
];

export function Header({ mode, onMode, liveAvailable, status, speed, onSpeed, paused, onPause }: Props) {
  return (
    <header className="flex flex-wrap items-center gap-x-6 gap-y-3">
      <div className="flex items-center gap-3">
        <div className="grid h-10 w-10 place-items-center rounded-xl border border-line bg-surface-2 text-leader">
          <ShieldIcon size={22} />
        </div>
        <div>
          <h1 className="text-[19px] leading-tight font-bold tracking-tight text-text">
            AegisKV <span className="font-medium text-text-2">Chaos Console</span>
          </h1>
          <p className="text-[12px] text-text-3">Raft consensus · mTLS everywhere · crash-safe storage</p>
        </div>
      </div>

      <div className="flex items-center rounded-lg border border-line bg-surface-2 p-0.5 text-[12px]" role="radiogroup" aria-label="Data source">
        {(["sim", "live"] as const).map((m) => {
          const disabled = m === "live" && !liveAvailable;
          return (
            <button
              key={m}
              type="button"
              role="radio"
              aria-checked={mode === m}
              disabled={disabled}
              title={disabled ? "The live cluster needs the Docker stack: docker compose up --build" : undefined}
              onClick={() => onMode(m)}
              className={`rounded-md px-3 py-1.5 font-medium transition disabled:cursor-not-allowed disabled:opacity-40 ${
                mode === m ? "bg-surface-3 text-text shadow" : "text-text-2 hover:text-text"
              }`}
            >
              {m === "sim" ? "Simulation" : "Live cluster"}
            </button>
          );
        })}
      </div>

      {mode === "sim" && (
        <div className="flex items-center gap-1 text-[12px]" aria-label="Simulation speed">
          <button
            type="button"
            onClick={onPause}
            className="grid h-7 w-7 place-items-center rounded-md border border-line text-text-2 hover:text-text"
            aria-label={paused ? "Resume simulation" : "Pause simulation"}
          >
            {paused ? <PlayIcon size={12} /> : <PauseIcon size={13} />}
          </button>
          <span className="ml-1 mr-1 text-text-3">slow-mo</span>
          {SPEEDS.map((s) => (
            <button
              key={s.v}
              type="button"
              onClick={() => onSpeed(s.v)}
              aria-pressed={Math.abs(speed - s.v) < 1e-9}
              className={`rounded-md px-2 py-1 tabular transition ${
                Math.abs(speed - s.v) < 1e-9 ? "bg-surface-3 text-text" : "text-text-3 hover:text-text"
              }`}
            >
              {s.label}
            </button>
          ))}
        </div>
      )}

      <div className="ml-auto flex min-w-0 max-w-full flex-wrap items-center gap-3">
        <span
          className={`inline-flex min-w-0 max-w-[420px] items-center gap-2 rounded-full border px-3 py-1 text-[12px] ${
            status.ok ? "border-line text-text-2" : "border-critical/60 text-text"
          }`}
          role="status"
        >
          <span className="relative flex h-2 w-2">
            {status.ok && <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-good opacity-60" />}
            <span className={`relative inline-flex h-2 w-2 rounded-full ${status.ok ? "bg-good" : "bg-critical"}`} />
          </span>
          <span className="truncate">{status.text}</span>
        </span>
        <a
          href={REPO_URL}
          target="_blank"
          rel="noreferrer noopener"
          className="inline-flex items-center gap-1.5 rounded-lg border border-line px-3 py-1.5 text-[12px] text-text-2 transition hover:border-axis hover:text-text"
        >
          <GithubIcon size={15} />
          Source
        </a>
      </div>
    </header>
  );
}
