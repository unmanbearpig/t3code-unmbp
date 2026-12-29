import { PerformanceTelemetry } from "@t3tools/client-runtime/platform";
import { mobileJsLaunch } from "./launch-clock";

interface AndroidTrace {
  nowMs(): number;
  sample?(): Promise<void>;
  clear(): void;
  snapshot(): Promise<{ dropped: number; events: PerformanceTelemetry.TraceEvent[] }>;
}

let offset = 0;
let native: AndroidTrace | null = null;
export let traffic: ReturnType<typeof PerformanceTelemetry.createConnectionTrace> | undefined;

// Android elapsed realtime includes deep sleep. Re-anchor Hermes on each return.
function calibrate(clock: AndroidTrace) {
  const before = performance.now();
  const nativeMs = clock.nowMs();
  offset = nativeMs - (before + performance.now()) / 2;
}

export function startTrafficTrace(clock: AndroidTrace) {
  native = clock;
  calibrate(clock);
  traffic = PerformanceTelemetry.createConnectionTrace(() => performance.now() + offset);
  traffic.mark("js.entry", { at: mobileJsLaunch.monotonic + offset, unixMs: mobileJsLaunch.wall });
  traffic.mark("js.tracing", { unixMs: Date.now() });
}

export function markAppState(state: string) {
  if (native && state === "active") calibrate(native);
  traffic?.mark("app.state", { state, unixMs: Date.now() });
}

export function sampleTraffic() {
  void native?.sample?.().catch(() => undefined);
}

export function clearTrafficTrace() {
  native?.clear();
  traffic?.clear();
  traffic?.mark("trace.cleared", { unixMs: Date.now() });
}

export async function connectionReport() {
  if (!native || !traffic) return;
  const js = traffic.snapshot();
  const android = await native.snapshot();
  const events = js.events.concat(android.events).sort((a, b) => a.at - b.at);
  const anchor = native.nowMs();
  const wall = Date.now();
  const first = events[0]?.at ?? anchor;
  return {
    version: 2,
    timeOriginUnixMs: wall - (anchor - first),
    dropped: { android: android.dropped, js: js.dropped },
    events: events.map(({ at, ...entry }) => ({
      ms: Math.round((at - first) * 1000) / 1000,
      ...entry,
    })),
  };
}
