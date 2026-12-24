/**
 * Outbound attention hook: tells other programs (for example keyboard lights) which
 * threads wait on the user and which finished runs the user hasn't opened yet. Each server reports only
 * its own threads. Configured with the `attentionHook` server setting; off when it has
 * no urls and no command. Payload and setup: docs/user/attention-hook.md.
 */
import type { ApplicationStoredEvent } from "@t3tools/contracts/applicationEvent";
import { type ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2StoredEvent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { AttentionHookSettings } from "@t3tools/contracts/settings";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as NodeOS from "node:os";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { backgroundWorkHoldsCompletion } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";

import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import { forkParked } from "../serverActivation.ts";
import * as Settings from "../serverSettings.ts";

/** Pending requests older than this are treated as abandoned. */
export const STALE_REQUEST_MS = 6 * 60 * 60 * 1000;
const SEND_TIMEOUT = Duration.seconds(3);
const COMMAND_TIMEOUT = Duration.seconds(10);

export type ThreadAttention = "attention" | "working" | "done" | "failed" | "clear";
export type WireState = "attention" | "done" | "failed" | "clear";

export interface AttentionThread {
  readonly id: string;
  readonly title: string;
  readonly project: string | null;
  readonly state: WireState;
}

export interface AttentionPayload {
  readonly machine: string;
  readonly full: boolean;
  readonly threads: ReadonlyArray<AttentionThread>;
}

const ACTIVE_RUN = new Set(["preparing", "queued", "starting", "running", "waiting"]);

/** Sub-agents and delegated tasks: their runs ending is not news, their questions are. */
export function isChildThread(shell: OrchestrationV2ThreadShell): boolean {
  return (
    shell.lineage.parentThreadId !== null ||
    shell.lineage.relationshipToParent === "subagent" ||
    shell.delegatedFrom != null
  );
}

/**
 * done and failed last until the user opens the thread, for runs that ended in the last
 * 6 hours. Keep in step with the sidebar's badges: resolveThreadStatusPill, hasUnseenCompletion.
 */
export function threadAttention(shell: OrchestrationV2ThreadShell, nowMs: number): ThreadAttention {
  if (shell.archivedAt !== null || shell.deletedAt !== null) return "clear";
  const request = shell.pendingRuntimeRequest;
  if (request !== null && nowMs - DateTime.toEpochMillis(request.createdAt) < STALE_REQUEST_MS) {
    return "attention";
  }
  if ((shell.pendingBackgroundTasks ?? []).some((task) => task.needsUserAction === true)) {
    return "attention";
  }
  if ((shell.activityRunStatus ?? null) !== null || ACTIVE_RUN.has(shell.status)) return "working";
  if (shell.latestRunId === null || isChildThread(shell)) return "clear";
  const completedAt = shell.latestRunCompletedAt ?? null;
  if (completedAt === null) return "clear";
  const completedMs = DateTime.toEpochMillis(completedAt);
  if (nowMs - completedMs > STALE_REQUEST_MS) return "clear";
  if (shell.settledOverride === "settled") return "clear";
  if (shell.snoozedUntil != null && DateTime.toEpochMillis(shell.snoozedUntil) > nowMs) {
    return "clear";
  }
  const visitedAt = shell.lastVisitedAt ?? null;
  if (visitedAt !== null && DateTime.toEpochMillis(visitedAt) >= completedMs) return "clear";
  if (shell.status === "failed") return "failed";
  if (backgroundWorkHoldsCompletion(shell.pendingBackgroundTasks ?? [])) return "working";
  if (visitedAt === null || shell.latestRunQuiet === true) return "clear";
  if (shell.status === "completed" || shell.status === "idle") return "done";
  return "clear";
}

export function wireState(state: ThreadAttention): WireState {
  return state === "working" ? "clear" : state;
}

/** The message for a state change, or null when the receivers already know. */
export function transition(
  previous: ThreadAttention | undefined,
  next: ThreadAttention,
): WireState | null {
  const before = previous === undefined ? "clear" : wireState(previous);
  const after = wireState(next);
  return before === after ? null : after;
}

export function defaultMachineName(): string {
  return NodeOS.hostname().split(".")[0] || "t3";
}

const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const RESTART_AFTER_FAILURE = Duration.seconds(30);

const settingsKey = (settings: AttentionHookSettings) =>
  [settings.urls.join("\n"), settings.command, settings.machine, settings.repeatSeconds].join("\0");

const isThreadEvent = (stored: ApplicationStoredEvent): stored is OrchestrationV2StoredEvent =>
  !("aggregateKind" in stored);

const enabled = (settings: AttentionHookSettings) =>
  settings.urls.length > 0 || settings.command.length > 0;

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const settingsService = yield* Settings.ServerSettingsService;
    const events = yield* OrchestrationEventStore.OrchestrationEventStore;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const projects = yield* ProjectStore.ProjectStoreV2;
    const http = yield* HttpClient.HttpClient;
    const runner = yield* ProcessRunner.ProcessRunner;

    const states = yield* Ref.make(new Map<string, ThreadAttention>());
    const titles = new Map<string, { title: string; projectId: ProjectId }>();
    const projectTitles = new Map<string, string | null>();
    const failingUrls = new Set<string>();

    const projectTitle = (projectId: ProjectId) =>
      projectTitles.has(projectId)
        ? Effect.succeed(projectTitles.get(projectId) ?? null)
        : projects.getShell(projectId).pipe(
            Effect.map((project) => Option.getOrNull(Option.map(project, (p) => p.title))),
            Effect.orElseSucceed(() => null),
            Effect.tap((title) => Effect.sync(() => projectTitles.set(projectId, title))),
          );

    const describe = Effect.fn("AttentionHook.describe")(function* (id: string, state: WireState) {
      const known = titles.get(id);
      return {
        id,
        title: known?.title ?? "",
        project: known ? yield* projectTitle(known.projectId) : null,
        state,
      } satisfies AttentionThread;
    });

    const post = (url: string, payload: AttentionPayload) =>
      HttpClientRequest.post(url).pipe(
        HttpClientRequest.bodyJson(payload),
        Effect.flatMap(http.execute),
        Effect.timeout(SEND_TIMEOUT),
        Effect.map((response) => response.status >= 200 && response.status < 300),
        Effect.catchCause((cause) =>
          Effect.logDebug("attention hook post failed", { url, cause }).pipe(Effect.as(false)),
        ),
        Effect.flatMap((ok) => {
          if (ok) {
            return failingUrls.delete(url)
              ? Effect.logInfo("attention hook reachable again", { url })
              : Effect.void;
          }
          if (failingUrls.has(url)) return Effect.void;
          failingUrls.add(url);
          return Effect.logWarning("attention hook could not reach url", { url });
        }),
      );

    const deliver = Effect.fn("AttentionHook.deliver")(
      function* (payload: AttentionPayload) {
        const settings = (yield* settingsService.getSettings).attentionHook;
        const full: AttentionPayload = {
          ...payload,
          machine: settings.machine || defaultMachineName(),
        };
        const posts = settings.urls.map((url) => post(url, full));
        const command =
          settings.command.length === 0
            ? []
            : [
                encodeJson(full).pipe(
                  Effect.flatMap((stdin) =>
                    runner.run({
                      command: "/bin/sh",
                      args: ["-c", settings.command],
                      stdin,
                      timeout: COMMAND_TIMEOUT,
                    }),
                  ),
                  Effect.catchCause((cause) =>
                    Effect.logWarning("attention hook command failed", { cause }),
                  ),
                ),
              ];
        yield* Effect.all([...posts, ...command], { concurrency: "unbounded", discard: true });
      },
      Effect.catchCause((cause) => Effect.logWarning("attention hook failed", { cause })),
      (self) => Effect.forkDetach(self),
    );

    const snapshot = Effect.gen(function* () {
      const current = yield* Ref.get(states);
      const shown = [...current].filter(([, state]) => state !== "working");
      const list = yield* Effect.forEach(shown, ([id, state]) => describe(id, wireState(state)));
      yield* deliver({ machine: "", full: true, threads: list });
    });

    const remember = (shell: OrchestrationV2ThreadShell) => {
      titles.set(shell.id, { title: shell.title, projectId: shell.projectId });
    };

    const observe = Effect.fn("AttentionHook.observe")(function* (
      threadIds: ReadonlyArray<ThreadId>,
    ) {
      const now = yield* Clock.currentTimeMillis;
      const changes: AttentionThread[] = [];
      for (const threadId of new Set(threadIds)) {
        const shell = yield* threads
          .getThreadShell(threadId)
          .pipe(Effect.orElseSucceed(() => null));
        const next: ThreadAttention = shell === null ? "clear" : threadAttention(shell, now);
        if (shell !== null) remember(shell);
        const previous = (yield* Ref.get(states)).get(threadId);
        yield* Ref.update(states, (map) => {
          const copy = new Map(map);
          if (next === "clear") copy.delete(threadId);
          else copy.set(threadId, next);
          return copy;
        });
        const sent = transition(previous, next);
        if (sent !== null) changes.push(yield* describe(threadId, sent));
      }
      if (changes.length > 0) yield* deliver({ machine: "", full: false, threads: changes });
    });

    const watch = Effect.gen(function* () {
      // Read the cursor before the snapshot so a change in between is replayed, not missed.
      const afterSequence = yield* events.latestApplicationSequence;
      const seed = yield* threads.getShellSnapshot({ location: "active" });
      const now = yield* Clock.currentTimeMillis;
      const initial = new Map<string, ThreadAttention>();
      for (const shell of seed.threads) {
        remember(shell);
        const state = threadAttention(shell, now);
        if (state !== "clear") initial.set(shell.id, state);
      }
      yield* Ref.set(states, initial);
      yield* snapshot;
      yield* events.streamApplicationEvents({ afterSequence }).pipe(
        Stream.filter(isThreadEvent),
        Stream.map((stored) => stored.event.threadId),
        Stream.groupedWithin(64, Duration.millis(200)),
        Stream.runForEach((ids) => observe(Array.from(ids))),
      );
    });

    const repeat = Effect.gen(function* () {
      const seconds = (yield* settingsService.getSettings).attentionHook.repeatSeconds;
      yield* Effect.sleep(Duration.seconds(seconds));
      // Runs age out and snoozes end without an event, so look again before repeating.
      yield* observe([...(yield* Ref.get(states)).keys()].map((id) => ThreadId.make(id)));
      yield* snapshot;
    }).pipe(Effect.forever);

    // Runs until the settings change; after a failure it waits and starts over.
    const run = Effect.fn("AttentionHook.run")(function* (settings: AttentionHookSettings) {
      if (!enabled(settings)) return;
      yield* Effect.logInfo("attention hook on", {
        urls: settings.urls.length,
        command: settings.command.length > 0,
      });
      return yield* Effect.all([watch, repeat], { concurrency: 2, discard: true }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("attention hook restarting", { cause }).pipe(
            Effect.andThen(Effect.sleep(RESTART_AFTER_FAILURE)),
          ),
        ),
        Effect.forever,
      );
    });

    // Restart on settings changes so turning the hook on or off needs no server restart.
    const changes = yield* settingsService.subscribeChanges;
    const current = yield* settingsService.getSettings.pipe(Effect.orDie);
    yield* forkParked(
      Stream.concat(Stream.succeed(current), changes).pipe(
        Stream.map((settings) => settings.attentionHook),
        Stream.changesWith((a, b) => settingsKey(a) === settingsKey(b)),
        Stream.switchMap((settings) => Stream.fromEffect(run(settings))),
        Stream.runDrain,
        Effect.catchCause((cause) => Effect.logWarning("attention hook stopped", { cause })),
      ),
    );
  }),
);
