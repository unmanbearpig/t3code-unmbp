import { ProjectId, RunId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { assert, describe, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import { STALE_REQUEST_MS, threadAttention, transition } from "./AttentionHook.ts";

const THREAD_ID = ThreadId.make("attention-thread");
const PROJECT_ID = ProjectId.make("attention-project");
const NOW = "2026-09-04T12:00:00.000Z";
const NOW_MS = DateTime.toEpochMillis(DateTime.makeUnsafe(NOW));

function shell(overrides: Partial<OrchestrationV2ThreadShell> = {}): OrchestrationV2ThreadShell {
  return {
    id: THREAD_ID,
    projectId: PROJECT_ID,
    title: "Thread",
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test-model" },
    runtimeMode: "full-access",
    interactionMode: "default",
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    activeRunId: null,
    latestVisibleMessage: null,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    lastVisitedAt: null,
    deletedAt: null,
    branch: null,
    linkedPullRequest: null,
    status: "running",
    activityRunStatus: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    latestRunId: null,
    latestRunRequestedAt: null,
    latestRunStartedAt: null,
    latestRunCompletedAt: null,
    latestUserMessageAt: null,
    createdAt: DateTime.makeUnsafe(NOW),
    updatedAt: DateTime.makeUnsafe(NOW),
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    snoozedAt: null,
    pinnedAt: null,
    ...overrides,
  };
}

const request = (createdAt: string) => ({
  id: RuntimeRequestId.make("request"),
  kind: "user_input" as const,
  createdAt: DateTime.makeUnsafe(createdAt),
});

const at = (ms: number) => DateTime.makeUnsafe(ms);
const run = {
  latestRunId: RunId.make("run"),
  latestRunCompletedAt: at(NOW_MS - 60_000),
  lastVisitedAt: at(NOW_MS - 120_000),
};

describe("AttentionHook.threadAttention", () => {
  it("waits on the user while a recent request is pending", () => {
    assert.strictEqual(
      threadAttention(shell({ status: "waiting", pendingRuntimeRequest: request(NOW) }), NOW_MS),
      "attention",
    );
  });

  it("ignores requests older than the stale limit", () => {
    const old = DateTime.formatIso(at(NOW_MS - STALE_REQUEST_MS - 1000));
    assert.strictEqual(
      threadAttention(
        shell({ status: "completed", ...run, pendingRuntimeRequest: request(old) }),
        NOW_MS,
      ),
      "done",
    );
  });

  it("keeps done and failed until the thread is opened after the run", () => {
    assert.strictEqual(threadAttention(shell({ status: "running", ...run }), NOW_MS), "working");
    assert.strictEqual(threadAttention(shell({ status: "completed", ...run }), NOW_MS), "done");
    assert.strictEqual(threadAttention(shell({ status: "failed", ...run }), NOW_MS), "failed");
    assert.strictEqual(
      threadAttention(
        shell({ status: "idle", ...run, lastVisitedAt: at(NOW_MS - 120_000) }),
        NOW_MS,
      ),
      "done",
    );
    assert.strictEqual(
      threadAttention(shell({ status: "idle", ...run, lastVisitedAt: at(NOW_MS) }), NOW_MS),
      "clear",
    );
  });

  it("shows nothing for threads the sidebar gives no Completed badge", () => {
    const done = { status: "completed" as const, ...run };
    for (const overrides of [
      { settledOverride: "settled" as const, settledAt: at(NOW_MS) },
      { snoozedUntil: at(NOW_MS + 60_000), snoozedAt: at(NOW_MS) },
      { lastVisitedAt: null },
      { latestRunQuiet: true },
    ]) {
      assert.strictEqual(threadAttention(shell({ ...done, ...overrides }), NOW_MS), "clear");
    }
    assert.strictEqual(
      threadAttention(shell({ ...done, snoozedUntil: at(NOW_MS - 1000) }), NOW_MS),
      "done",
    );
  });

  it("holds done, not failed, while awaited background work runs", () => {
    const task = { taskId: "task", kind: "command" as const, description: "Wait", awaited: true };
    const pendingBackgroundTasks = [task] as unknown as NonNullable<
      OrchestrationV2ThreadShell["pendingBackgroundTasks"]
    >;
    const held = { ...run, pendingBackgroundTasks };
    assert.strictEqual(threadAttention(shell({ status: "idle", ...held }), NOW_MS), "working");
    assert.strictEqual(threadAttention(shell({ status: "failed", ...held }), NOW_MS), "failed");
  });

  it("ignores old runs, threads without runs and archived threads", () => {
    const old = {
      latestRunId: RunId.make("run"),
      latestRunCompletedAt: at(NOW_MS - STALE_REQUEST_MS - 1000),
    };
    assert.strictEqual(threadAttention(shell({ status: "completed", ...old }), NOW_MS), "clear");
    assert.strictEqual(threadAttention(shell({ status: "idle" }), NOW_MS), "clear");
    assert.strictEqual(
      threadAttention(
        shell({ pendingRuntimeRequest: request(NOW), archivedAt: at(NOW_MS) }),
        NOW_MS,
      ),
      "clear",
    );
  });

  it("ignores finished sub-agents but not their questions", () => {
    const lineage = {
      rootThreadId: ThreadId.make("parent"),
      parentThreadId: ThreadId.make("parent"),
      relationshipToParent: "subagent" as const,
    };
    assert.strictEqual(
      threadAttention(shell({ status: "completed", ...run, lineage }), NOW_MS),
      "clear",
    );
    assert.strictEqual(
      threadAttention(
        shell({ status: "waiting", pendingRuntimeRequest: request(NOW), lineage }),
        NOW_MS,
      ),
      "attention",
    );
  });
});

describe("AttentionHook.transition", () => {
  it("reports each change once", () => {
    assert.strictEqual(transition("working", "done"), "done");
    assert.strictEqual(transition(undefined, "done"), "done");
    assert.strictEqual(transition("done", "done"), null);
    assert.strictEqual(transition("done", "clear"), "clear");
    assert.strictEqual(transition("attention", "working"), "clear");
    assert.strictEqual(transition("working", "clear"), null);
  });
});
