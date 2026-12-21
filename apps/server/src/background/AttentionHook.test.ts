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

describe("AttentionHook.threadAttention", () => {
  it("waits on the user while a recent request is pending", () => {
    assert.strictEqual(
      threadAttention(shell({ status: "waiting", pendingRuntimeRequest: request(NOW) }), NOW_MS),
      "attention",
    );
  });

  it("ignores requests older than the stale limit", () => {
    const old = DateTime.formatIso(DateTime.makeUnsafe(NOW_MS - STALE_REQUEST_MS - 1000));
    assert.strictEqual(
      threadAttention(
        shell({
          status: "completed",
          latestRunId: RunId.make("run"),
          pendingRuntimeRequest: request(old),
        }),
        NOW_MS,
      ),
      "done",
    );
  });

  it("maps runs to working, done and failed", () => {
    const run = { latestRunId: RunId.make("run") };
    assert.strictEqual(threadAttention(shell({ status: "running", ...run }), NOW_MS), "working");
    assert.strictEqual(threadAttention(shell({ status: "completed", ...run }), NOW_MS), "done");
    assert.strictEqual(threadAttention(shell({ status: "idle", ...run }), NOW_MS), "done");
    assert.strictEqual(threadAttention(shell({ status: "failed", ...run }), NOW_MS), "failed");
    assert.strictEqual(threadAttention(shell({ status: "idle" }), NOW_MS), "clear");
  });

  it("clears archived threads", () => {
    assert.strictEqual(
      threadAttention(
        shell({ pendingRuntimeRequest: request(NOW), archivedAt: DateTime.makeUnsafe(NOW) }),
        NOW_MS,
      ),
      "clear",
    );
  });
});

describe("AttentionHook.transition", () => {
  it("reports done and failed only when a watched run ends", () => {
    assert.strictEqual(transition("working", "done"), "done");
    assert.strictEqual(transition("attention", "failed"), "failed");
    assert.strictEqual(transition(undefined, "done"), null);
    assert.strictEqual(transition("done", "done"), null);
  });

  it("reports attention and its end once", () => {
    assert.strictEqual(transition("working", "attention"), "attention");
    assert.strictEqual(transition("attention", "attention"), null);
    assert.strictEqual(transition("attention", "working"), "clear");
    assert.strictEqual(transition("working", "clear"), null);
  });
});
