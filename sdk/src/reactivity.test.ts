import { describe, expect, test } from "bun:test";
import { createFilterBuilder, createIndexRangeBuilder } from "./functions.js";
import {
  ReactivityEngine,
  ROW_DIFF_EVENT,
  SUBSCRIPTION_TOPIC_PREFIX,
  applyRowDiffToCache,
  applyRowDiffToPaginatedPages,
  canonicalizeArgsKey,
  compareSqlValues,
  computeSubscriptionId,
  dependencyTouchesTable,
  evaluateFilterExpression,
  extractTablesFromReadSet,
  flattenPaginatedPages,
  isRowDiffPayload,
  matchesReadDependency,
  subscriptionTopicForId,
  type PaginatedPage,
  type QueryReactivitySpec,
  type ReadDependency,
  type RowChange,
  type RowDiffPayload,
} from "./reactivity.js";

const q = createFilterBuilder();

describe("reactivity: value comparison & predicate matcher", () => {
  test("compareSqlValues handles nulls, numbers, booleans, strings, and NaN cleanly", () => {
    expect(compareSqlValues(null, null)).toBe(0);
    expect(compareSqlValues(undefined, null)).toBe(0);
    expect(compareSqlValues(null, 0)).toBe(-1);
    expect(compareSqlValues("a", undefined)).toBe(1);

    expect(compareSqlValues(1, 2)).toBe(-1);
    expect(compareSqlValues(10, 2)).toBe(1);
    expect(compareSqlValues(5, 5)).toBe(0);
    expect(compareSqlValues(Number.NaN, Number.NaN)).toBe(0);
    expect(compareSqlValues(Number.NaN, 0)).toBe(-1);

    expect(compareSqlValues(false, true)).toBe(-1);
    expect(compareSqlValues(true, false)).toBe(1);
    expect(compareSqlValues(true, true)).toBe(0);

    expect(compareSqlValues("alpha", "beta")).toBe(-1);
    expect(compareSqlValues("beta", "alpha")).toBe(1);
    expect(compareSqlValues("same", "same")).toBe(0);
  });

  test("dependencyTouchesTable and extractTablesFromReadSet deduplicate and sort", () => {
    const readSet: ReadDependency[] = [
      { kind: "point", table: "users", id: "u1" },
      { kind: "scan", table: "tasks", resultShape: "list" },
      { kind: "raw", tables: ["audit_logs", "tasks"] },
    ];

    expect(dependencyTouchesTable(readSet[0]!, "users")).toBe(true);
    expect(dependencyTouchesTable(readSet[0]!, "tasks")).toBe(false);
    expect(dependencyTouchesTable(readSet[2]!, "audit_logs")).toBe(true);
    expect(dependencyTouchesTable(readSet[2]!, "other")).toBe(false);
    expect(extractTablesFromReadSet(readSet)).toEqual(["audit_logs", "tasks", "users"]);
  });

  test("matchesReadDependency evaluates point, index range clauses, where, and nested filters", () => {
    const pointDep: ReadDependency = { kind: "point", table: "tasks", id: "t1" };
    expect(matchesReadDependency(pointDep, { _id: "t1", title: "A" })).toBe(true);
    expect(matchesReadDependency(pointDep, { _id: "t2", title: "B" })).toBe(false);
    expect(matchesReadDependency(pointDep, { _id: "t1" }, "other")).toBe(false);

    const range = createIndexRangeBuilder()
      .eq("tenantId", "org_1")
      .gte("score", 10)
      .lt("score", 50);

    const filter = q.and(
      q.neq("status", "archived"),
      q.or(
        q.in("priority", ["high", "urgent"]),
        q.and(q.gt("votes", 5), q.lte("votes", 100)),
      ),
      q.not(q.eq("deleted", true)),
      q.contains("tags", "backend"),
      q.startsWith("title", "Fix"),
      q.isNotNull("assignee.id"),
      q.isNull("deletedAt"),
    );

    const scanDep: ReadDependency = {
      kind: "scan",
      table: "tasks",
      indexName: "by_tenant_score",
      clauses: range.clauses,
      where: { workspace: "prod" },
      filter,
      resultShape: "list",
    };

    const matchingRow = {
      _id: "t10",
      tenantId: "org_1",
      score: 25,
      workspace: "prod",
      status: "open",
      priority: "urgent",
      votes: 1,
      deleted: false,
      tags: ["api", "backend"],
      title: "Fix race condition",
      assignee: { id: "u_9" },
      deletedAt: null,
    };

    expect(matchesReadDependency(scanDep, matchingRow)).toBe(true);
    // Boundary tests on range clauses
    expect(matchesReadDependency(scanDep, { ...matchingRow, score: 10 })).toBe(true);
    expect(matchesReadDependency(scanDep, { ...matchingRow, score: 9 })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, score: 50 })).toBe(false);
    // `or` second branch (votes in (5, 100])
    expect(matchesReadDependency(scanDep, { ...matchingRow, priority: "low", votes: 6 })).toBe(true);
    expect(matchesReadDependency(scanDep, { ...matchingRow, priority: "low", votes: 5 })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, priority: "low", votes: 101 })).toBe(false);
    // `not` + `neq` + `where` + `isNull` + `isNotNull` + `startsWith` + `contains`
    expect(matchesReadDependency(scanDep, { ...matchingRow, deleted: true })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, status: "archived" })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, workspace: "staging" })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, deletedAt: 12345 })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, assignee: {} })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, title: "Add feature" })).toBe(false);
    expect(matchesReadDependency(scanDep, { ...matchingRow, tags: ["frontend"] })).toBe(false);

    // Raw dependency is conservative
    const rawDep: ReadDependency = { kind: "raw", tables: ["tasks", "users"] };
    expect(matchesReadDependency(rawDep, { _id: "any" })).toBe(true);
    expect(matchesReadDependency(rawDep, { _id: "any" }, "tasks")).toBe(true);
    expect(matchesReadDependency(rawDep, { _id: "any" }, "billing")).toBe(false);
  });

  test("evaluateFilterExpression handles null comparison safety and field-to-field comparisons", () => {
    const expr = q.gt("current", q.field("target"));
    expect(evaluateFilterExpression(expr, { current: 15, target: 10 })).toBe(true);
    expect(evaluateFilterExpression(expr, { current: 5, target: 10 })).toBe(false);
    expect(evaluateFilterExpression(expr, { current: null, target: 10 })).toBe(false);
    expect(evaluateFilterExpression(q.contains("title", "live"), { title: "realtime live sync" })).toBe(true);
  });
});

describe("reactivity: ReactivityEngine matching & delta dispatch", () => {
  test("point lookup emits row_single set on insert/update and set null on delete", () => {
    const engine = new ReactivityEngine();
    const spec = engine.register({
      fnPath: "tasks:get",
      argsKey: canonicalizeArgsKey({ id: "t1" }),
      mode: "row_single",
      table: "tasks",
      resultCount: 0,
      readSet: [{ kind: "point", table: "tasks", id: "t1" }],
    });

    // Unrelated row should NOT match
    const unrelatedPlan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "insert",
          id: "t999",
          before: null,
          after: { _id: "t999", title: "Other" },
          ts: 100,
        },
      ],
      1,
    );
    expect(unrelatedPlan.matchedSubscriptionIds).toEqual([]);
    expect(unrelatedPlan.deltas).toEqual([]);
    expect(unrelatedPlan.invalidations).toEqual([]);
    expect(unrelatedPlan.legacyTableTopics).toEqual(["__fn:table:tasks"]);

    // Matching update
    const updatedRow = { _id: "t1", title: "Updated", done: true };
    const updatePlan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "update",
          id: "t1",
          before: { _id: "t1", title: "Old", done: false },
          after: updatedRow,
          ts: 200,
        },
      ],
      2,
    );
    expect(updatePlan.matchedSubscriptionIds).toEqual([spec.subscriptionId]);
    expect(updatePlan.invalidations).toEqual([]);
    expect(updatePlan.deltas).toEqual([
      {
        topic: spec.subscriptionTopic,
        event: ROW_DIFF_EVENT,
        payload: {
          table: "tasks",
          mode: "row_single",
          commitSeq: 2,
          ops: [{ op: "set", id: "t1", row: updatedRow }],
        },
      },
    ]);

    // Matching delete -> set null
    const deletePlan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "delete",
          id: "t1",
          before: updatedRow,
          after: null,
          ts: 300,
        },
      ],
      3,
    );
    expect(deletePlan.deltas).toEqual([
      {
        topic: spec.subscriptionTopic,
        event: ROW_DIFF_EVENT,
        payload: {
          table: "tasks",
          mode: "row_single",
          commitSeq: 3,
          ops: [{ op: "set", id: "t1", row: null }],
        },
      },
    ]);
  });

  test("cross-tenant isolation: Room A writes NEVER wake Room B subscriptions", () => {
    const engine = new ReactivityEngine();
    const roomB = engine.register({
      fnPath: "messages:list",
      argsKey: canonicalizeArgsKey({ roomId: "room-b" }),
      mode: "row_list",
      table: "messages",
      resultCount: 2,
      readSet: [
        {
          kind: "scan",
          table: "messages",
          indexName: "by_room",
          clauses: [{ op: "eq", field: "roomId", value: "room-b" }],
          resultShape: "list",
        },
      ],
    });

    const roomAChanges: RowChange[] = [
      {
        table: "messages",
        op: "insert",
        id: "m1",
        before: null,
        after: { _id: "m1", roomId: "room-a", text: "hi" },
        ts: 100,
      },
      {
        table: "messages",
        op: "update",
        id: "m1",
        before: { _id: "m1", roomId: "room-a", text: "hi" },
        after: { _id: "m1", roomId: "room-a", text: "edited" },
        ts: 101,
      },
      {
        table: "messages",
        op: "delete",
        id: "m1",
        before: { _id: "m1", roomId: "room-a", text: "edited" },
        after: null,
        ts: 102,
      },
    ];

    const plan = engine.matchChanges(roomAChanges, 10);
    expect(plan.matchedSubscriptionIds).toEqual([]);
    expect(plan.deltas).toEqual([]);
    expect(plan.invalidations).toEqual([]);
    expect(plan.legacyTableTopics).toEqual(["__fn:table:messages"]);
    expect(roomB.subscriptionTopic.startsWith(SUBSCRIPTION_TOPIC_PREFIX)).toBe(true);

    const stats = engine.getStats();
    expect(stats.totalChangesProcessed).toBe(3);
    expect(stats.totalSkippedNonMatching).toBe(1);
    expect(stats.totalDeltasPushed).toBe(0);
    expect(stats.totalInvalidationsPushed).toBe(0);
  });

  test("row crossing predicate boundary emits remove to old predicate and upsert to new predicate in the same batch", () => {
    const engine = new ReactivityEngine();
    const openSub = engine.register({
      fnPath: "tasks:byStatus",
      argsKey: canonicalizeArgsKey({ status: "open" }),
      mode: "row_list",
      table: "tasks",
      resultCount: 2,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          where: { status: "open" },
          resultShape: "list",
        },
      ],
    });
    const doneSub = engine.register({
      fnPath: "tasks:byStatus",
      argsKey: canonicalizeArgsKey({ status: "done" }),
      mode: "row_list",
      table: "tasks",
      resultCount: 1,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          where: { status: "done" },
          resultShape: "list",
        },
      ],
    });

    const beforeRow = { _id: "t1", title: "Ship Phase 3", status: "open", _creationTime: 100 };
    const afterRow = { _id: "t1", title: "Ship Phase 3", status: "done", _creationTime: 100 };

    const plan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "update",
          id: "t1",
          before: beforeRow,
          after: afterRow,
          ts: 500,
        },
      ],
      42,
    );

    expect(plan.invalidations).toEqual([]);
    expect(plan.matchedSubscriptionIds.sort()).toEqual(
      [openSub.subscriptionId, doneSub.subscriptionId].sort(),
    );

    const openDelta = plan.deltas.find((d) => d.topic === openSub.subscriptionTopic);
    const doneDelta = plan.deltas.find((d) => d.topic === doneSub.subscriptionTopic);

    expect(openDelta).toEqual({
      topic: openSub.subscriptionTopic,
      event: ROW_DIFF_EVENT,
      payload: {
        table: "tasks",
        mode: "row_list",
        commitSeq: 42,
        ops: [{ op: "remove", id: "t1" }],
      },
    });
    expect(doneDelta).toEqual({
      topic: doneSub.subscriptionTopic,
      event: ROW_DIFF_EVENT,
      payload: {
        table: "tasks",
        mode: "row_list",
        commitSeq: 42,
        ops: [{ op: "upsert", id: "t1", row: afterRow }],
      },
    });
  });

  test("take(N) limit-shrink safety: invalidates on delete from full window, emits row.diff on insert/update or non-full window", () => {
    const engine = new ReactivityEngine();
    const fullWindow = engine.register({
      fnPath: "tasks:top3",
      argsKey: canonicalizeArgsKey({ limit: 3 }),
      mode: "row_list",
      table: "tasks",
      order: { field: "priority", direction: "desc" },
      limit: 3,
      resultCount: 3,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          where: { active: true },
          order: { field: "priority", direction: "desc" },
          limit: 3,
          resultShape: "list",
        },
      ],
    });

    // 1. Insert into full window -> zero-refetch row.diff (client trims to limit)
    const insertPlan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "insert",
          id: "t4",
          before: null,
          after: { _id: "t4", active: true, priority: 99 },
          ts: 100,
        },
      ],
      1,
    );
    expect(insertPlan.invalidations).toEqual([]);
    expect(insertPlan.deltas).toHaveLength(1);
    expect(insertPlan.deltas[0]!.payload.ops).toEqual([
      { op: "upsert", id: "t4", row: { _id: "t4", active: true, priority: 99 } },
    ]);

    // 2. Update inside full window -> zero-refetch row.diff
    const updatePlan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "update",
          id: "t4",
          before: { _id: "t4", active: true, priority: 99 },
          after: { _id: "t4", active: true, priority: 100 },
          ts: 101,
        },
      ],
      2,
    );
    expect(updatePlan.invalidations).toEqual([]);
    expect(updatePlan.deltas).toHaveLength(1);

    // 3. Delete from full window (resultCount >= limit) -> fallback to invalidate so row #4 slides in!
    const deleteFullPlan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "delete",
          id: "t4",
          before: { _id: "t4", active: true, priority: 100 },
          after: null,
          ts: 102,
        },
      ],
      3,
    );
    expect(deleteFullPlan.deltas).toEqual([]);
    expect(deleteFullPlan.invalidations).toEqual([fullWindow.subscriptionTopic]);

    // 4. Delete from non-full window (resultCount < limit) -> safe row.diff remove
    const partialWindow = engine.register({
      fnPath: "tasks:top10",
      argsKey: canonicalizeArgsKey({ limit: 10 }),
      mode: "row_list",
      table: "tasks",
      limit: 10,
      resultCount: 2,
      readSet: [{ kind: "scan", table: "tasks", where: { active: true }, limit: 10, resultShape: "list" }],
    });
    const deletePartialPlan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "delete",
          id: "t1",
          before: { _id: "t1", active: true },
          after: null,
          ts: 103,
        },
      ],
      4,
    );
    const partialDelta = deletePartialPlan.deltas.find((d) => d.topic === partialWindow.subscriptionTopic);
    expect(partialDelta?.payload.ops).toEqual([{ op: "remove", id: "t1" }]);
  });

  test("pagination: isDone=true allows remove delta; non-first-page cursor falls back to invalidate", () => {
    const engine = new ReactivityEngine();

    const donePage = engine.register({
      fnPath: "tasks:paginate",
      argsKey: canonicalizeArgsKey({ cursor: null, limit: 2 }),
      mode: "row_paginated",
      table: "tasks",
      limit: 2,
      resultCount: 2,
      isDone: true,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          limit: 2,
          cursor: null,
          resultShape: "paginated",
        },
      ],
    });

    const page2 = engine.register({
      fnPath: "tasks:paginate",
      argsKey: canonicalizeArgsKey({ cursor: "eyJvZmZzZXQiOjJ9", limit: 2 }),
      mode: "row_paginated",
      table: "tasks",
      limit: 2,
      resultCount: 2,
      isDone: false,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          limit: 2,
          cursor: "eyJvZmZzZXQiOjJ9",
          resultShape: "paginated",
        },
      ],
    });

    const plan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "delete",
          id: "t1",
          before: { _id: "t1", title: "Done" },
          after: null,
          ts: 200,
        },
      ],
      7,
    );

    // page1 with isDone=true gets direct row.diff remove (no row #3 exists)
    expect(plan.deltas).toEqual([
      {
        topic: donePage.subscriptionTopic,
        event: ROW_DIFF_EVENT,
        payload: {
          table: "tasks",
          mode: "row_paginated",
          commitSeq: 7,
          ops: [{ op: "remove", id: "t1" }],
        },
      },
    ]);
    // page2 with non-null cursor invalidates to keep cursor boundaries consistent
    expect(plan.invalidations).toEqual([page2.subscriptionTopic]);
  });

  test("row_first emits set for safe insert-into-empty and sort-preserving update, and invalidates otherwise", () => {
    const engine = new ReactivityEngine();
    const spec = engine.register({
      fnPath: "tasks:latest",
      argsKey: canonicalizeArgsKey({ room: "alpha" }),
      mode: "row_first",
      table: "tasks",
      order: { field: "rank", direction: "asc" },
      resultCount: 0,
      readSet: [{ kind: "scan", table: "tasks", where: { room: "alpha" }, resultShape: "single" }],
    });

    // 1. Insert when resultCount === 0 -> emits set
    const row1 = { _id: "t1", room: "alpha", rank: 1, title: "First", _creationTime: 10 };
    const p1 = engine.matchChanges(
      [{ table: "tasks", op: "insert", id: "t1", before: null, after: row1, ts: 10 }],
      1,
    );
    expect(p1.invalidations).toEqual([]);
    expect(p1.deltas[0]?.payload.ops).toEqual([{ op: "set", id: "t1", row: row1 }]);

    // 2. In-place update without changing sort key (`rank`) -> emits set
    const row1Edited = { ...row1, title: "First Edited" };
    const p2 = engine.matchChanges(
      [{ table: "tasks", op: "update", id: "t1", before: row1, after: row1Edited, ts: 20 }],
      2,
    );
    expect(p2.invalidations).toEqual([]);
    expect(p2.deltas[0]?.payload.ops).toEqual([{ op: "set", id: "t1", row: row1Edited }]);

    // 3. Update that changes sort key (`rank`) -> invalidates safely
    const p3 = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "update",
          id: "t1",
          before: row1Edited,
          after: { ...row1Edited, rank: 99 },
          ts: 30,
        },
      ],
      3,
    );
    expect(p3.deltas).toEqual([]);
    expect(p3.invalidations).toEqual([spec.subscriptionTopic]);

    // 4. Delete -> invalidates safely
    const p4 = engine.matchChanges(
      [{ table: "tasks", op: "delete", id: "t1", before: row1Edited, after: null, ts: 40 }],
      4,
    );
    expect(p4.deltas).toEqual([]);
    expect(p4.invalidations).toEqual([spec.subscriptionTopic]);
  });

  test("raw SQL / multi-table join mode='invalidate' targets only touching tables", () => {
    const engine = new ReactivityEngine();
    const joinSub = engine.register({
      fnPath: "reports:taskStats",
      argsKey: "{}",
      mode: "invalidate",
      readSet: [{ kind: "raw", tables: ["tasks", "users"] }],
    });

    // Unrelated table write -> zero invalidations
    const pOther = engine.matchChanges(
      [{ table: "billing", op: "insert", id: "b1", before: null, after: { _id: "b1" }, ts: 10 }],
      1,
    );
    expect(pOther.invalidations).toEqual([]);
    expect(pOther.matchedSubscriptionIds).toEqual([]);

    // Touching table write -> targeted subscription invalidation
    const pMatch = engine.matchChanges(
      [{ table: "users", op: "update", id: "u1", before: { _id: "u1" }, after: { _id: "u1", name: "Ada" }, ts: 20 }],
      2,
    );
    expect(pMatch.deltas).toEqual([]);
    expect(pMatch.invalidations).toEqual([joinSub.subscriptionTopic]);
    expect(pMatch.matchedSubscriptionIds).toEqual([joinSub.subscriptionId]);
  });

  test("deterministic subscriptionId sharing, touch, unregister, and TTL pruning", () => {
    let clock = 1_000;
    const engine = new ReactivityEngine({ defaultTtlMs: 5_000, now: () => clock });

    const argsA = canonicalizeArgsKey({ b: 2, a: 1 });
    const argsB = canonicalizeArgsKey({ a: 1, b: 2 });
    expect(argsA).toBe(argsB);

    const subId = computeSubscriptionId("tasks:list", argsA);
    expect(subId).toMatch(/^s_[0-9a-f]{16}$/);
    expect(subscriptionTopicForId(subId)).toBe(`__fn:sub:${subId}`);

    // Two clients registering the same query share ONE subscription slot
    const s1 = engine.register({
      fnPath: "tasks:list",
      argsKey: argsA,
      mode: "row_list",
      table: "tasks",
      resultCount: 1,
      readSet: [{ kind: "scan", table: "tasks", resultShape: "list" }],
    });
    clock = 2_000;
    const s2 = engine.register({
      fnPath: "tasks:list",
      argsKey: argsB,
      mode: "row_list",
      table: "tasks",
      resultCount: 3,
      readSet: [{ kind: "scan", table: "tasks", resultShape: "list" }],
    });

    expect(s1.subscriptionId).toBe(s2.subscriptionId);
    expect(engine.getStats().activeSubscriptions).toBe(1);
    expect(engine.getSubscription(s1.subscriptionId)?.resultCount).toBe(3);

    // Register a second distinct subscription with shorter TTL
    const shortSub = engine.register({
      fnPath: "tasks:get",
      argsKey: canonicalizeArgsKey({ id: "t1" }),
      mode: "row_single",
      table: "tasks",
      ttlMs: 1_000,
      readSet: [{ kind: "point", table: "tasks", id: "t1" }],
    });
    expect(engine.getStats().activeSubscriptions).toBe(2);

    // Advance time so shortSub expires (registered at 2_000, ttl 1_000) while s1 is still alive
    clock = 3_500;
    engine.touch(s1.subscriptionId); // refreshes s1 lastSeenAt to 3_500
    expect(engine.pruneExpired()).toBe(1);
    expect(engine.getSubscription(shortSub.subscriptionId)).toBeUndefined();
    expect(engine.getSubscription(s1.subscriptionId)).toBeDefined();

    // Advance past s1 TTL (3_500 + 5_000 = 8_500)
    expect(engine.pruneExpired(8_499)).toBe(0);
    expect(engine.pruneExpired(8_500)).toBe(1);
    expect(engine.getStats().activeSubscriptions).toBe(0);
    expect(engine.getStats().indexedTables).toBe(0);
  });

  test("same-transaction insert + delete coalesces cleanly to a no-op", () => {
    const engine = new ReactivityEngine();
    engine.register({
      fnPath: "tasks:list",
      argsKey: "{}",
      mode: "row_list",
      table: "tasks",
      resultCount: 0,
      readSet: [{ kind: "scan", table: "tasks", resultShape: "list" }],
    });

    const plan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "insert",
          id: "temp_1",
          before: null,
          after: { _id: "temp_1", title: "Transient" },
          ts: 1,
        },
        {
          table: "tasks",
          op: "delete",
          id: "temp_1",
          before: { _id: "temp_1", title: "Transient" },
          after: null,
          ts: 2,
        },
      ],
      1,
    );

    expect(plan.deltas).toEqual([]);
    expect(plan.invalidations).toEqual([]);
    expect(plan.matchedSubscriptionIds).toEqual([]);
  });
});

describe("reactivity: applyRowDiffToCache", () => {
  test("patches row_single and row_first caches directly", () => {
    const doc = { _id: "t1", title: "Hello", _creationTime: 1 };
    const updated = { _id: "t1", title: "Updated", _creationTime: 1 };

    const setRes = applyRowDiffToCache(doc, {
      table: "tasks",
      mode: "row_single",
      commitSeq: 1,
      ops: [{ op: "set", id: "t1", row: updated }],
    });
    expect(setRes).toEqual({ handled: true, next: updated });

    const delRes = applyRowDiffToCache(updated, {
      table: "tasks",
      mode: "row_single",
      commitSeq: 2,
      ops: [{ op: "set", id: "t1", row: null }],
    });
    expect(delRes).toEqual({ handled: true, next: null });

    const firstRes = applyRowDiffToCache(null, {
      table: "tasks",
      mode: "row_first",
      commitSeq: 3,
      ops: [{ op: "set", id: "t1", row: doc }],
    });
    expect(firstRes).toEqual({ handled: true, next: doc });
  });

  test("patches row_list with deterministic sorting (asc, desc, tie-break _id) and limit cap", () => {
    const previous = [
      { _id: "b", score: 10, _creationTime: 200 },
      { _id: "a", score: 20, _creationTime: 100 },
    ];

    const payload: RowDiffPayload = {
      table: "scores",
      mode: "row_list",
      commitSeq: 5,
      ops: [
        { op: "upsert", id: "c", row: { _id: "c", score: 20, _creationTime: 300 } },
        { op: "upsert", id: "d", row: { _id: "d", score: 30, _creationTime: 400 } },
        { op: "remove", id: "b" },
      ],
    };

    // Descending by score, tie-break _id asc, capped at limit: 2
    const descSpec: Pick<QueryReactivitySpec, "mode" | "order" | "limit" | "table"> = {
      mode: "row_list",
      table: "scores",
      order: { field: "score", direction: "desc" },
      limit: 2,
    };
    const descRes = applyRowDiffToCache(previous, payload, descSpec);
    expect(descRes.handled).toBe(true);
    if (descRes.handled) {
      expect((descRes.next as Array<{ _id: string }>).map((r) => r._id)).toEqual(["d", "a"]);
    }
    // Original array is never mutated
    expect(previous.map((r) => r._id)).toEqual(["b", "a"]);

    // Default ordering (_creationTime asc, tie-break _id asc) without limit
    const ascRes = applyRowDiffToCache(previous, payload, { mode: "row_list", table: "scores" });
    expect(ascRes.handled).toBe(true);
    if (ascRes.handled) {
      expect((ascRes.next as Array<{ _id: string }>).map((r) => r._id)).toEqual(["a", "c", "d"]);
    }

    // Incompatible previous value falls back to refetch
    expect(applyRowDiffToCache({ notAnArray: true }, payload)).toEqual({ handled: false });
  });

  test("patches row_paginated items while preserving nextCursor and isDone", () => {
    const previous = {
      items: [
        { _id: "t1", title: "One", _creationTime: 10 },
        { _id: "t2", title: "Two", _creationTime: 20 },
      ],
      nextCursor: "cursor_abc",
      isDone: false,
    };

    const payload: RowDiffPayload = {
      table: "tasks",
      mode: "row_paginated",
      commitSeq: 9,
      ops: [
        { op: "upsert", id: "t2", row: { _id: "t2", title: "Two Edited", _creationTime: 20 } },
        { op: "upsert", id: "t0", row: { _id: "t0", title: "Zero", _creationTime: 5 } },
      ],
    };

    const res = applyRowDiffToCache(previous, payload, {
      mode: "row_paginated",
      table: "tasks",
      order: { field: "_creationTime", direction: "asc" },
      limit: 2,
    });

    expect(res).toEqual({
      handled: true,
      next: {
        items: [
          { _id: "t0", title: "Zero", _creationTime: 5 },
          { _id: "t1", title: "One", _creationTime: 10 },
        ],
        nextCursor: "cursor_abc",
        isDone: false,
      },
    });

    // Incompatible shape falls back to refetch
    expect(applyRowDiffToCache([], payload)).toEqual({ handled: false });
    expect(applyRowDiffToCache({ items: [] }, payload)).toEqual({ handled: false });
  });

  test("isRowDiffPayload validates wire payloads strictly", () => {
    expect(
      isRowDiffPayload({
        table: "tasks",
        mode: "row_list",
        commitSeq: 1,
        ops: [{ op: "upsert", id: "t1", row: { _id: "t1" } }, { op: "remove", id: "t2" }],
      }),
    ).toBe(true);
    expect(isRowDiffPayload(null)).toBe(false);
    expect(isRowDiffPayload({ table: "tasks", mode: "invalidate", commitSeq: 1, ops: [] })).toBe(false);
    expect(isRowDiffPayload({ table: "tasks", mode: "row_list", commitSeq: 1, ops: [{ op: "upsert", id: "t1", row: null }] })).toBe(false);
  });

  test("end-to-end: ReactivityEngine delta feeds directly into applyRowDiffToCache", () => {
    const engine = new ReactivityEngine();
    const spec = engine.register({
      fnPath: "tasks:listRoom",
      argsKey: canonicalizeArgsKey({ roomId: "r1" }),
      mode: "row_list",
      table: "tasks",
      order: { field: "_creationTime", direction: "desc" },
      limit: 3,
      resultCount: 2,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          where: { roomId: "r1" },
          order: { field: "_creationTime", direction: "desc" },
          limit: 3,
          resultShape: "list",
        },
      ],
    });

    const initialCache = [
      { _id: "t2", roomId: "r1", title: "Second", _creationTime: 200 },
      { _id: "t1", roomId: "r1", title: "First", _creationTime: 100 },
    ];

    const plan = engine.matchChanges(
      [
        {
          table: "tasks",
          op: "insert",
          id: "t3",
          before: null,
          after: { _id: "t3", roomId: "r1", title: "Third", _creationTime: 300 },
          ts: 300,
        },
        {
          table: "tasks",
          op: "insert",
          id: "t_other",
          before: null,
          after: { _id: "t_other", roomId: "r2", title: "Other Room", _creationTime: 350 },
          ts: 350,
        },
      ],
      11,
    );

    expect(plan.deltas).toHaveLength(1);
    const patched = applyRowDiffToCache(initialCache, plan.deltas[0]!.payload, spec);
    expect(patched).toEqual({
      handled: true,
      next: [
        { _id: "t3", roomId: "r1", title: "Third", _creationTime: 300 },
        { _id: "t2", roomId: "r1", title: "Second", _creationTime: 200 },
        { _id: "t1", roomId: "r1", title: "First", _creationTime: 100 },
      ],
    });
  });
});

describe("reactivity: Phase 4 multi-page cursor pagination patcher", () => {
  type Msg = { _id: string; _creationTime: number; body: string; rank?: number };

  const makeTwoPages = (lastDone = false): PaginatedPage<Msg>[] => [
    {
      items: [
        { _id: "m1", _creationTime: 10, body: "One" },
        { _id: "m3", _creationTime: 30, body: "Three" },
      ],
      nextCursor: "cursor_p1",
      isDone: false,
    },
    {
      items: [
        { _id: "m5", _creationTime: 50, body: "Five" },
        { _id: "m7", _creationTime: 70, body: "Seven" },
      ],
      nextCursor: lastDone ? null : "cursor_p2",
      isDone: lastDone,
    },
  ];

  test("inserts into page 1 and middle of page 2 in exact sorted order", () => {
    const pages = makeTwoPages(false);
    const payload: RowDiffPayload = {
      table: "messages",
      mode: "row_paginated",
      commitSeq: 1,
      ops: [
        { op: "upsert", id: "m2", row: { _id: "m2", _creationTime: 20, body: "Two" } },
        { op: "upsert", id: "m6", row: { _id: "m6", _creationTime: 60, body: "Six" } },
      ],
    };

    const res = applyRowDiffToPaginatedPages(pages, payload, {
      order: { field: "_creationTime", direction: "asc" },
    });

    expect(res.handled).toBe(true);
    if (!res.handled) return;
    expect(res.pages[0]!.items.map((m) => m._id)).toEqual(["m1", "m2", "m3"]);
    expect(res.pages[0]!.nextCursor).toBe("cursor_p1");
    expect(res.pages[1]!.items.map((m) => m._id)).toEqual(["m5", "m6", "m7"]);
    expect(res.pages[1]!.nextCursor).toBe("cursor_p2");
    // Input pages are never mutated
    expect(pages[0]!.items.map((m) => m._id)).toEqual(["m1", "m3"]);
    expect(pages[1]!.items.map((m) => m._id)).toEqual(["m5", "m7"]);
  });

  test("ignores inserts beyond unloaded tail when !lastPage.isDone, and inserts at tail when isDone: true", () => {
    const insertBeyond: RowDiffPayload = {
      table: "messages",
      mode: "row_paginated",
      commitSeq: 2,
      ops: [{ op: "upsert", id: "m9", row: { _id: "m9", _creationTime: 90, body: "Nine" } }],
    };

    // !isDone -> ignored cleanly
    const openRes = applyRowDiffToPaginatedPages(makeTwoPages(false), insertBeyond, {
      order: { field: "_creationTime", direction: "asc" },
    });
    expect(openRes.handled).toBe(true);
    if (openRes.handled) {
      expect(flattenPaginatedPages(openRes.pages).map((m) => m._id)).toEqual([
        "m1",
        "m3",
        "m5",
        "m7",
      ]);
    }

    // isDone: true -> appended to last page
    const doneRes = applyRowDiffToPaginatedPages(makeTwoPages(true), insertBeyond, {
      order: { field: "_creationTime", direction: "asc" },
    });
    expect(doneRes.handled).toBe(true);
    if (doneRes.handled) {
      expect(doneRes.pages[1]!.items.map((m) => m._id)).toEqual(["m5", "m7", "m9"]);
      expect(flattenPaginatedPages(doneRes.pages).map((m) => m._id)).toEqual([
        "m1",
        "m3",
        "m5",
        "m7",
        "m9",
      ]);
    }
  });

  test("supports descending order (newest items insert at top of page 1, older than tail ignored)", () => {
    const descPages: PaginatedPage<Msg>[] = [
      {
        items: [
          { _id: "m7", _creationTime: 70, body: "Seven" },
          { _id: "m5", _creationTime: 50, body: "Five" },
        ],
        nextCursor: "c1",
        isDone: false,
      },
      {
        items: [
          { _id: "m3", _creationTime: 30, body: "Three" },
          { _id: "m1", _creationTime: 10, body: "One" },
        ],
        nextCursor: "c2",
        isDone: false,
      },
    ];

    const payload: RowDiffPayload = {
      table: "messages",
      mode: "row_paginated",
      commitSeq: 3,
      ops: [
        { op: "upsert", id: "m9", row: { _id: "m9", _creationTime: 90, body: "Newest" } },
        { op: "upsert", id: "m0", row: { _id: "m0", _creationTime: 1, body: "Ancient" } },
      ],
    };

    const res = applyRowDiffToPaginatedPages(descPages, payload, {
      order: { field: "_creationTime", direction: "desc" },
    });
    expect(res.handled).toBe(true);
    if (!res.handled) return;
    expect(res.pages[0]!.items.map((m) => m._id)).toEqual(["m9", "m7", "m5"]);
    expect(res.pages[1]!.items.map((m) => m._id)).toEqual(["m3", "m1"]);
  });

  test("updates items in-place and re-sorts cleanly across pages when sort key changes", () => {
    const pages = makeTwoPages(false);

    // In-place update (same sort key)
    const inPlacePayload: RowDiffPayload = {
      table: "messages",
      mode: "row_paginated",
      commitSeq: 4,
      ops: [
        { op: "upsert", id: "m5", row: { _id: "m5", _creationTime: 50, body: "Five Edited" } },
      ],
    };
    const r1 = applyRowDiffToPaginatedPages(pages, inPlacePayload, {});
    expect(r1.handled).toBe(true);
    if (!r1.handled) return;
    expect(r1.pages[1]!.items[0]!.body).toBe("Five Edited");
    expect(r1.pages[0]!.items.map((m) => m._id)).toEqual(["m1", "m3"]);
    expect(r1.pages[1]!.items.map((m) => m._id)).toEqual(["m5", "m7"]);

    // Sort key changed: m7 moves from page 2 into page 1 between m1 and m3 with zero duplicates
    const resortPayload: RowDiffPayload = {
      table: "messages",
      mode: "row_paginated",
      commitSeq: 5,
      ops: [
        { op: "upsert", id: "m7", row: { _id: "m7", _creationTime: 20, body: "Seven Promoted" } },
      ],
    };
    const r2 = applyRowDiffToPaginatedPages(r1.pages, resortPayload, {
      order: { field: "_creationTime", direction: "asc" },
    });
    expect(r2.handled).toBe(true);
    if (!r2.handled) return;
    expect(r2.pages[0]!.items.map((m) => m._id)).toEqual(["m1", "m7", "m3"]);
    expect(r2.pages[1]!.items.map((m) => m._id)).toEqual(["m5"]);
  });

  test("deletes items cleanly without cursor shift or duplicates", () => {
    const pages = makeTwoPages(false);
    const delPayload: RowDiffPayload = {
      table: "messages",
      mode: "row_paginated",
      commitSeq: 6,
      ops: [{ op: "remove", id: "m3" }],
    };

    const res = applyRowDiffToPaginatedPages(pages, delPayload, {});
    expect(res.handled).toBe(true);
    if (!res.handled) return;
    expect(res.pages[0]!.items.map((m) => m._id)).toEqual(["m1"]);
    expect(res.pages[0]!.nextCursor).toBe("cursor_p1");
    expect(res.pages[1]!.items.map((m) => m._id)).toEqual(["m5", "m7"]);
    expect(res.pages[1]!.nextCursor).toBe("cursor_p2");
  });

  test("flattenPaginatedPages deduplicates overlapping _id across page boundaries", () => {
    const overlapping: PaginatedPage<Msg>[] = [
      {
        items: [
          { _id: "m1", _creationTime: 10, body: "One" },
          { _id: "m2", _creationTime: 20, body: "Two" },
        ],
        nextCursor: "c1",
        isDone: false,
      },
      {
        items: [
          { _id: "m2", _creationTime: 20, body: "Two Duplicate" },
          { _id: "m3", _creationTime: 30, body: "Three" },
        ],
        nextCursor: null,
        isDone: true,
      },
    ];

    const flat = flattenPaginatedPages(overlapping);
    expect(flat.map((m) => m._id)).toEqual(["m1", "m2", "m3"]);
    expect(flat[1]!.body).toBe("Two");
  });
});

test("equality lookup skips unrelated rooms and covers moves, mixed dependencies and disposal", () => {
  const engine = new ReactivityEngine();
  const add = (key: string, ...readSet: ReadDependency[]) =>
    engine.register({ fnPath: "messages:list", argsKey: key, mode: "invalidate", readSet });
  for (let i = 0; i < 1000; i++) {
    add(String(i), { kind: "scan", table: "messages", where: { "info.room": i }, resultShape: "list" });
  }
  const mixed = add("mixed", {kind:"point", table:"messages", id:"other"}, {kind:"raw", tables:["messages"]});
  let reads = 0;
  const change: RowChange = {table:"messages", op:"update", id:"m", ts:1,
    before:{info:{room:0}}, after:{get info(){ reads++; return {room:1}; }}};
  expect(engine.matchChanges([change]).matchedSubscriptionIds).toHaveLength(3);
  expect(reads).toBeLessThan(10);
  engine.unregister(mixed.subscriptionId);
  expect(engine.matchChanges([change]).matchedSubscriptionIds).toHaveLength(2);
});

test("small patches reposition changed rows in long sorted lists without mutating the snapshot", () => {
  const rows = Array.from({length:100}, (_,i) => ({_id:String(i), _creationTime:i}));
  const moved = {_id:"99", _creationTime:3.5};
  const result = applyRowDiffToCache(rows, {
    mode:"row_list", table:"tasks", commitSeq:2,
    ops:[{op:"upsert",id:"99",row:moved},{op:"remove",id:"3"}],
  }, {mode:"row_list",order:{field:"_creationTime",direction:"asc"},limit:5});
  expect(result).toEqual({handled:true,next:[rows[0],rows[1],rows[2],moved,rows[4]]});
  expect(rows[99]!._creationTime).toBe(99);
});
