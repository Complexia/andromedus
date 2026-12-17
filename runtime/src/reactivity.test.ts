import { describe, expect, test } from "bun:test";
import {
  EdgeReactivityRegistry,
  computeSubscriptionId,
  matchesReadDependency,
  type FilterExpression,
  type ReadDependency,
} from "./reactivity";

describe("Edge reactivity predicate matching", () => {
  test("matchesReadDependency evaluates point, scan (clauses/where/filter), and raw dependencies", () => {
    const pointDep: ReadDependency = { kind: "point", table: "tasks", id: "task_1" };
    expect(matchesReadDependency(pointDep, { _id: "task_1", title: "A" }, "tasks")).toBe(true);
    expect(matchesReadDependency(pointDep, { _id: "task_2", title: "B" }, "tasks")).toBe(false);
    expect(matchesReadDependency(pointDep, { _id: "task_1", title: "A" }, "other")).toBe(false);
    expect(matchesReadDependency(pointDep, null, "tasks")).toBe(false);

    const rangeScan: ReadDependency = {
      kind: "scan",
      table: "tasks",
      clauses: [
        { op: "eq", field: "roomId", value: "room-a" },
        { op: "gte", field: "priority", value: 2 },
        { op: "lt", field: "priority", value: 5 },
      ],
      where: { "meta.archived": false },
    };
    expect(
      matchesReadDependency(
        rangeScan,
        { _id: "t1", roomId: "room-a", priority: 2, meta: { archived: false } },
        "tasks",
      ),
    ).toBe(true);
    expect(
      matchesReadDependency(
        rangeScan,
        { _id: "t2", roomId: "room-a", priority: 5, meta: { archived: false } },
        "tasks",
      ),
    ).toBe(false);
    expect(
      matchesReadDependency(
        rangeScan,
        { _id: "t3", roomId: "room-b", priority: 3, meta: { archived: false } },
        "tasks",
      ),
    ).toBe(false);
    expect(
      matchesReadDependency(
        rangeScan,
        { _id: "t4", roomId: "room-a", priority: 3, meta: { archived: true } },
        "tasks",
      ),
    ).toBe(false);

    const complexFilter: FilterExpression = {
      type: "and",
      clauses: [
        {
          type: "or",
          clauses: [
            { type: "eq", left: { type: "field", path: "status" }, right: { type: "literal", value: "open" } },
            { type: "in", left: { type: "field", path: "status" }, values: ["triaged", "blocked"] },
          ],
        },
        {
          type: "not",
          expr: { type: "eq", left: { type: "field", path: "deleted" }, right: { type: "literal", value: true } },
        },
        {
          type: "gt",
          left: { type: "field", path: "score" },
          right: { type: "literal", value: 10 },
        },
        {
          type: "lte",
          left: { type: "field", path: "score" },
          right: { type: "literal", value: 100 },
        },
        {
          type: "neq",
          left: { type: "field", path: "owner" },
          right: { type: "literal", value: "bot" },
        },
      ],
    };

    const filterScan: ReadDependency = { kind: "scan", table: "tasks", filter: complexFilter };
    expect(
      matchesReadDependency(
        filterScan,
        { _id: "t1", status: "open", deleted: false, score: 42, owner: "alice" },
        "tasks",
      ),
    ).toBe(true);
    expect(
      matchesReadDependency(
        filterScan,
        { _id: "t2", status: "blocked", deleted: false, score: 100, owner: "bob" },
        "tasks",
      ),
    ).toBe(true);
    expect(
      matchesReadDependency(
        filterScan,
        { _id: "t3", status: "closed", deleted: false, score: 50, owner: "alice" },
        "tasks",
      ),
    ).toBe(false);
    expect(
      matchesReadDependency(
        filterScan,
        { _id: "t4", status: "open", deleted: true, score: 50, owner: "alice" },
        "tasks",
      ),
    ).toBe(false);
    expect(
      matchesReadDependency(
        filterScan,
        { _id: "t5", status: "open", deleted: false, score: 10, owner: "alice" },
        "tasks",
      ),
    ).toBe(false);
    expect(
      matchesReadDependency(
        filterScan,
        { _id: "t6", status: "open", deleted: false, score: 50, owner: "bot" },
        "tasks",
      ),
    ).toBe(false);

    const rawDep: ReadDependency = { kind: "raw", tables: ["tasks", "users"] };
    expect(matchesReadDependency(rawDep, { _id: "x" }, "tasks")).toBe(true);
    expect(matchesReadDependency(rawDep, { _id: "x" }, "users")).toBe(true);
    expect(matchesReadDependency(rawDep, { _id: "x" }, "billing")).toBe(false);
  });

  test("generates deterministic FNV-1a 64-bit s_<16hex> subscriptionId independent of key order", () => {
    const id1 = computeSubscriptionId({
      functionName: "tasks/list",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          where: { roomId: "room-a", done: false },
        },
      ],
    });
    const id2 = computeSubscriptionId({
      functionName: "tasks/list",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          where: { done: false, roomId: "room-a" },
        },
      ],
    });
    expect(id1).toMatch(/^s_[0-9a-f]{16}$/);
    expect(id1).toBe(id2);
  });
});

describe("EdgeReactivityRegistry", () => {
  test("isolates cross-room subscriptions with zero false positives and handles filter boundary moves", () => {
    const registry = new EdgeReactivityRegistry();

    const subA = registry.register({
      functionName: "tasks/byRoom",
      argsHash: "room-a",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          clauses: [{ op: "eq", field: "roomId", value: "room-a" }],
        },
      ],
    });

    const subB = registry.register({
      functionName: "tasks/byRoom",
      argsHash: "room-b",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          clauses: [{ op: "eq", field: "roomId", value: "room-b" }],
        },
      ],
    });

    expect(subA.subscriptionId).not.toBe(subB.subscriptionId);
    expect(subA.subscriptionTopic).toBe(`__fn:sub:${subA.subscriptionId}`);

    // Insert into room-a -> ONLY Room A matches, Room B gets ZERO messages
    const insertMatch = registry.matchChanges(
      [
        {
          table: "tasks",
          op: "insert",
          id: "t1",
          before: null,
          after: { _id: "t1", roomId: "room-a", title: "Ship Phase 3" },
        },
      ],
      10,
    );

    expect(insertMatch.invalidations).toEqual([]);
    expect(insertMatch.matchedSubscriptionIds).toEqual([subA.subscriptionId]);
    expect(insertMatch.deltas).toHaveLength(1);
    expect(insertMatch.deltas[0]).toEqual({
      subscriptionId: subA.subscriptionId,
      topic: subA.subscriptionTopic,
      event: "row.diff",
      payload: {
        subscriptionId: subA.subscriptionId,
        mode: "row_list",
        commitSeq: 10,
        ops: [
          {
            op: "upsert",
            table: "tasks",
            id: "t1",
            doc: { _id: "t1", roomId: "room-a", title: "Ship Phase 3" },
          },
        ],
      },
    });
    expect(insertMatch.legacyTableTopics).toEqual(["__fn:table:tasks"]);

    // Move t1 from room-a to room-b -> Room A gets remove, Room B gets upsert
    const moveMatch = registry.matchChanges(
      [
        {
          table: "tasks",
          op: "update",
          id: "t1",
          before: { _id: "t1", roomId: "room-a", title: "Ship Phase 3" },
          after: { _id: "t1", roomId: "room-b", title: "Ship Phase 3" },
        },
      ],
      11,
    );

    expect(moveMatch.invalidations).toEqual([]);
    expect(moveMatch.deltas).toHaveLength(2);
    const deltaA = moveMatch.deltas.find((d) => d.subscriptionId === subA.subscriptionId);
    const deltaB = moveMatch.deltas.find((d) => d.subscriptionId === subB.subscriptionId);
    expect(deltaA?.payload.ops).toEqual([{ op: "remove", table: "tasks", id: "t1" }]);
    expect(deltaB?.payload.ops).toEqual([
      {
        op: "upsert",
        table: "tasks",
        id: "t1",
        doc: { _id: "t1", roomId: "room-b", title: "Ship Phase 3" },
      },
    ]);

    expect(registry.getStats()).toEqual({
      activeSubscriptions: 2,
      totalChangesProcessed: 2,
      totalDeltasPushed: 3,
      totalInvalidationsPushed: 0,
      totalSkippedNonMatching: 1,
    });
  });

  test("handles row_single set/null diffs, limit-shrink safety fallback, non-null cursor fallback, and TTL expiry", () => {
    let nowMs = 1_750_000_000_000;
    const registry = new EdgeReactivityRegistry(() => nowMs);

    const singleSub = registry.register({
      mode: "row_single",
      dependencies: [{ kind: "point", table: "tasks", id: "task_single" }],
    });

    const cappedFullSub = registry.register({
      functionName: "tasks/top5",
      mode: "row_list",
      limit: 5,
      resultCount: 5,
      dependencies: [{ kind: "scan", table: "tasks", clauses: [{ op: "eq", field: "roomId", value: "r1" }] }],
    });

    const cappedUnderSub = registry.register({
      functionName: "tasks/top5-under",
      mode: "row_list",
      limit: 5,
      resultCount: 2,
      dependencies: [{ kind: "scan", table: "tasks", clauses: [{ op: "eq", field: "roomId", value: "r2" }] }],
    });

    const paginatedCursorSub = registry.register({
      functionName: "tasks/page2",
      mode: "row_paginated",
      cursor: "eyJvZmZzZXQiOjEwfQ",
      dependencies: [{ kind: "scan", table: "tasks", clauses: [{ op: "eq", field: "roomId", value: "r3" }] }],
    });

    // 1. row_single upsert -> set doc; delete -> set null
    const singleUp = registry.matchChanges(
      [
        {
          table: "tasks",
          op: "update",
          id: "task_single",
          before: { _id: "task_single", title: "old" },
          after: { _id: "task_single", title: "new" },
        },
      ],
      1,
    );
    expect(singleUp.deltas).toHaveLength(1);
    expect(singleUp.deltas[0]!.payload.ops).toEqual([{ op: "set", doc: { _id: "task_single", title: "new" } }]);

    const singleDel = registry.matchChanges(
      [
        {
          table: "tasks",
          op: "delete",
          id: "task_single",
          before: { _id: "task_single", title: "new" },
          after: null,
        },
      ],
      2,
    );
    expect(singleDel.deltas[0]!.payload.ops).toEqual([{ op: "set", doc: null }]);

    // 2. Removing a row from a full capped window (limit=5, resultCount=5) falls back to invalidate
    const cappedDel = registry.matchChanges(
      [
        {
          table: "tasks",
          op: "delete",
          id: "t_r1",
          before: { _id: "t_r1", roomId: "r1" },
          after: null,
        },
      ],
      3,
    );
    expect(cappedDel.deltas).toEqual([]);
    expect(cappedDel.invalidations).toEqual([cappedFullSub.subscriptionTopic]);

    // 3. Removing a row from an under-cap window (limit=5, resultCount=2) emits direct row.diff remove
    const underDel = registry.matchChanges(
      [
        {
          table: "tasks",
          op: "delete",
          id: "t_r2",
          before: { _id: "t_r2", roomId: "r2" },
          after: null,
        },
      ],
      4,
    );
    expect(underDel.invalidations).toEqual([]);
    expect(underDel.deltas).toHaveLength(1);
    expect(underDel.deltas[0]!.subscriptionId).toBe(cappedUnderSub.subscriptionId);
    expect(underDel.deltas[0]!.payload.ops).toEqual([{ op: "remove", table: "tasks", id: "t_r2" }]);

    // 4. Non-null cursor paginated query falls back to invalidate
    const cursorInsert = registry.matchChanges(
      [
        {
          table: "tasks",
          op: "insert",
          id: "t_r3",
          before: null,
          after: { _id: "t_r3", roomId: "r3" },
        },
      ],
      5,
    );
    expect(cursorInsert.deltas).toEqual([]);
    expect(cursorInsert.invalidations).toEqual([paginatedCursorSub.subscriptionTopic]);

    // 5. Touch extends TTL, unregister removes, pruneExpired sweeps stale subs
    registry.touch(singleSub.subscriptionId, 60_000);
    expect(registry.unregister(paginatedCursorSub.subscriptionId)).toBe(true);
    expect(registry.unregister(paginatedCursorSub.subscriptionId)).toBe(false);

    nowMs += 30_000;
    expect(registry.pruneExpired(nowMs)).toEqual([]);

    nowMs += 15 * 60_000;
    const pruned = registry.pruneExpired(nowMs);
    expect(pruned.length).toBe(3);
    expect(registry.getStats().activeSubscriptions).toBe(0);
  });

  test("Wave 4: bounds filter AST depth/nodes, value recursion depth, and blocks prototype field lookups", () => {
    const registry = new EdgeReactivityRegistry();

    // Filter AST nesting depth > 16 rejected
    let deepFilter: Record<string, unknown> = {
      type: "eq",
      left: { type: "field", path: "x" },
      right: { type: "literal", value: 1 },
    };
    for (let i = 0; i < 18; i++) {
      deepFilter = { type: "not", expr: deepFilter };
    }
    expect(() =>
      registry.register({
        dependencies: [{ kind: "scan", table: "tasks", filter: deepFilter as never }],
      }),
    ).toThrow(/maximum nesting depth/i);

    // Filter AST node count > 128 rejected
    const wideFilter = {
      type: "or",
      clauses: Array.from({ length: 130 }, (_, i) => ({
        type: "eq",
        left: { type: "field", path: "x" },
        right: { type: "literal", value: i },
      })),
    };
    expect(() =>
      registry.register({
        dependencies: [{ kind: "scan", table: "tasks", filter: wideFilter as never }],
      }),
    ).toThrow(/maximum node count/i);

    // Deeply nested value in where rejected by canonicalizeValue recursion guard
    let deepVal: Record<string, unknown> = { leaf: 1 };
    for (let i = 0; i < 20; i++) {
      deepVal = { nested: deepVal };
    }
    expect(() =>
      registry.register({
        dependencies: [{ kind: "scan", table: "tasks", where: { payload: deepVal } }],
      }),
    ).toThrow(/maximum nesting depth/i);

    // Prototype property paths return undefined (do not leak Object.prototype.toString / constructor)
    const protoMatch = matchesReadDependency(
      {
        kind: "scan",
        table: "tasks",
        filter: { type: "isNotNull", expr: { type: "field", path: "toString" } },
      },
      { _id: "1", title: "hi" },
      "tasks",
    );
    expect(protoMatch).toBe(false);
  });

  test("Track 1 Bug 5: optional omitted columns match IS NULL predicates in clauses, where, filter, and EdgeReactivityRegistry", () => {
    const omittedRow = { _id: "t1", title: "Active task" };
    const deletedRow = { _id: "t1", title: "Active task", deletedAt: 1700000000 };

    const clauseDep: ReadDependency = {
      kind: "scan",
      table: "tasks",
      clauses: [{ op: "eq", field: "deletedAt", value: null }],
    };
    const whereDep: ReadDependency = {
      kind: "scan",
      table: "tasks",
      where: { deletedAt: null },
    };
    const filterEqDep: ReadDependency = {
      kind: "scan",
      table: "tasks",
      filter: { type: "eq", left: { type: "field", path: "deletedAt" }, right: { type: "literal", value: null } },
    };
    const filterInDep: ReadDependency = {
      kind: "scan",
      table: "tasks",
      filter: { type: "in", left: { type: "field", path: "deletedAt" }, values: [null, 0] },
    };

    expect(matchesReadDependency(clauseDep, omittedRow, "tasks")).toBe(true);
    expect(matchesReadDependency(clauseDep, deletedRow, "tasks")).toBe(false);
    expect(matchesReadDependency(whereDep, omittedRow, "tasks")).toBe(true);
    expect(matchesReadDependency(whereDep, deletedRow, "tasks")).toBe(false);
    expect(matchesReadDependency(filterEqDep, omittedRow, "tasks")).toBe(true);
    expect(matchesReadDependency(filterEqDep, deletedRow, "tasks")).toBe(false);
    expect(matchesReadDependency(filterInDep, omittedRow, "tasks")).toBe(true);
    expect(matchesReadDependency(filterInDep, deletedRow, "tasks")).toBe(false);

    // End-to-end EdgeReactivityRegistry insert (omitted optional col) and soft-delete transition
    const registry = new EdgeReactivityRegistry();
    const sub = registry.register({
      functionName: "tasks:active",
      mode: "row_list",
      dependencies: [whereDep],
    });

    const insertRes = registry.matchChanges(
      [{ table: "tasks", op: "insert", id: "t1", before: null, after: omittedRow }],
      1,
    );
    expect(insertRes.matchedSubscriptionIds).toEqual([sub.subscriptionId]);
    expect(insertRes.deltas[0]?.payload.ops).toEqual([
      { op: "upsert", table: "tasks", id: "t1", doc: omittedRow },
    ]);

    const softDeleteRes = registry.matchChanges(
      [{ table: "tasks", op: "update", id: "t1", before: omittedRow, after: deletedRow }],
      2,
    );
    expect(softDeleteRes.matchedSubscriptionIds).toEqual([sub.subscriptionId]);
    expect(softDeleteRes.deltas[0]?.payload.ops).toEqual([{ op: "remove", table: "tasks", id: "t1" }]);
  });
});
