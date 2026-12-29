import { tmpdir } from "node:os";
import { test, expect } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { exercisePrivateTasks } from "./launch-deep.js";
import { testApp } from "./test.js";
import { scaffoldBackendProject } from "./codegen.js";

for (const access of ["private", "public"] as const)
  test(
    "deep verification distinguishes a " +
      access +
      " board using three independent clients",
    async () => {
      const cwd = mkdtempSync(join(tmpdir(), "andromedus-deep-test-"));
      try {
        scaffoldBackendProject(cwd, { access });
        const app = await testApp({ cwd });
        try {
          const checks: Record<string, boolean> = {};
          const a = await app.asUser("alice"),
            b = await app.asUser("bob"),
            watch = await app.asUser("alice");
          const result = exercisePrivateTasks(
            a.client,
            b.client,
            watch.client,
            checks,
          );
          if (access === "public") {
            await expect(result).rejects.toThrow();
            expect(checks.accountIsolation).toBeUndefined();
          } else {
            await result;
            expect(checks).toMatchObject({
              accountIsolation: true,
              realtimeUpdates: true,
            });
          }
          expect(checks.rowCleanup).toBe(true);
        } finally {
          await app.close();
        }
      } finally {
        rmSync(cwd, { recursive: true, force: true });
      }
    },
    20000,
  );
