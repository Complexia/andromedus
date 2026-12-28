import { team } from "./templates-team.js";
import { ai } from "./templates-ai.js";
import { readFileSync, writeFileSync, appendFileSync } from "node:fs";
import { join } from "node:path";
import { runCodegen } from "./codegen.js";
import type { AccessMode } from "./access.js";

export type Template = {
  id: string;
  title: string;
  access: Exclude<AccessMode, "public">;
  description: string;
  schema: string;
  backend: string;
  board: string;
  test: string;
  stylesheet?: string;
  instructions?: string[];
  extraFiles?: Record<string, string>;
};

import { work } from "./templates-work.js";
import { personal } from "./templates-personal.js";
const library: Template[] = [ai, ...work, ...personal, ...team];
export const templates = library.map(({ id, title, access, description }) => ({
  id,
  title,
  access,
  description,
}));

export function templateFor(id: unknown) {
  if (id === undefined) return;
  const found = library.find((t) => t.id === id);
  if (!found)
    throw Error(
      "Unknown template. Run andromedus templates for available names.",
    );
  return found;
}

export function addTemplate(cwd: string, template: Template) {
  const dir = join(cwd, "andromedus");
  const schema = join(dir, "schema.ts");
  const base = readFileSync(schema, "utf8");
  const marker = "export default defineSchema({";
  if (!base.includes(marker)) throw Error("Unexpected starter schema.");
  writeFileSync(
    schema,
    base.replace(marker, () => marker + "\n" + template.schema + "\n"),
  );
  writeFileSync(join(dir, "workspace.ts"), template.backend, { flag: "wx" });
  writeFileSync(join(cwd, "tests", "workspace.test.mjs"), template.test, {
    flag: "wx",
  });
  for (const [file, content] of Object.entries(template.extraFiles ?? {}))
    writeFileSync(join(cwd, file), content, { flag: "wx" });
  appendFileSync(
    join(cwd, "AGENTS.md"),
    "\n## " +
      template.title +
      "\n\n" +
      template.description +
      "\nEdit andromedus/workspace.ts and tests/workspace.test.mjs. Run andromedus verify before sharing.\n",
  );
  runCodegen(dir);
}
