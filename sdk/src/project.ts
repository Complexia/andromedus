import { hostingEnabled } from "./launch-config.js";
import {
  existsSync,
  readFileSync,
  writeFileSync,
  mkdirSync,
  lstatSync,
} from "node:fs";
import {
  join,
  basename,
  dirname,
  resolve,
  relative,
  isAbsolute,
  sep,
} from "node:path";
import { createRequire } from "node:module";
import type { CliIo } from "./cli.js";
import { starterTest } from "./starter.js";
import { resolveFunctionsDir, scaffoldBackendProject } from "./codegen.js";

const adapters = {
  next: "Next.js",
  expo: "Expo",
  "@tanstack/react-start": "TanStack Start",
  "@sveltejs/kit": "SvelteKit",
  nuxt: "Nuxt",
  electron: "Electron",
  "react-native": "React Native",
  vite: "Vite",
  react: "React",
  vue: "Vue",
  svelte: "Svelte",
};
const databases = [
  "pg",
  "postgres",
  "@prisma/client",
  "drizzle-orm",
  "@supabase/supabase-js",
  "better-sqlite3",
  "mongoose",
];
const identities = [
  "@clerk/nextjs",
  "@clerk/clerk-react",
  "next-auth",
  "better-auth",
  "@auth/core",
  "@supabase/supabase-js",
  "firebase",
  "@auth0/auth0-react",
];

export function readManifest(file: string): Record<string, any> {
  if (!existsSync(file)) return {};
  try {
    const value = JSON.parse(readFileSync(file, "utf8"));
    if (value && typeof value === "object" && !Array.isArray(value))
      return value;
  } catch {}
  throw new Error("Invalid " + basename(file) + ". Expected a JSON object.");
}

export function detectProject(cwd: string) {
  const pkg = readManifest(join(cwd, "package.json"));
  const packages = { ...pkg.dependencies, ...pkg.devDependencies };
  const has = (key: string) => Object.hasOwn(packages, key);
  const frameworks = Object.entries(adapters)
    .filter(([key]) => has(key))
    .map(([, v]) => v);
  if (existsSync(join(cwd, "Package.swift"))) frameworks.push("Swift");
  if (existsSync(join(cwd, "pubspec.yaml"))) frameworks.push("Flutter");
  if (
    existsSync(join(cwd, "pyproject.toml")) ||
    existsSync(join(cwd, "requirements.txt"))
  )
    frameworks.push("Python");
  if (!frameworks.length && existsSync(join(cwd, "index.html")))
    frameworks.push("HTML");
  let root = cwd,
    manager: string | undefined,
    workspace = false;
  const locks = [
    ["pnpm-lock.yaml", "pnpm"],
    ["bun.lock", "bun"],
    ["bun.lockb", "bun"],
    ["yarn.lock", "yarn"],
    ["package-lock.json", "npm"],
  ] as const;
  for (;;) {
    const parent =
      root === cwd ? pkg : readManifest(join(root, "package.json"));
    if (
      root === cwd ||
      parent.workspaces ||
      existsSync(join(root, "pnpm-workspace.yaml"))
    ) {
      if (parent.workspaces || existsSync(join(root, "pnpm-workspace.yaml")))
        workspace = true;
      const declared = String(parent.packageManager ?? "").match(
        /^(pnpm|yarn|npm|bun)@/,
      )?.[1];
      manager ??=
        declared ?? locks.find(([name]) => existsSync(join(root, name)))?.[1];
    }
    if (dirname(root) === root || existsSync(join(root, ".git"))) break;
    root = dirname(root);
  }
  const config = readManifest(join(cwd, "andromedus.json"));
  const detected =
    config.functionsDir === undefined ? resolveFunctionsDir(cwd) : null;
  const functionsDir =
    config.functionsDir ?? (detected ? relative(cwd, detected) : "andromedus");
  if (typeof functionsDir !== "string") throw Error("Invalid functionsDir");
  const db = databases.filter(has),
    auth = identities.filter(has);
  const installed =
    existsSync(join(cwd, "node_modules/andromedus/package.json")) ||
    (() => {
      try {
        createRequire(join(cwd, "package.json")).resolve("andromedus");
        return true;
      } catch {
        return false;
      }
    })();
  const backendDir = projectPath(cwd, functionsDir);
  const backend =
    lstatSync(backendDir, { throwIfNoEntry: false })?.isDirectory() ?? false;
  const steps = [];
  if (workspace && pkg.workspaces)
    steps.push("Run in the application package before adding files.");
  if (db.length)
    steps.push(
      "Keep the existing database. Review https://andromedus.dev/docs/postgres before adding subscriptions.",
    );
  if (auth.length)
    steps.push(
      "Keep the existing identity provider. Pass verified tokens to the client.",
    );
  if (!installed)
    steps.push(
      (manager === "npm" ? "npm install" : (manager ?? "bun") + " add") +
        " andromedus",
    );
  if (!backend && !db.length) steps.push("andromedus add database");
  if (backend) steps.push("andromedus doctor --local");
  return {
    frameworks,
    versions: Object.fromEntries(
      Object.keys(adapters)
        .filter(has)
        .map((k) => [k, packages[k]]),
    ),
    manager: manager ?? null,
    workspace,
    typescript: has("typescript") || existsSync(join(cwd, "tsconfig.json")),
    scripts: Object.keys(pkg.scripts ?? {}),
    db,
    auth,
    installed,
    backend,
    functionsDir,
    access: config.access ?? null,
    authMode: typeof config.auth === "object" && config.auth ? "managed" : config.auth ?? null,
    steps,
  };
}

export function projectPath(cwd: string, name: string) {
  const path = resolve(cwd, name);
  const rel = relative(cwd, path);
  if (!rel || rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel))
    throw Error("Choose a directory inside this project.");
  let current = cwd;
  for (const part of rel.split(sep)) {
    current = join(current, part);
    if (lstatSync(current, { throwIfNoEntry: false })?.isSymbolicLink())
      throw Error("Refusing to follow linked project paths.");
  }
  return path;
}

function clientSource(project: ReturnType<typeof detectProject>) {
  const native =
    project.frameworks.includes("Expo") ||
    project.frameworks.includes("React Native");
  const next = project.frameworks.includes("Next.js");
  const vite =
    project.frameworks.includes("Vite") ||
    project.frameworks.includes("TanStack Start") ||
    project.frameworks.includes("SvelteKit");
  const env = next
    ? "process.env.NEXT_PUBLIC_"
    : native
      ? "process.env.EXPO_PUBLIC_"
      : vite
        ? "import.meta.env.VITE_"
        : null;
  const factory = native ? "createReactNativeLiveClient" : "createLiveClient";
  return `${next ? '"use client";\n' : ""}import { ${factory} } from "andromedus${native ? "/react-native" : ""}";

// Supply getToken for a verified session. Never send a server key to a device.
export function connect(${env ? "options = {}" : "options"}) {
  return ${factory}({
${
  env
    ? `    url: ${env}ANDROMEDUS_URL,
    project: ${env}ANDROMEDUS_PROJECT,
    publishableKey: ${env}ANDROMEDUS_PUBLISHABLE_KEY,
`
    : ""
}    ...options,
  });
}
`;
}

const authSource = `"use client";
import { createElement } from "react";
import { SignIn, UserButton, useUser } from "andromedus/react";

// Mount inside AndromedusProvider with auth="managed". Enforce access on the server.
export function Account() {
  const { user, isLoading } = useUser();
  if (isLoading) return null;
  return createElement(user ? UserButton : SignIn);
}
`;
const storageSource = `import { action } from "./_generated/server";
import { requireAccess } from "andromedus/access";
import { v } from "andromedus/values";

// Return a short-lived link to the creator. Never log a signed URL.
export const exportText = action({
  args: { text: v.string() },
  handler: async (ctx, { text }) => {
    requireAccess(ctx, "private");
    const bytes = new TextEncoder().encode(text);
    if (bytes.length > 65536) throw Error("Text export exceeds 64 KiB");
    const file = await ctx.storage.store(bytes, { contentType:"text/plain", access:"signed" });
    return ctx.storage.getUrl(file.storageId, {expiresInSeconds:300});
  }
});
`;

export function integrate(
  io: CliIo,
  feature: string | undefined,
  flags: Record<string, string | boolean>,
) {
  const project = detectProject(io.cwd);
  const files: string[] = [];
  const steps = [...project.steps];
  if (feature) {
    if (!["auth", "database", "realtime", "storage"].includes(feature))
      throw Error("Choose auth, database, realtime or storage.");
    if (!existsSync(join(io.cwd, "package.json")))
      throw Error(
        "Run add in a JavaScript application package. Use init --detect to inspect other clients.",
      );
    const dir = projectPath(io.cwd, project.functionsDir);
    if (feature === "database") {
      const testFile = projectPath(io.cwd, "tests/andromedus.test.mjs");
      if (
        existsSync(dir) ||
        existsSync(testFile) ||
        lstatSync(join(io.cwd, "andromedus.json"), { throwIfNoEntry: false })
      )
        throw Error(
          "Preserving the existing backend. Add tables to its schema directly.",
        );
      files.push(
        "tests/andromedus.test.mjs",
        "andromedus.json",
        "andromedus/schema.ts",
        "andromedus/tasks.ts",
        "andromedus/_generated/",
      );
      if (!flags["dry-run"]) {
        mkdirSync(dirname(testFile), { recursive: true });
        writeFileSync(testFile, starterTest("private"), { flag: "wx" });
        scaffoldBackendProject(io.cwd, { access: "private" });
        writeFileSync(
          join(io.cwd, "andromedus.json"),
          '{"auth":"managed","access":"private"}\n',
          { flag: "wx" },
        );
      }
      steps.splice(
        0,
        steps.length,
        ...project.steps.filter((x) => !x.startsWith("andromedus add")),
        "Run andromedus dev. Provide an authenticated session for private functions.",
      );
    } else {
      if (
        feature === "auth" &&
        (project.frameworks.includes("React Native") ||
          project.frameworks.includes("Expo") ||
          !project.frameworks.some((x) =>
            ["React", "Next.js", "TanStack Start"].includes(x),
          ))
      )
        throw Error(
          "The account component requires React. Use your existing identity provider or andromedus/react in a React project.",
        );
      if (
        feature === "storage" &&
        (!project.backend || !existsSync(join(dir, "schema.ts")))
      )
        throw Error("Set up a backend before adding storage.");
      const file =
        feature === "storage"
          ? join(dir, "exports.ts")
          : join(io.cwd, "andromedus-" + feature + ".mjs");
      if (lstatSync(file, { throwIfNoEntry: false }))
        throw Error("Preserving existing " + relative(io.cwd, file));
      const source =
        feature === "storage"
          ? storageSource
          : feature === "auth"
            ? authSource
            : clientSource(project);
      files.push(relative(io.cwd, file));
      if (!flags["dry-run"]) writeFileSync(file, source, { flag: "wx" });
      steps.push(
        feature === "storage"
          ? "Run andromedus codegen, then invoke exports:exportText from an authenticated client."
          : feature === "auth"
            ? "Mount Account under AndromedusProvider with managed auth. Keep server-side ownership checks."
            : "Import connect from ./andromedus-realtime.mjs and pass your public connection settings and getToken.",
      );
    }
  }
  const result = {
    ok: true,
    project,
    files,
    steps,
    dryRun: !!flags["dry-run"],
  };
  io.stdout(
    flags.json
      ? JSON.stringify(result)
      : [
          project.frameworks.join(", ") || "No framework detected",
          ...files.map((f) => (flags["dry-run"] ? "Would add " : "Added ") + f),
          ...steps,
        ].join("\n"),
  );
  return 0;
}

// Only fixed labels and commands leave this path. No .env, claim records,
// application code, test processes or network requests are needed.
export function handoff(io: CliIo, json: boolean) {
  const project = detectProject(io.cwd);
  const mode =
    ["private", "organization", "admin", "public"].find(
      (x) => x === project.access,
    ) ?? "custom";
  const full = hostingEnabled(readManifest(join(io.cwd, "andromedus.json")));
  const steps = [
    "Install the project dependencies using the repository lockfile.",
    full
      ? "Run andromedus start --json and open the reported frontend URL."
      : "Run andromedus dev and start your own frontend separately.",
    "Run andromedus verify. Check that a second identity cannot access protected records.",
    "Review server permissions, credentials, origins, quotas and backups with andromedus production-check.",
    ...(mode === "public"
      ? ["Anyone with access may edit this demo. Use synthetic data only."]
      : [
          "Use synthetic local identities only on loopback. Hosted private data needs a verified session.",
          ...(["organization", "admin"].includes(mode)
            ? ["Configure trusted server memberships and test missing grants."]
            : []),
        ]),
    ...(full ? [
      "Run andromedus launch --plan. On approval, use andromedus launch and ask the owner to enter the displayed code in the browser.",
      "Check andromedus verify --production, then test sign-in and account isolation. Use andromedus deploy for approved updates.",
      "Launch leaves local data and secrets on this computer. Plan any required migration separately.",
    ] : []),
    "For an existing public preview, the owner opens the private claim link and signs in. Never include the link or keys in this report.",
    "After claim, issue a fresh server key and check the project before an explicitly approved deploy.",
    "Inspect both releases and test the hosted app before retiring local data.",
  ];
  const report = {
    ok: project.backend,
    access: mode,
    localAccountRequired: false,
    steps,
  };
  io.stdout(
    json
      ? JSON.stringify(report)
      : [
          "Andromedus handoff · " + mode,
          ...steps.map((step, i) => i + 1 + ". " + step),
        ].join("\n"),
  );
  return project.backend ? 0 : 1;
}
