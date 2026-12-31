import { basename } from "node:path";
import type { CliIo } from "./cli.js";
import { LIVE_LOCATION_HINTS, type LiveLocationHint } from "./sandbox.js";
import { projectPath, readManifest } from "./project.js";
import { managedProviders, hostingEnabled } from "./launch-config.js";
import { systemVault, type Vault } from "./launch-vault.js";
import {
  approve,
  check,
  control,
  deletePrivatePreview,
  isBound,
  identity,
  logout,
  scopedSession,
  ID,
  LaunchError,
  SLUG,
  type Mode,
  type Session,
} from "./launch-auth.js";
import { safeSession, verifyRemote, type LocalContract } from "./launch-verify.js";

type Flags = Record<string, string | boolean>;
type Action = (flags: Flags, io: CliIo) => Promise<number>;
export interface Actions {
  preflight: Action;
  deploy: Action;
  rollback: Action;
}

export function handlesLaunch(cmd: string, flags: Flags, io: CliIo) {
  if (["launch", "login", "logout", "whoami", "link", "releases", "costs", "rollback"].includes(cmd))
    return true;
  if (
    flags.production ||
    flags.private ||
    flags.device ||
    flags["approval-only"] ||
    flags["ttl-hours"] !== undefined
  )
    return true;
  return (
    cmd === "deploy" &&
    !["preview", "claimed", "environment", "url", "project", "secret-key", "publishable-key", "secret"].some(
      (k) => flags[k] !== undefined,
    ) &&
    isBound(io, "production")
  );
}

function plan(cwd: string, mode: Mode) {
  const cfg = readManifest(projectPath(cwd, "andromedus.json"));
  check(hostingEnabled(cfg), "HOSTING_REQUIRED", "Enable hosting.enabled or deployApp in andromedus.json.");
  const access = cfg.access;
  check(
    ["private", "organization", "admin", "public"].includes(access),
    "ACCESS_REQUIRED",
    "Declare access in andromedus.json and enforce it in every handler.",
  );
  check(
    mode !== "preview" || access === "private",
    "PRIVATE_REQUIRED",
    "Private previews require private access and managed authentication.",
  );
  check(
    access !== "public" || cfg.auth === "guest",
    "AUTH_CONFIG",
    "Use guest authentication for a public demo.",
  );
  let providers: string[];
  try {
    providers = access === "public" && cfg.auth === "guest" ? ["guest"] : managedProviders(cfg.auth);
  } catch {
    throw new LaunchError(
      "AUTH_CONFIG",
      "Set managed authentication and disable guest sessions for protected apps.",
    );
  }
  return { access, providers, mode, hosting: true, uploadsLocalData: false, uploadsLocalSecrets: false };
}

function target(session: Session): Flags {
  return {
    url: session.url,
    project: session.project,
    "secret-key": session.secretKey,
    "publishable-key": session.publishableKey,
    app: true,
    unified: true,
    "no-env": true,
    json: true,
  };
}

function output(io: CliIo, json: boolean, data: Record<string, unknown>) {
  const result = { ok: true, ...data };
  io.stdout(
    json
      ? JSON.stringify(result)
      : Object.entries(result)
          .filter(([, v]) => v !== null && v !== undefined)
          .map(([k, v]) => k + "  " + (typeof v === "object" ? JSON.stringify(v) : v))
          .join("\n"),
  );
  return result.ok ? 0 : 1;
}

// Keep the scoped token out of build/test environments and never forward raw
// plugin output, remote errors, keys or local manifests to agents.
async function invoke(io: CliIo, fn: Action, flags: Flags, phase: "preflight" | "deploy" | "rollback") {
  const old = process.env.ANDROMEDUS_DEPLOY_TOKEN;
  delete process.env.ANDROMEDUS_DEPLOY_TOKEN;
  try {
    let raw = "";
    const code = await fn(flags, {
      ...io,
      env: {},
      stderr: () => {},
      stdout: (value) => {
        raw = value;
      },
    });
    if (code !== 0) throw Error();
    const result = JSON.parse(raw);
    if (!result.ok) throw Error();
    return result;
  } catch {
    throw phase === "preflight"
      ? new LaunchError(
          "PREFLIGHT_FAILED",
          "Run andromedus production-check and fix failing checks before launch.",
        )
      : new LaunchError(
          "RELEASE_UNCONFIRMED",
          "Release unconfirmed. Check andromedus releases and verify the active deployment before retrying.",
        );
  } finally {
    if (old !== undefined) process.env.ANDROMEDUS_DEPLOY_TOKEN = old;
  }
}

export async function runLaunch(
  cmd: string,
  args: string[],
  flags: Flags,
  io: CliIo,
  actions: Actions,
  vault: Vault = systemVault(),
): Promise<number> {
  const show = (data: Record<string, unknown>) => output(io, !!flags.json, data);
  const mode = flags.private ? "preview" : "production";
  const only = (...keys: string[]) =>
    check(
      Object.keys(flags).every((k) => k === "json" || keys.includes(k)),
      "INVALID_ARGUMENT",
      "Unexpected option for this launch command. Use andromedus help.",
    );
  try {
    if (cmd === "preview" && flags.private === true && args[0] === "delete") {
      only("private");
      check(args.length === 1, "INVALID_ARGUMENT", "Usage: andromedus preview delete --private [--json]");
      return show(await deletePrivatePreview(io, vault));
    }
    check(
      !(flags.private && flags.production) && (!args.length || (cmd === "link" && args.length === 1)),
      "INVALID_ARGUMENT",
      "Choose one target. Only link accepts a project slug.",
    );
    const names = ["private", "production"];
    const device = flags.device === true;
    if (cmd === "logout") {
      only(...names);
      return show(await logout(io, vault, flags.private || flags.production ? mode : undefined));
    }
    if (cmd === "login") {
      only("device");
      await approve(io, vault, "login", {}, device, "wait");
      return show(await identity(io, vault));
    }
    if (cmd === "link") {
      only("device");
      const project = args[0];
      check(project && SLUG.test(project), "INVALID_PROJECT", "Use andromedus link <project-slug>.");
      await approve(io, vault, "link", { project }, device, "wait", project);
    } else if (cmd === "whoami") {
      only(...names);
      if (!flags.private && !flags.production && !isBound(io, mode)) return show(await identity(io, vault));
    } else if (cmd === "costs" || cmd === "releases") only(...names);
    else if (["inspect", "doctor", "verify"].includes(cmd)) {
      only(...names, ...(cmd === "verify" ? ["deep", "device"] : []));
      check((flags.deep === undefined || flags.deep === true) && (flags.device === undefined || (flags.device === true && flags.deep === true)),
        "INVALID_ARGUMENT", "Use verify --production|--private --deep [--device].");
      check(flags.private || flags.production, "INVALID_TARGET", "Choose --production or --private.");
    } else if (cmd === "rollback") {
      only(...names, "confirm");
      check(
        typeof flags.confirm === "string" && ID.test(flags.confirm),
        "INVALID_CONFIRMATION",
        "Pass --confirm <active backend release UUID> from andromedus releases.",
      );
    } else if (cmd === "launch") {
      only("plan", "device", "approval-only", "status", "name", "auth", "region");
      check(
        [flags.plan, flags.status, flags["approval-only"]].filter(Boolean).length <= 1,
        "INVALID_ARGUMENT",
        "Choose one launch operation.",
      );
    } else if (cmd === "preview" && flags.private) only("private", "device", "ttl-hours", "name", "auth", "region");
    else if (cmd === "deploy") only(...names, "app");
    else throw new LaunchError("INVALID_ARGUMENT", "Unsupported launch command. Use andromedus help.");

    const deploy =
      cmd === "deploy" ||
      cmd === "preview" ||
      (cmd === "launch" && !flags.status && !flags.plan && !flags["approval-only"]);
    let expected: LocalContract | undefined;
    const config = deploy || (cmd === "launch" && !flags.status) ? plan(io.cwd, mode) : undefined;
    if (flags.auth !== undefined) {
      check(
        config && config.access !== "public" && (flags.auth === "google" || flags.auth === "durango" || flags.auth === "email"),
        "INVALID_ARGUMENT",
        "Use --auth google or --auth durango to add a provider to email sign-in.",
      );
      if (flags.auth === "google" || flags.auth === "durango") config.providers = [...new Set([...config.providers, flags.auth])];
      else
        check(
          config.providers.every(provider => provider === "email"),
          "AUTH_CONFIG",
          "Remove social providers from andromedus.json before requesting email only.",
        );
    }
    const named = flags.name;
    check(
      named === undefined || (typeof named === "string" && /^[A-Za-z0-9][A-Za-z0-9 ._-]{0,62}$/.test(named)),
      "INVALID_NAME",
      "Choose a short project name starting with a letter or digit.",
    );
    const rawRegion = flags.region;
    let region: LiveLocationHint | undefined;
    if (rawRegion !== undefined) {
      const normalized = typeof rawRegion === "string" ? rawRegion.trim().toLowerCase() : "";
      check(
        (LIVE_LOCATION_HINTS as readonly string[]).includes(normalized),
        "INVALID_REGION",
        `Choose a region hint from: ${LIVE_LOCATION_HINTS.join(", ")}.`,
      );
      region = normalized as LiveLocationHint;
    }
    const ttl =
      typeof flags["ttl-hours"] === "string"
        ? Number(flags["ttl-hours"])
        : flags["ttl-hours"] === undefined
          ? 24
          : NaN;
    check(
      Number.isInteger(ttl) && ttl >= 1 && ttl <= 168,
      "INVALID_TTL",
      "Choose a preview lifetime of 1 to 168 hours.",
    );
    if (flags.plan) return show({ ...config, ...(region ? { region } : {}), linked: isBound(io, mode), approvalRequired: !isBound(io, mode) });
    if (cmd === "preview" && isBound(io, mode))
      check(
        !flags["ttl-hours"] && !named && !flags.auth && !region,
        "ALREADY_LINKED",
        "Update the existing link with andromedus preview --private without creation options. Its expiry stays the same.",
      );
    if (cmd === "launch" && flags.status) only("status");
    if (cmd === "launch" && !flags.status)
      check(
        !isBound(io, mode),
        "ALREADY_LINKED",
        "Inspect the existing grant and run andromedus deploy to update the linked project.",
      );
    if (cmd === "deploy")
      check(isBound(io, mode), "UNLINKED", "Use andromedus launch or link the existing project first.");
    if (deploy)
      expected = await invoke(
        io,
        actions.preflight,
        { json: true, public: config!.access === "public" },
        "preflight",
      );
    if (cmd === "launch" || (cmd === "preview" && !isBound(io, mode))) {
      if (!flags.status || !isBound(io, mode)) {
        const request = await approve(
          io,
          vault,
          cmd === "preview" ? "preview" : "launch",
          {
            name:
              named ??
              (basename(io.cwd)
                .replace(/[^a-zA-Z0-9 ._-]/g, "")
                .replace(/^[^a-zA-Z0-9]+/, "")
                .slice(0, 63) ||
                "My app"),
            access: config?.access,
            providers: config?.providers,
            ...(region ? { region } : {}),
            ...(mode === "preview" ? { ttlHours: ttl } : {}),
          },
          device,
          flags.status ? "status" : flags["approval-only"] ? "request" : "wait",
        );
        if (request.status === "pending") return show(request);
      }
    }
    const { session, token } = await scopedSession(io, mode, vault);
    if (cmd === "whoami" || cmd === "link" || cmd === "costs" || flags.status || flags["approval-only"])
      return show({ status: "approved", ...safeSession(session) });

    let active: { release?: string; backendRelease?: string } | undefined;
    let completion: "confirmed" | "unconfirmed" | undefined;
    if (deploy) {
      check(
        (session.access === config!.access || (session.access === "custom" && mode === "production")) &&
          config!.providers.every((p) => session.providers.includes(p)) &&
          (config!.access === "public" || !session.providers.includes("guest")),
        "ACCESS_MISMATCH",
        "The approved target and local access or authentication settings disagree. Review them before deploying.",
      );
      active = await invoke(io, actions.deploy, target(session), "deploy");
      completion = await control(io, "complete", {}, token).then(
        () => "confirmed" as const,
        () => "unconfirmed" as const,
      );
    } else if (cmd === "rollback") {
      const reverted = await invoke(
        io,
        actions.rollback,
        { ...target(session), confirm: flags.confirm! },
        "rollback",
      );
      active = reverted.site;
    }
    try {
      const report = await verifyRemote(io, session, !["inspect", "releases"].includes(cmd), expected, active);
      if (cmd === "verify" && flags.deep) {
        const config = plan(io.cwd, "preview");
        check(config.providers.includes("email"), "AUTH_CONFIG", "Managed email sign-in required.");
        const { deepVerify } = await import("./launch-deep.js");
        const deep = await deepVerify(io, session, report, device, async (preview) => {
          await invoke(io, actions.preflight, { json: true, public: false }, "preflight");
          return invoke(io, actions.deploy, target(preview), "deploy");
        });
        return show({ ...report, ok: report.ok && deep.ok, deep });
      }
      return show({
        ...report,
        completion,
        ...(active ? { activated: true } : {}),
        ...(cmd === "releases" || cmd === "inspect" ? { ok: true } : {}),
        ...(completion === "unconfirmed"
          ? { ok: false, next: "Owner notification unconfirmed. Check the handoff page before retrying." }
          : {}),
      });
    } catch {
      return show({
        ...safeSession(session),
        ok: false,
        completion,
        activated: !!active,
        code: "VERIFICATION_FAILED",
        next: "Inspect the hosted release and retry verification before deploying again.",
      });
    }
  } catch (err) {
    const issue =
      err instanceof LaunchError
        ? err
        : new LaunchError("LAUNCH_FAILED", "Check the local project, OS credential store and approval status.");
    return show({ ok: false, code: issue.code, message: issue.message, retryAfterSeconds: issue.retryAfterSeconds });
  }
}
