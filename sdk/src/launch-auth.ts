import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, realpathSync, unlinkSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type { CliIo } from "./cli.js";
import { projectPath } from "./project.js";
import { durangoLaunchPass, durangoPreviewPass } from "./preview-pass.js";
import { systemVault, type Vault } from "./launch-vault.js";

export type Mode = "production" | "preview";
export type Intent = "launch" | "preview" | "link" | "login";
export const CONTROL = "https://andromedus.dev";
export const EDGE = "https://api.andromedus.dev";
export const SLUG = /^[a-z0-9][a-z0-9-]{1,47}$/;
export const ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export const ORIGIN = /^https:\/\/[a-z0-9][a-z0-9-]{0,62}\.durango\.run$/;
const TOKEN = /^and_cli_[a-zA-Z0-9_-]{43}$/;
const hash = (input: string) => createHash("sha256").update(input).digest("hex");
const account = hash("account");

export class LaunchError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly status?: number,
    readonly retryAfterSeconds?: number,
  ) {
    super(message);
  }
}
export function check(valid: unknown, code: string, message: string): asserts valid {
  if (!valid) throw new LaunchError(code, message);
}

export interface Session {
  ownerId: string;
  expiresAt: string;
  project: string;
  projectId: string;
  mode: Mode;
  url: string;
  hostedOrigin: string;
  handoffUrl?: string;
  publishableKey: string;
  secretKey: string;
  access: string;
  providers: string[];
  costs?: { plan: string; monthlyCents: number; monthlyEvents: number };
  previewExpiresAt: string | null;
  verification?: boolean;
}

export async function control(
  io: CliIo,
  action: "code-launch" | "delete-private-preview" | "preview-identity" | "attach-preview" | "verification" | "diagnostics" | "start" | "poll" | "logout" | "session" | "complete",
  body: object,
  token?: string,
) {
  try {
    const timeout = AbortSignal.timeout(30000);
    const response = await (io.fetch ?? fetch)(CONTROL + "/api/live/cli/" + action, {
      method: "POST",
      body: JSON.stringify(body),
      redirect: "error",
      signal: io.signal && AbortSignal.any ? AbortSignal.any([io.signal, timeout]) : timeout,
      headers: { "content-type": "application/json", ...(token ? { authorization: "Bearer " + token } : {}) },
    });
    if (response.status === 429) {
      // Never echo raw control-plane responses in agent logs.
      const rate = await response.json().catch(() => null);
      const seconds = Number(response.headers.get("Retry-After"));
      const retry = Number.isSafeInteger(seconds) && seconds > 0 && seconds <= 86400 ? seconds : undefined;
      const limit = Number.isSafeInteger(rate?.limit) && rate.limit > 0 && rate.limit <= 10000 ? rate.limit : undefined;
      const reason = rate?.code === "creation_rate"
        ? limit
          ? `Hourly limit of ${limit} project creations or claims${rate.includesDeleted === true ? ", including deleted projects," : ""} reached.`
          : "Hourly project creation or claim limit reached."
        : "Too many requests to Andromedus.";
      throw new LaunchError("RATE_LIMITED",
        reason + (retry ? ` Retry in ${retry} seconds.` : " Try again later."), response.status, retry);
    }
    if (action === "code-launch" && response.status >= 400 && response.status < 500)
      throw new LaunchError("LAUNCH_DENIED",
        `Project creation denied (${response.status}). Check hosting permissions and project limits before retrying.`,
        response.status);
    if (action === "delete-private-preview" && [401, 403, 404, 410].includes(response.status))
      throw new LaunchError("DELETE_DENIED", "Check the linked preview and its permissions. Use Kill preview at " + CONTROL + "/console/previews for older approvals.");
    if (action === "logout" && (response.ok || response.status === 401)) return {};
    if ([401, 403, 410].includes(response.status)) throw new LaunchError(
      "AUTH_REQUIRED",
      "Authorization expired or denied. Run andromedus logout and sign in or link again.",
      response.status,
    );
    check(
      response.ok,
      "CONTROL_ERROR",
      `Andromedus ${action} failed (${response.status}). Check the project and retry.`,
    );
    const data = (await response.json()) as Record<string, unknown>;
    check(data && typeof data === "object", "CONTROL_ERROR", "Invalid control response.");
    return data;
  } catch (error) {
    if (error instanceof LaunchError) throw error;
    throw new LaunchError("CONTROL_ERROR", "Cannot reach andromedus.dev. Check your connection and retry.");
  }
}

function linkPath(cwd: string, mode: Mode) {
  return projectPath(cwd, ".andromedus/launch-" + mode + ".json");
}
function slot(cwd: string, mode: Mode, projectId: string) {
  return hash(JSON.stringify([realpathSync(cwd), mode, projectId]));
}
interface Binding {
  project: string;
  projectId: string;
}
function binding(cwd: string, mode: Mode): Binding | undefined {
  const path = linkPath(cwd, mode);
  if (!existsSync(path)) return;
  const data = JSON.parse(readFileSync(path, "utf8"));
  check(
    typeof data?.project === "string" &&
      SLUG.test(data.project) &&
      typeof data.projectId === "string" &&
      ID.test(data.projectId),
    "INVALID_LINK",
    "Invalid local project link. Check the .andromedus directory.",
  );
  return data;
}
function hasLink(cwd: string, mode: Mode) {
  return existsSync(linkPath(cwd, mode));
}
export function isBound(io: CliIo, mode: Mode) {
  return io.env.ANDROMEDUS_DEPLOY_TOKEN !== undefined || hasLink(io.cwd, mode);
}

function credential(vault: Vault, key: string) {
  try {
    return vault.get(key);
  } catch {
    throw new LaunchError(
      "VAULT_ERROR",
      "Unlock your OS credential store or configure a project-scoped ANDROMEDUS_DEPLOY_TOKEN for CI.",
    );
  }
}
export async function scopedSession(io: CliIo, mode: Mode, vault: Vault = systemVault()) {
  const link = binding(io.cwd, mode);
  const token =
    io.env.ANDROMEDUS_DEPLOY_TOKEN ?? (link && credential(vault, slot(io.cwd, mode, link.projectId)));
  check(
    token && TOKEN.test(token),
    "UNLINKED",
    "No scoped grant. Run andromedus launch or andromedus link <project>.",
  );
  const data = (await control(io, "session", {}, token)) as unknown as Session;
  check(
    typeof data.ownerId === "string" &&
      !!data.ownerId &&
      Date.parse(data.expiresAt) > Date.now() &&
      data.mode === mode &&
      typeof data.project === "string" &&
      SLUG.test(data.project) &&
      typeof data.projectId === "string" &&
      ID.test(data.projectId) &&
      (!link || (link.project === data.project && link.projectId === data.projectId)) &&
      data.url === EDGE &&
      typeof data.hostedOrigin === "string" &&
      ORIGIN.test(data.hostedOrigin) &&
      /^and_pub_[0-9a-f]{32}$/.test(data.publishableKey) &&
      /^and_dp_[0-9a-f]{64}$/.test(data.secretKey) &&
      Array.isArray(data.providers) &&
      data.providers.every((p) => typeof p === "string" && /^[a-z]{2,32}$/.test(p)) &&
      ["private", "organization", "admin", "public", "custom"].includes(data.access) &&
      (mode !== "preview" ||
        (data.access === "private" && data.previewExpiresAt && Date.parse(data.previewExpiresAt) > Date.now())),
    "WRONG_TARGET",
    "Grant does not match this account, deployment type or project. Check the approved target.",
  );
  return { token, session: data };
}

// Scope the pass to this invocation. A new link and its subsequent
// dashboard registration should use the same identity.
const passes = new WeakMap<CliIo, { token?: string; until: number }>();
export function codePass(io: CliIo) {
  if (io.fetch) return;
  const cached = passes.get(io);
  if (cached && cached.until > Date.now()) return cached.token;
  const token = durangoPreviewPass();
  passes.set(io, { token, until: Date.now() + 90000 });
  return token;
}

export function previewCredential(io: CliIo, vault: Vault = systemVault()) {
  try {
    const token = vault.get(account);
    if (token && TOKEN.test(token)) return token;
  } catch { /* No accessible keyring. */ }
  return codePass(io);
}

// Only a rejected developer login can fall through to Code. Never retry
// project authorization failures, registration conflicts or network errors.
async function previewControl(io: CliIo, vault: Vault, action: "session" | "attach-preview", body: object) {
  const token = previewCredential(io, vault);
  check(token, "AUTH_REQUIRED", "Sign in to Durango Code or run andromedus login first.");
  if (TOKEN.test(token)) {
    try {
      return await control(io, action, body, token);
    } catch (error) {
      if (!(error instanceof LaunchError && error.status === 401 && codePass(io))) throw error;
    }
  }
  return control(io, action === "session" ? "preview-identity" : action, body, codePass(io));
}

export async function identity(io: CliIo, vault: Vault) {
  const user = await previewControl(io, vault, "session", {});
  check(!user.project && typeof user.ownerId === "string", "AUTH_REQUIRED", "Sign in again.");
  if (user.scope === "public-previews")
    return { ownerId: user.ownerId, scope: user.scope, source: "durango-code" };
  return { ownerId: user.ownerId, expiresAt: user.expiresAt };
}

function open(url: string) {
  const win = process.platform === "win32";
  const program = win
    ? process.env.SystemRoot + "\\System32\\rundll32.exe"
    : process.platform === "darwin"
      ? "/usr/bin/open"
      : "/usr/bin/xdg-open";
  const child = spawn(program, win ? ["url.dll,FileProtocolHandler", url] : [url], {
    detached: true,
    stdio: "ignore",
  });
  child.once("error", () => {}); // Remote/headless shells use the printed URL.
  child.unref();
}

const pendingPath = (cwd: string) => projectPath(cwd, ".andromedus/launch-pending.json");
const pendingKey = (cwd: string, id: string) => hash(JSON.stringify(["approval", realpathSync(cwd), id]));
interface Request {
  id: string;
  userCode: string;
  verificationUrl: string;
  expiresAt: string;
}
function validateRequest(data: Request) {
  check(
    typeof data.id === "string" &&
      ID.test(data.id) &&
      data.verificationUrl === CONTROL + "/launch/" + data.id &&
      /^[0-9A-F]{4}-[0-9A-F]{4}$/.test(data.userCode) &&
      Number.isFinite(Date.parse(data.expiresAt)),
    "INVALID_APPROVAL",
    "Invalid device approval. Retry sign in.",
  );
  return {
    id: data.id,
    verificationUrl: data.verificationUrl,
    userCode: data.userCode,
    expiresAt: data.expiresAt,
  };
}
function clearPending(io: CliIo, vault: Vault, request: Request) {
  vault.remove(pendingKey(io.cwd, request.id));
  unlinkSync(pendingPath(io.cwd));
}

export async function approve(
  io: CliIo,
  vault: Vault,
  intent: Intent,
  options: object,
  device: boolean,
  step: "request" | "status" | "wait",
  project?: string,
) {
  const mode = intent === "preview" ? "preview" : "production";
  const path = linkPath(io.cwd, mode);
  let verifier = randomBytes(32).toString("base64url");
  let request: Request;
  let savedPending = step === "status";
  if (intent !== "login") {
    check(
      !isBound(io, mode),
      "ALREADY_LINKED",
      "A grant already exists. Inspect it before deploying, or log out to change projects.",
    );
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  }
  const pending = pendingPath(io.cwd);
  if (step === "status") {
    check(existsSync(pending), "UNLINKED", "Request owner approval first.");
    request = validateRequest(JSON.parse(readFileSync(pending, "utf8")));
    verifier = credential(vault, pendingKey(io.cwd, request.id)) ?? "";
    check(
      /^[A-Za-z0-9_-]{43}$/.test(verifier),
      "VAULT_ERROR",
      "Cannot resume this approval. Unlock the OS credential store or log out.",
    );
  } else {
    if (intent !== "login" && existsSync(pending)) {
      const previous = validateRequest(JSON.parse(readFileSync(pending, "utf8")));
      check(
        Date.parse(previous.expiresAt) <= Date.now(),
        "APPROVAL_PENDING",
        "Use andromedus launch --status or log out to cancel pending approval.",
      );
      clearPending(io, vault, previous);
    }
    const previous = credential(vault, intent === "login" ? account : pendingKey(io.cwd, mode));
    if (intent === "login")
      check(!previous, "ALREADY_LINKED", "Run whoami or logout before changing accounts.");
    const challenge = createHash("sha256").update(verifier).digest("base64url");
    const started = await control(io, "start", { intent, ...options, challenge });
    request = validateRequest(started as unknown as Request);
    // Older control planes and signed-out machines keep the device flow.
    let pass = !io.fetch && intent === "launch" && started.codeLaunch === true && io.env.ANDROMEDUS_NO_DURANGO !== "1"
      ? durangoLaunchPass(request.id + "." + challenge) : undefined;
    let expectedOwnerId: string | undefined;
    if (pass) {
      const login = credential(vault, account);
      if (login) {
        // Never silently switch an explicitly signed-in Andromedus account.
        const session = await control(io, "session", {}, login).catch(() => null);
        if (session && typeof session.ownerId === "string" && !session.project) expectedOwnerId = session.ownerId;
        else pass = undefined;
      }
    }
    // Persist recovery information before the first operation that can create
    // a project, including when the server response might be lost.
    if (step === "request" || pass) {
      const key = pendingKey(io.cwd, request.id);
      vault.put(key, verifier);
      try {
        writeFileSync(pending, JSON.stringify(request), { flag: "wx", mode: 0o600 });
        savedPending = true;
      } catch (err) {
        vault.remove(key);
        throw err;
      }
    }
    if (pass) {
      const result = await control(io, "code-launch", {
        id: request.id, code: request.userCode, expectedOwnerId,
      }, pass).catch((error) => {
        if (error instanceof LaunchError && (error.code === "LAUNCH_DENIED" || error.code === "RATE_LIMITED")) {
          clearPending(io, vault, request);
          throw error;
        }
        throw new LaunchError("LAUNCH_UNCONFIRMED",
          "Check andromedus launch --status before retrying. Use logout --production to clear an unapproved request.");
      });
      if (result.status === "account-mismatch") {
        io.stderr("Durango Code and Andromedus accounts differ. Choose the owner in the browser.");
        pass = undefined;
      } else {
        check(result.status === "approved", "INVALID_APPROVAL", "Check andromedus launch --status.");
      }
    }
    if (!pass) {
      io.stderr("Open " + request.verificationUrl + " and enter the approval code " + request.userCode + ".");
      if (!device) open(request.verificationUrl);
      if (step === "request") return { status: "pending", ...request };
    }
  }
  while (Date.now() < Date.parse(request.expiresAt)) {
    io.signal?.throwIfAborted();
    const grant = await control(io, "poll", { id: request.id, verifier });
    if (grant.status === "pending") {
      if (step === "status") return { status: "pending", ...request };
      await delay(3000, undefined, { signal: io.signal });
      continue;
    }
    const token = grant.token;
    check(
      grant.status === "approved" && typeof token === "string" && TOKEN.test(token),
      "INVALID_GRANT",
      "Approval failed. Request access again.",
    );
    try {
      if (intent === "login") {
        check(!grant.project, "WRONG_TARGET", "Expected an account grant.");
        vault.put(account, token);
      } else {
        check(
          grant.mode === mode &&
            typeof grant.project === "string" &&
            SLUG.test(grant.project) &&
            typeof grant.projectId === "string" &&
            ID.test(grant.projectId) &&
            (!project || grant.project === project),
          "WRONG_TARGET",
          "The approved project or deployment type changed.",
        );
        const key = slot(io.cwd, mode, grant.projectId);
        writeFileSync(
          linkPath(io.cwd, mode),
          JSON.stringify({ project: grant.project, projectId: grant.projectId }),
          { flag: "wx", mode: 0o600 },
        );
        try {
          vault.put(key, token);
        } catch (error) {
          unlinkSync(path);
          throw error;
        }
      }
    } catch (error) {
      await control(io, "logout", {}, token).catch(() => {});
      if (error instanceof LaunchError) throw error;
      throw new LaunchError(
        "VAULT_ERROR",
        "Could not save your grant. Check the OS credential store and local project directory.",
      );
    }
    if (savedPending) clearPending(io, vault, request);
    return { status: "approved" };
  }
  if (savedPending) clearPending(io, vault, request);
  throw new LaunchError("EXPIRED", "Approval expired. Request a new one.");
}

export async function deletePrivatePreview(io: CliIo, vault: Vault) {
  const fallback = "Use Kill preview at " + CONTROL + "/console/previews.";
  check(io.env.ANDROMEDUS_DEPLOY_TOKEN === undefined, "INVALID_TARGET",
    "Unset ANDROMEDUS_DEPLOY_TOKEN to delete the private preview linked to this checkout.");
  const link = binding(io.cwd, "preview");
  check(link, "UNLINKED", "No private preview linked to this checkout. " + fallback);
  const { project, projectId } = link;
  const key = slot(io.cwd, "preview", projectId);
  const token = credential(vault, key);
  check(token && TOKEN.test(token), "UNLINKED", "Missing private preview grant. " + fallback);
  const result = await control(io, "delete-private-preview", { projectId, project }, token);
  check(result.deleted === true && result.projectId === projectId && result.project === project,
    "DELETE_UNCONFIRMED", "Deletion unconfirmed. Check the preview and retry. " + fallback);
  const deleted = { project, projectId, deleted: true };
  try {
    // A different preview may have been linked while waiting for the server.
    if (binding(io.cwd, "preview")?.projectId === projectId) unlinkSync(linkPath(io.cwd, "preview"));
    vault.remove(key);
  } catch {
    return { ...deleted, warning: "Preview deleted. Could not finish local link or credential cleanup." };
  }
  return deleted;
}

export async function logout(io: CliIo, vault: Vault, only?: Mode) {
  const revoke = async (key: string) => {
    const token = credential(vault, key);
    if (token && TOKEN.test(token)) await control(io, "logout", {}, token);
    if (token) vault.remove(key);
  };
  for (const mode of ["production", "preview"] as const) {
    if (only && mode !== only) continue;
    const link = binding(io.cwd, mode);
    if (!link) continue;
    await revoke(slot(io.cwd, mode, link.projectId));
    unlinkSync(linkPath(io.cwd, mode));
  }
  const pending = pendingPath(io.cwd);
  if (only !== "preview" && existsSync(pending))
    clearPending(io, vault, validateRequest(JSON.parse(readFileSync(pending, "utf8"))));
  if (!only) await revoke(account);
  return { status: "logged-out", ...(io.env.ANDROMEDUS_DEPLOY_TOKEN ? { ciToken: "unchanged" } : {}) };
}

// Keep the login credential on the official control origin, never the target
// in a checkout. Public previews still work without a login or keychain.
export async function attachPreview(io: CliIo, record: import("./cli.js").CloudSandboxRecord,
  branch: string, vault: Vault = systemVault()) {
  check(record.controlUrl === CONTROL && ID.test(record.project.id) &&
    /^(?:and|dl)_claim_[a-f0-9]{48}$/.test(record.claim.token),
    "INVALID_PREVIEW", "Only an Andromedus cloud preview can be attached.");
  const response = await previewControl(io, vault, "attach-preview", {
    projectId: record.project.id, claim: record.claim.token, branch,
  });
  check(response.attached === true, "CONTROL_ERROR", "Unable to attach this preview.");
  return CONTROL + "/console/previews";
}
