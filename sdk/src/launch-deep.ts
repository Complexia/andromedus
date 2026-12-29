import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type { CliIo } from "./cli.js";
import { AndromedusClient } from "./client.js";
import { makeFunctionReference } from "./functions.js";
import { callEdge, projectFetch } from "./hosting.js";
import {
  approve,
  control,
  logout,
  scopedSession,
  type Session,
} from "./launch-auth.js";
import { verifyRemote } from "./launch-verify.js";
import type { Vault } from "./launch-vault.js";

type Report = Awaited<ReturnType<typeof verifyRemote>>;
type Checks = Record<string, boolean>;
interface Digest {
  bundleDigest?: string;
  release?: string;
  handlers: { path: string; kind: string; visibility: string }[];
}

function digest(io: CliIo, s: Session) {
  return callEdge<Digest>(
    projectFetch(io.fetch ?? fetch),
    s.url + "/v1/projects/" + s.project,
    s.secretKey,
    "/fn/release?digest=1",
  );
}

function requireResult(ok: unknown): asserts ok {
  if (!ok) throw Error("Verification failed.");
}

const list = makeFunctionReference<
  "query",
  { roomId: string },
  { _id: string; done: boolean }[]
>("tasks:list");
const create = makeFunctionReference<
  "mutation",
  { roomId: string; title: string },
  string
>("tasks:create");
const toggle = makeFunctionReference<"mutation", { id: string }>(
  "tasks:toggle",
);
const remove = makeFunctionReference<"mutation", { id: string }>(
  "tasks:remove",
);

// Use a separate observer so optimistic local state can never satisfy this test.
export async function exercisePrivateTasks(
  alice: AndromedusClient,
  bob: AndromedusClient,
  observer: AndromedusClient,
  checks: Checks,
  renew?: () => Promise<void>,
) {
  const room = { roomId: randomUUID() };
  const id = await alice.mutation(create, {
    ...room,
    title: "Test " + randomUUID(),
  });
  requireResult(typeof id === "string" && id.length);
  try {
    const own = await alice.query(list, room);
    requireResult(
      own.length === 1 && own[0]?._id === id && own[0]?.done === false,
    );
    requireResult((await bob.query(list, room)).length === 0);
    for (const action of [toggle, remove]) {
      let denied = false;
      try {
        await bob.mutation(action, { id });
      } catch (error) {
        denied = (error as { code?: string })?.code === "forbidden";
      }
      requireResult(denied);
    }
    requireResult((await alice.query(list, room))[0]?.done === false);
    checks.accountIsolation = true;
    let seen = -1;
    let failed = false;
    const stop = observer.watchQuery(
      list,
      room,
      (rows) => {
        if (!Array.isArray(rows)) {
          failed = true;
          return;
        }
        const row = rows.find((item) => item?._id === id);
        if (row) seen = Number(row.done);
      },
      () => {
        failed = true;
      },
    );
    const wait = async (value: number) => {
      const until = Date.now() + 12_000;
      while (!failed && seen !== value && Date.now() < until) await delay(40);
      requireResult(!failed && seen === value);
    };
    try {
      await wait(0);
      if (renew) await renew();
      await alice.mutation(toggle, { id });
      await wait(1);
      checks.realtimeUpdates = true;
    } finally {
      stop();
    }
  } finally {
    await alice.mutation(remove, { id });
    checks.rowCleanup = (await alice.query(list, room)).length === 0;
  }
}

async function runMembers(
  io: CliIo,
  s: Session,
  token: string,
  checks: Checks,
) {
  const fixtures = await control(io, "verification", {}, token);
  requireResult(
    fixtures.projectId === s.projectId &&
      Array.isArray(fixtures.members) &&
      fixtures.members.length === 2,
  );
  checks.privateStorage = fixtures.storage === true;
  const auth = async (action: string, cookie?: string, body: object = {}) => {
    const response = await (io.fetch ?? fetch)(
      s.hostedOrigin + "/__andromedus/auth/" + s.project + "/" + action,
      {
        method: "POST",
        redirect: "error",
        signal: AbortSignal.timeout(15000),
        headers: {
          origin: s.hostedOrigin,
          "content-type": "application/json",
          "x-andromedus-publishable-key": s.publishableKey,
          ...(cookie && { cookie }),
        },
        body: JSON.stringify(body),
      },
    );
    requireResult(response.ok);
    const data = (await response.json()) as {
      session: null | {
        token: string;
        user: { id: string; email: string; isAnonymous: boolean };
      };
    };
    return {
      session: data.session,
      cookie: response.headers.get("set-cookie")?.split(";")[0],
    };
  };
  const clients: AndromedusClient[] = [];
  const cookies: string[] = [];
  const ids = new Set<string>();
  let initialToken: string | undefined;
  let observerId: string | undefined;
  try {
    for (const { email, otp } of fixtures.members) {
      requireResult(
        typeof email === "string" &&
          email.endsWith("@probe.example") &&
          /^\d{6}$/.test(otp),
      );
      const signed = await auth("verify-code", undefined, {
        purpose: "signup",
        email,
        otp,
      });
      requireResult(
        signed.cookie && signed.cookie.startsWith("__Host-amd_session_"),
      );
      cookies.push(signed.cookie);
      requireResult(
        signed.session?.user.email === email &&
          !signed.session.user.isAnonymous,
      );
      const refreshed = await auth("session", signed.cookie);
      requireResult(
        refreshed.session?.token &&
          refreshed.session.user.id === signed.session.user.id,
      );
      ids.add(refreshed.session.user.id);
      if (!initialToken) {
        initialToken = refreshed.session.token;
        observerId = refreshed.session.user.id;
      }
      const client = () =>
        new AndromedusClient({
          url: s.url,
          project: s.project,
          publishableKey: s.publishableKey,
          token: refreshed.session!.token,
          rpcTimeoutMs: 10000,
          transport: "http",
          fetch: projectFetch(io.fetch ?? fetch),
        });
      clients.push(client());
      if (clients.length === 1) clients.push(client());
    }
    requireResult(ids.size === 2);
    checks.managedSignIn = true;
    const observer = clients[1]!;
    await exercisePrivateTasks(
      clients[0]!,
      clients[2]!,
      observer,
      checks,
      async () => {
        // JWT issue times have second granularity. Require a genuinely new token
        // and an in-band acknowledgement before checking the next pushed update.
        await delay(1100);
        const fresh = (await auth("session", cookies[0])).session;
        requireResult(
          fresh?.token &&
            fresh.token !== initialToken &&
            fresh.user.id === observerId,
        );
        const state = await observer.setToken(fresh.token);
        requireResult(state.authenticated && state.user?.id === observerId);
        checks.realtimeRenewal = true;
      },
    );
  } finally {
    for (const client of clients) client.dispose();
    const results = await Promise.allSettled(
      cookies.map(async (cookie) => {
        requireResult((await auth("sign-out", cookie)).session === null);
        requireResult((await auth("session", cookie)).session === null);
      }),
    );
    checks.signOut =
      results.length === 2 && results.every((r) => r.status === "fulfilled");
  }
}

// Never accept credentials for production app users. The source grant only
// inspects the live release. A fresh owner-approved preview has its own grant,
// auth policy, server, users and data. Close that grant even on partial failure.
export async function deepVerify(
  io: CliIo,
  source: Session,
  report: Report,
  device: boolean,
  deploy: (
    preview: Session,
  ) => Promise<{ release?: string; backendRelease?: string }>,
) {
  const checks: Checks = {};
  const pending = ["production_mail_delivery", "custom_file_grants"];
  if (source.providers.includes("google")) pending.push("google_oauth");
  let phase = "private_starter";
  let previewExpiresAt: string | null = null;
  let passed = false;
  try {
    requireResult(
      report.ok &&
        source.access === "private" &&
        source.providers.includes("email"),
    );
    const original = await digest(io, source);
    requireResult(
      original.release === report.backendRelease &&
        original.bundleDigest?.match(/^[a-f0-9]{64}$/),
    );
    for (const op of ["list", "create", "toggle", "remove"]) {
      requireResult(
        original.handlers.some(
          (h) =>
            h.path === "tasks:" + op &&
            h.visibility === "public" &&
            h.kind === (op === "list" ? "query" : "mutation"),
        ),
      );
    }
    phase = "owner_approval";
    const memory = new Map<string, string>();
    const vault: Vault = {
      get: (k) => memory.get(k),
      put: (k, v) => {
        memory.set(k, v);
      },
      remove: (k) => {
        memory.delete(k);
      },
    };
    const temporary = {
      ...io,
      env: {},
      cwd: mkdtempSync(join(tmpdir(), "andromedus-verification-")),
    };
    try {
      await approve(
        temporary,
        vault,
        "preview",
        {
          verification: true,
          name: "Verification",
          ttlHours: 1,
          access: "private",
          providers: ["email"],
        },
        device,
        "wait",
      );
      const { session: preview, token } = await scopedSession(
        temporary,
        "preview",
        vault,
      );
      previewExpiresAt = preview.previewExpiresAt;
      requireResult(
        preview.ownerId === source.ownerId &&
          preview.projectId !== source.projectId &&
          preview.project !== source.project &&
          preview.hostedOrigin !== source.hostedOrigin &&
          preview.verification === true &&
          previewExpiresAt &&
          Date.parse(previewExpiresAt) <= Date.now() + 3660000,
      );
      phase = "preview_deployment";
      const active = await deploy(preview);
      const replica = await verifyRemote(io, preview, true, undefined, active);
      requireResult(replica.ok && replica.checks.anonymousDenied);
      phase = "matching_bundle";
      const built = await digest(io, preview);
      requireResult(
        built.release === active.backendRelease &&
          built.bundleDigest === original.bundleDigest,
      );
      checks.matchingBundle = true;
      phase = "managed_members";
      await runMembers(io, preview, token, checks);
      phase = "stable_release";
      const final = await verifyRemote(io, source, false);
      requireResult(
        (await verifyRemote(io, preview, false, undefined, active)).ok,
      );
      requireResult(
        final.ok &&
          final.release === report.release &&
          final.backendRelease === report.backendRelease,
      );
      checks.stableRelease = true;
      phase = "cleanup";
      passed = true;
    } finally {
      try {
        await logout({ ...temporary, signal: undefined }, vault, "preview");
        if (previewExpiresAt) checks.grantRevoked = true;
      } catch {
        checks.grantRevoked = false;
        passed = false;
      } finally {
        memory.clear();
        rmSync(temporary.cwd, { recursive: true, force: true });
      }
    }
  } catch {
    passed = false;
  }
  const ok = passed && Object.values(checks).every(Boolean);
  return {
    ok,
    scope: "isolated_preview",
    checks,
    pending,
    previewExpiresAt,
    ...(!ok && { failedAt: phase }),
  };
}
