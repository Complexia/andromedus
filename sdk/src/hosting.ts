import { createHash } from "node:crypto";
import { withStaticBuild } from "./framework.js";
import { lstatSync, readFileSync, readdirSync, realpathSync } from "node:fs";
import { isAbsolute, join, relative, resolve, sep } from "node:path";
import type { FetchLike } from "./server.js";

export interface AppTarget {
  url: string;
  project: string;
  publishableKey: string;
  secretKey: string;
  previewId?: string;
}
export interface Release {
  url: string;
  release: string | null;
  previous: string | null;
  pairedReleases?: boolean;
  backendRelease?: string;
  previousBackendRelease?: string;
  backendVersion?: string;
  previousBackendVersion?: string;
  expiresAt: string | null;
}

export function projectFetch(fetchFn: FetchLike, previewId?: string): FetchLike {
  return (input, init) => {
    const headers = new Headers(init?.headers);
    if (previewId) headers.set("x-andromedus-preview", previewId);
    return fetchFn(input, { ...init, redirect: "error", headers, signal: init?.signal ?? AbortSignal.timeout(60000) });
  };
}

export async function callEdge<T>(fetchFn: FetchLike, baseUrl: string, key: string, path: string, body?: unknown): Promise<T> {
  const binary = body instanceof Uint8Array;
  const res = await fetchFn(baseUrl + path, {
    method: binary ? "PUT" : body === undefined ? "GET" : "POST",
    headers: { Authorization: "Bearer " + key, "Content-Type": binary ? "application/octet-stream" : "application/json" },
    body: binary ? new Uint8Array(body) : JSON.stringify(body),
  });
  const result = await res.json().catch(() => null) as Record<string, unknown> | null;
  if (!res.ok || (!result && !binary)) {
    throw new Error(path + " failed (" + res.status + "): " + String(result?.message ?? result?.error ?? "unexpected response").slice(0, 400));
  }
  return result as T;
}

const RELOAD = `<script type="module" src="/andromedus-reload.js"></script>`;
const RELOAD_SOURCE = `let previous;
async function poll(){
  try {
    const res = await fetch("/__andromedus/release", {cache:"no-store"});
    if(res.ok){
      const release = await res.text();
      if(previous && previous !== release) location.reload();
      previous = release;
    }
  } catch {}
  setTimeout(poll, document.hidden ? 15000 : 3000);
}
poll();`;

export function collectAssets(dir: string, secrets: string[], reload = false) {
  const files: { path: string; sha256: string; size: number }[] = [];
  const blobs = new Map<string, Buffer>();
  let bytes = 0;
  function add(path: string, content: Buffer) {
    bytes += content.length;
    if (files.length >= 512 || bytes > 128 * 1024 ** 2 || content.length > 24 * 1024 ** 2) {
      throw new Error("App exceeds hosting limits (512 files, 24 MiB each, 128 MiB total).");
    }
    if (secrets.some(secret => secret.length >= 8 && content.includes(secret)) ||
        /mtl_cli_[a-f0-9]{64}|(?:and|dl)_(?:sec|jwt|admin|claim|revoke|dp|cli)_[\w-]{12,}|dgo_[a-zA-Z0-9_-]{43}|-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----/.test(content.toString("latin1"))) {
      throw new Error("Refusing to publish a credential found in " + path);
    }
    const sha256 = createHash("sha256").update(content).digest("hex");
    files.push({ path, sha256, size: content.length });
    blobs.set(sha256, content);
  }

  function visit(folder: string, depth: number) {
    if (depth > 20) throw new Error("Build output is nested too deeply.");
    for (const entry of readdirSync(folder, { withFileTypes: true })) {
      const name = entry.name;
      if (name.startsWith(".") || name.endsWith(".map")) continue;
      const file = join(folder, name);
      const path = relative(dir, file).split(sep).join("/");
      if (entry.isSymbolicLink() || /^(node_modules|package\.json|(?:bun|pnpm|yarn)\.lock.*|.*\.(?:pem|key|db|sqlite|env))$/i.test(name)) {
        throw new Error("Refusing to upload " + path + ". Choose a directory containing only deployable assets.");
      }
      if (entry.isDirectory()) {
        visit(file, depth + 1);
        continue;
      }
      if (!entry.isFile() || lstatSync(file).size > 24 * 1024 ** 2) throw new Error("Invalid or oversized build asset: " + path);
      let data = readFileSync(file);
      if (reload && path === "index.html") data = Buffer.concat([data, Buffer.from(RELOAD)]);
      add(path, data);
    }
  }

  if (lstatSync(dir).isSymbolicLink()) throw new Error("Build output must not be a symlink.");
  visit(dir, 0);
  if (!files.some(f => f.path === "index.html" && f.size)) throw new Error("Missing index.html in " + dir);
  if (reload) add("andromedus-reload.js", Buffer.from(RELOAD_SOURCE));
  return { files, blobs };
}

function inside(cwd: string, dir: string) {
  const rel = relative(realpathSync(cwd), realpathSync(dir));
  return rel && !isAbsolute(rel) && rel.split(sep)[0] !== "..";
}

export async function buildFrontend(cwd: string, target: AppTarget, out: string | undefined, secrets: string[], reload: boolean, signal?: AbortSignal) {
  if (out) {
    const dir = resolve(cwd, out);
    if (!inside(cwd, dir)) throw new Error("--out must be a build directory inside the app.");
    return collectAssets(dir, secrets, reload);
  }
  return withStaticBuild(cwd, target, signal, dir => collectAssets(dir, secrets, reload));
}

export async function stageAssets(fetchFn: FetchLike, baseUrl: string, key: string, assets: ReturnType<typeof collectAssets>, spa: boolean, expectedRelease: string | null) {
  const prepare = await callEdge<Release & { uploadId: string; missing: string[] }>(
    fetchFn, baseUrl, key, "/hosting/prepare", { files: assets.files, spa, expectedRelease },
  );
  if (!prepare.uploadId || !Array.isArray(prepare.missing)) throw new Error("Invalid upload response.");
  const queue = [...new Set(prepare.missing)];
  const concurrency = assets.files.some(f => f.size > 4 * 1024 ** 2) ? 1 : 4;
  await Promise.all(Array.from({length: Math.min(concurrency, queue.length)}, async () => {
    while (queue.length) {
      const hash = queue.shift()!;
      const bytes = assets.blobs.get(hash);
      if (!bytes) throw new Error("Server requested an unknown file.");
      await callEdge(fetchFn, baseUrl, key, "/hosting/upload/" + encodeURIComponent(prepare.uploadId) + "/" + hash, bytes);
    }
  }));
  const publish = (backendVersion?: string) =>
    callEdge<Release>(fetchFn, baseUrl, key, "/hosting/publish", {
      uploadId: prepare.uploadId,
      backendVersion,
    });
  return Object.assign(publish, {
    activate: <T>(backend: unknown, expectedBackendRelease: string | null) =>
      callEdge<Release & { backend: T }>(fetchFn, baseUrl, key, "/hosting/activate", {
        uploadId: prepare.uploadId, expectedRelease, expectedBackendRelease, backend,
      }),
  });
}

