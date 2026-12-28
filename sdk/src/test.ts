// Exercise public SDK calls against a fresh, loopback-only, in-memory backend.
import { createLiveClient, type AndromedusClient } from "./client.js";
import { startLocalDevServer, type LocalDevServerOptions } from "./dev-server.js";
import { createLiveServer } from "./server.js";
import { makeFunctionReference, type FunctionReference } from "./functions.js";
import { identityToken, type TestIdentity } from "./local-identity.js";

export type { TestIdentity };
export type TestOptions = Pick<LocalDevServerOptions, "cwd" | "functionsDir" | "functionEnv" | "fetch">;

function session(client: AndromedusClient) {
  // JS tests can use "module:name". TS tests can pass generated API references.
  type Arguments = Record<string, unknown>;
  function query<A extends Arguments, R>(ref: string | FunctionReference<"query", "public", A, R>, args: A) {
    return client.query(typeof ref === "string" ? makeFunctionReference<"query", A, R>(ref) : ref, args);
  }
  function mutation<A extends Arguments, R>(ref: string | FunctionReference<"mutation", "public", A, R>, args: A) {
    return client.mutation(typeof ref === "string" ? makeFunctionReference<"mutation", A, R>(ref) : ref, args);
  }
  function action<A extends Arguments, R>(ref: string | FunctionReference<"action", "public", A, R>, args: A) {
    return client.action(typeof ref === "string" ? makeFunctionReference<"action", A, R>(ref) : ref, args);
  }
  function watch<A extends Arguments, R>(
    ref: string | FunctionReference<"query", "public", A, R>,
    args: A, update: (value: R) => void, error?: (err: Error) => void,
  ) {
    return client.watchQuery(typeof ref === "string" ? makeFunctionReference<"query", A, R>(ref) : ref, args, update, error);
  }
  return { client, query, mutation, action, watch };
}

/** Use in a trusted application directory. Modules execute as the current user.
 * No persisted credentials, managed identity or hosted server is involved. */
export async function testApp(options: TestOptions = {}) {
  const dev = await startLocalDevServer({
    cwd: options.cwd, functionsDir: options.functionsDir, functionEnv: options.functionEnv ?? {},
    fetch: options.fetch ?? (async () => { throw new Error("Provide a fetch fixture for outbound calls."); }),
    host: "127.0.0.1", port: 0, dbPath: ":memory:", storageBackend: "sqlite",
    persistCredentials: false, tickIntervalMs: 0, watchFunctions: false,
  });
  const manifest = dev.backend?.getManifest();
  if (!manifest || manifest.errors.length) {
    await dev.close();
    throw new Error(manifest?.errors.map(e => e.file + ": " + e.message).join("\n") ?? "No backend found.");
  }
  const clients = new Set<AndromedusClient>();
  let closed = false;
  const connect = (token: string | null) => {
    if (closed) throw new Error("Test application closed.");
    const client = createLiveClient({
      url: dev.url, project: dev.project, publishableKey: dev.credentials.publishableKey,
      token, transport: "http", pingIntervalMs: 0,
    });
    clients.add(client);
    return session(client);
  };

  return {
    // Privileged fixture access only. Use asUser()/anonymous() for authorization assertions.
    server: createLiveServer({ url: dev.url, project: dev.project, secretKey: dev.credentials.secretKey }),
    asUser: async (id: string, profile: TestIdentity = {}) =>
      connect(await identityToken(dev.credentials.signingSecret, id, profile)),
    anonymous: () => connect(null),
    runDueWork: dev.runDueWork,
    async close() {
      if (closed) return;
      closed = true;
      for (const client of clients) client.dispose();
      clients.clear();
      await dev.close();
    },
  };
}
