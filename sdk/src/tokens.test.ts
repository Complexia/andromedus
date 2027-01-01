import { describe, expect, test } from "bun:test";
import { createHmac } from "node:crypto";
import { startLocalDevServer } from "./dev-server.js";
import { createLiveServer } from "./server.js";

describe("live.tokens.create", () => {
  test("mints a project-signed token that grants only the requested topics", async () => {
    const dev = await startLocalDevServer({ port: 0, project: "tokens-local", dbPath: ":memory:", tickIntervalMs: 0 });
    const live = createLiveServer({ url: dev.url, project: dev.project, secretKey: dev.credentials.secretKey });
    try {
      const before = Date.now();
      const { token, expiresAt } = await live.tokens.create({
        user: { id: "user_1", name: "Ada" },
        claims: { room: "garden", app: { team: "blue" } },
        topics: ["todos:list:a", "todos:list:a"],
        topicPrefixes: ["todos:team:1:"],
        expiresInSeconds: 60,
      });
      const [header, payload, sig] = token.split(".") as [string, string, string];
      const expected = createHmac("sha256", dev.credentials.signingSecret).update(`${header}.${payload}`).digest("base64url");
      expect(sig).toBe(expected);
      const claims = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
      expect(claims).toMatchObject({ sub: "user_1", name: "Ada", topics: ["todos:list:a"], topicPrefixes: ["todos:team:1:"] });
      expect(claims).toMatchObject({ room: "garden", app: { team: "blue" } });
      await expect(live.tokens.create({ user: { id: "a" }, claims: { room: " " } })).rejects.toThrow(/room/);
      expect(claims.exp - claims.iat).toBe(60);
      expect(expiresAt).toBeGreaterThanOrEqual(before);

      const granted = await live.tokens.create({ user: { id: "user_1" }, docs: ["world/1"], docsRead: ["world/2"], docPrefixes: ["team/"] });
      expect(JSON.parse(Buffer.from(granted.token.split(".")[1]!, "base64url").toString("utf8")))
        .toMatchObject({ docs: ["world/1"], docsRead: ["world/2"], docPrefixes: ["team/"] });

      await expect(live.tokens.create({ user: { id: "amu_" + "a".repeat(40) } })).rejects.toThrow(/amu_/);
      await expect(live.tokens.create({ user: { id: "" } })).rejects.toThrow(/user\.id/);
    } finally {
      await dev.close();
    }
  });
});
