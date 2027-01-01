import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { storageDownloadHeaders } from "./storage-http";

test("the SDK dev server and Worker use identical storage headers", () => {
  const sdk = import.meta.dir + "/../../sdk/src/storage-http.ts";
  if (existsSync(sdk)) expect(readFileSync(sdk, "utf8")).toBe(readFileSync(import.meta.dir + "/storage-http.ts", "utf8"));
});

test("download filenames are bounded basenames with an ASCII fallback and no header injection", () => {
  function disposition(filename: unknown, contentType = "application/octet-stream") {
    const headers = storageDownloadHeaders({
      storageId: "st_id", sizeBytes: 3, sha256: "abc", access: "private", contentType, metadata: { filename },
    });
    return headers["content-disposition"];
  }
  expect(disposition("../dir\\café 🎮.zip")).toBe(
    `attachment; filename="caf_ _.zip"; filename*=UTF-8''caf%C3%A9%20%F0%9F%8E%AE.zip`,
  );
  expect(disposition("a\"\r\nb\u202e.pdf", "application/pdf")).toBe(
    `attachment; filename="a___b_.pdf"; filename*=UTF-8''a___b_.pdf`,
  );
  expect(disposition("bad\ud800name%20.png", "image/png")).toBe(
    `inline; filename="bad_name_20.png"; filename*=UTF-8''bad_name%2520.png`,
  );
  for (const value of [null, 3, {}, "", "..", "C:\\CON.txt", "x".repeat(256), "猫".repeat(100)]) {
    expect(disposition(value, "text/html; charset=utf-8")).toBe('attachment; filename="st_id"');
    expect(disposition(value, "image/png")).toBeUndefined();
  }
});
