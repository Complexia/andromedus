// Trusted backend ONLY. Authorize the player and slot before each call.
// Store the returned reference in an owner-scoped row with a revision check.
// Never sign a storage ID supplied directly by a player.
export function privateSnapshots(base, serverKey) {
  async function post(path, body) {
    const response = await fetch(base + path, {
      method: "POST", redirect: "error",
      headers: { Authorization: "Bearer " + serverKey, "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!response.ok) throw Error("Storage request failed (" + response.status + ")");
    return response.json();
  }
  return {
    async upload(bytes) {
      const contentType = "application/octet-stream";
      const { uploadUrl } = await post("/storage/upload-url", {
        access: "private", maxBytes: bytes.byteLength, contentType,
      });
      const response = await fetch(uploadUrl, {
        method: "POST", body: bytes, redirect: "error", headers: { "Content-Type": contentType },
      });
      if (!response.ok) throw Error("Upload failed");
      const { storageId, sizeBytes, sha256, access } = await response.json();
      if (access !== "private" || sizeBytes !== bytes.byteLength || !storageId || !sha256)
        throw Error("Unexpected snapshot receipt");
      return { storageId, sizeBytes, sha256 };
    },
    async restore({ storageId, sizeBytes, sha256 }) {
      const { url } = await post("/storage/files/" + encodeURIComponent(storageId) + "/url", { expiresInSeconds: 120 });
      const response = await fetch(url, { redirect: "error" });
      if (!response.ok) throw Error("Download failed");
      const bytes = new Uint8Array(await response.arrayBuffer());
      const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
      const digest = Array.from(hash, b => b.toString(16).padStart(2, "0")).join("");
      if (bytes.byteLength !== sizeBytes || digest !== sha256) throw Error("Snapshot mismatch");
      return bytes;
    },
  };
}
