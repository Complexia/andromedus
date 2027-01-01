// Kept identical in the standalone Worker and SDK dev server.
export function parseUploadMetadata(value: string): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(value);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return parsed;
  } catch {}
  return null;
}

function downloadName(value: unknown): string | null {
  if (typeof value !== "string" || value.length > 4096) return null;
  const name = value.split(/[/\\]/).pop()!
    .replace(/[\p{Cc}\p{Cf}\p{Cs}\p{Zl}\p{Zp}<>:"|?*]/gu, "_")
    .replace(/^[.\s]+|[.\s]+$/g, "");
  if (!name || name.length > 255 || new TextEncoder().encode(name).length > 255 ||
      /^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)/i.test(name)) return null;
  return name;
}

const ACTIVE_DOWNLOAD_MEDIA_TYPES = new Set([
  "text/html",
  "application/xhtml+xml",
  "image/svg+xml",
  "application/javascript",
  "text/javascript",
  "application/ecmascript",
  "text/xml",
  "application/xml",
  "application/x-shockwave-flash",
  "text/xsl",
  "application/xslt+xml",
  "application/rss+xml",
  "application/atom+xml",
  "application/mathml+xml",
  "application/pdf",
]);

export function storageDownloadHeaders(metadata: {
  storageId: string;
  contentType: string;
  sizeBytes: number;
  sha256: string;
  access: string;
  metadata?: Record<string, unknown> | null;
}): Record<string, string> {
  const mediaType = metadata.contentType.split(";")[0]!.trim().toLowerCase();
  const headers: Record<string, string> = {
    "content-type": metadata.contentType,
    "content-length": String(metadata.sizeBytes),
    etag: `"${metadata.sha256}"`,
    "x-andromedus-storage-id": metadata.storageId,
    "x-andromedus-sha256": metadata.sha256,
    "x-content-type-options": "nosniff",
    "content-security-policy": "default-src 'none'; sandbox",
    "cache-control": metadata.access === "public" ? "public, max-age=3600" : "private, no-store",
  };
  const active = ACTIVE_DOWNLOAD_MEDIA_TYPES.has(mediaType);
  const name = downloadName(metadata.metadata?.filename);
  if (name) {
    // Retain inline viewing of passive media. Only filename* carries UTF-8.
    const disposition = active || mediaType === "application/octet-stream" || mediaType === "application/zip"
      ? "attachment" : "inline";
    const ascii = name.replace(/[^a-zA-Z0-9._ -]/gu, "_");
    const encoded = encodeURIComponent(name).replace(/['()*]/g, c => "%" + c.charCodeAt(0).toString(16));
    headers["content-disposition"] = `${disposition}; filename="${ascii}"; filename*=UTF-8''${encoded}`;
  } else if (active) {
    headers["content-disposition"] = `attachment; filename="${metadata.storageId.replace(/[^a-zA-Z0-9._-]/g, "_")}"`;
  }
  return headers;
}
