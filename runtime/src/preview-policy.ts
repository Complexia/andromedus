import { bytesToHex, computeHmacSha256 } from "./auth";
import { LiveError, type LiveEnv } from "./types";

// Unclaimed projects are web previews, not general file distribution. The
// platform shell and restrictive response policies are the boundary. Literal
// screening is an additional filter for common unsafe content, not a malware
// classifier: JavaScript is allowed and can create arbitrary controls.
const WEB_ASSET = /\.(?:html|js|mjs|css|txt|json|webmanifest|svg|ico|jpe?g|png|gif|avif|webp|woff2?|ttf|otf|mp4|webm|mp3|ogg|wav|wasm|glb|gltf|ktx2|bin|pck|data)$/i;

export function checkPreviewFiles(files: { path: string }[]) {
  if (files.some(f => !WEB_ASSET.test(f.path))) {
    throw new LiveError("forbidden", "Unclaimed previews allow static web assets only. Remove unsupported files before publishing.");
  }
}

const UNSAFE_CONTENT = [
  /\btype["']?\s{0,32}[:=]\s{0,32}["']?password\b/i,
  /\bautocomplete["']?\s{0,32}[:=]\s{0,32}["']?(?:current-password|new-password|one-time-code|cc-number|cc-csc)\b/i,
  /\bhttp-equiv\s{0,32}=\s{0,32}["']?refresh\b/i,
  /\b(?:action|formaction)\s{0,32}=\s{0,32}["']?(?:https?:)?\/\//i,
];

// This applies to every public release, including those uploaded after claim.
// Publishable application keys are intentionally allowed in client bundles.
const SECRET = /mtl_cli_[a-f0-9]{64}|-----BEGIN (?:[A-Z]{1,10} )?PRIVATE KEY-----|(?:and|dl)_(?:sec|jwt|claim|dp)_(?:local_)?[a-f0-9]{32}|(?:and_cli|dgo)_[a-z0-9_-]{43}/i;

export function screenUpload(bytes: Uint8Array, restricted: boolean) {
  // Scan overlapping windows so binary game assets never require a full
  // second copy as a UTF-16 string. The overlap exceeds every bounded pattern.
  const step = 256 * 1024;
  for (let at = 0; at < bytes.length; at += step) {
    screenText(new TextDecoder().decode(bytes.subarray(at, at + step + 1024)), restricted);
  }
}

function screenText(contents: string, restricted: boolean) {
  if (SECRET.test(contents)) {
    throw new LiveError("forbidden", "A private key or secret was found in a public file. Remove it from the build and rotate the credential.");
  }
  if (restricted && UNSAFE_CONTENT.some(pattern => pattern.test(contents))) {
    throw new LiveError("forbidden", "Unclaimed previews cannot collect passwords or payment details, redirect visitors or submit to other sites. Remove these elements before uploading.");
  }
}

export async function reportLink(env: LiveEnv, slug: string, release: string): Promise<string | null> {
  const secret = env.DURANGO_LIVE_CONTROL_SECRET?.trim();
  if (!secret) return null;
  const encoder = new TextEncoder();
  const digest = await computeHmacSha256(secret, encoder.encode("andromedus-report:v1:" + slug + ":" + release));
  const sig = bytesToHex(digest);
  return "https://andromedus.dev/api/live/report?" + new URLSearchParams({ project: slug, release, sig });
}

// The warning page never serves project scripts. Only the cross-origin frame
// executes project code. It cannot rewrite the warning or navigate its parent.
// The browser handles the route locally, including query and fragment values.
// Both the shell iframe and guest CSP must permit user-initiated mouse look.
// Keep fullscreen disabled and the warning outside the game frame.
const SANDBOX = "allow-scripts allow-same-origin allow-forms allow-pointer-lock";
const PERMISSIONS = "camera=(), microphone=(), geolocation=(), fullscreen=(), display-capture=(), payment=(), clipboard-read=(), clipboard-write=(), publickey-credentials-get=(), usb=(), serial=(), document-domain=()";

export function previewShell(headers: Headers, guest: string, report: string | null, label: string) {
  const title = report ? "Unverified preview · Andromedus" : label.replace(/[^a-z0-9-]/gi, "");
  const notice = report ? `<header><strong>Unverified preview</strong><span>Anyone can create this page. Never enter passwords, payment details or private information.</span>
<a href="${report.replaceAll("&", "&amp;")}" target="_blank" rel="noopener noreferrer">Report abuse</a></header>` : "";
  const nonce = crypto.randomUUID().replaceAll("-", "");
  headers.set("content-type", "text/html; charset=utf-8");
  headers.set("permissions-policy", PERMISSIONS);
  headers.set("x-frame-options", "DENY");
  headers.set("cross-origin-opener-policy", "same-origin");
  headers.set("content-security-policy", "default-src 'none'; frame-src " + guest +
    "; frame-ancestors 'none'; base-uri 'none'; form-action 'none'; script-src 'nonce-" + nonce + "'; style-src 'nonce-" + nonce + "'");
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>${title}</title>
<style nonce="${nonce}">
*{box-sizing:border-box}body{margin:0;display:grid;grid-template-rows:${report ? "auto " : ""}minmax(0,1fr);height:100vh;height:100dvh;background:#111820;color:#fff;font:14px/1.4 system-ui,sans-serif}
header{display:flex;align-items:center;justify-content:center;gap:8px 20px;padding:10px 16px;border-bottom:2px solid #fbbf24}
strong{color:#fbbf24}span{color:#e1e6ec}a{color:#fff;font-weight:600;text-underline-offset:3px;white-space:nowrap}
iframe{border:none;width:100%;height:100%;background:white}
@media(max-width:680px){header{display:grid;grid-template-columns:1fr auto;font-size:13px;gap:3px 10px}span{grid-area:2/1/3/-1}}
</style>
</head>
<body>
${notice}
<iframe title="${report ? "User-created preview" : title}" sandbox="${SANDBOX}" referrerpolicy="no-referrer"></iframe>
<script nonce="${nonce}">
const app = new URL("${guest}");
app.pathname = location.pathname;
app.search = location.search;
app.hash = location.hash;
document.querySelector("iframe").src = app.href;
</script>
</body></html>`;
}

export function previewPolicy(headers: Headers, shell: string, slug: string, env: LiveEnv) {
  const domain = env.LIVE_DOMAIN || "api.andromedus.dev";
  if (!/^[a-z0-9.-]+$/.test(domain) || !/^[a-z0-9-]+$/.test(slug)) {
    throw new LiveError("unavailable", "Invalid preview endpoint.");
  }
  const api = domain + "/v1/projects/" + slug + "/";
  headers.set("permissions-policy", PERMISSIONS);
  headers.set("x-dns-prefetch-control", "off");
  headers.set("cross-origin-resource-policy", "same-origin");
  // Allow React onSubmit to handle local events. CSP blocks native submissions.
  // Static exports can contain inline hydration scripts and styles.
  headers.set("content-security-policy", [
    "sandbox " + SANDBOX, "frame-ancestors " + shell, "base-uri 'none'", "form-action 'none'",
    "default-src 'none'", "script-src 'self' 'unsafe-inline' 'wasm-unsafe-eval'", "style-src 'self' 'unsafe-inline'",
    "img-src 'self' data: blob:", "media-src 'self' blob:", "font-src 'self' data:",
    "connect-src 'self' https://" + api + " wss://" + api,
    "worker-src 'none'", "object-src 'none'", "frame-src 'none'",
  ].join("; "));
}
