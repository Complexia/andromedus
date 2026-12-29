import { gameHost } from "./game-host.js";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative } from "node:path";

const skip = new Set(["node_modules", "dist", "build", "out", "vendor", "coverage", "target", "Library", "Temp"]);
const source = /\.(?:[cm]?[jt]sx?|html?|vue|svelte|gd|cs)$/i;
const budget = 32 * 1024 * 1024;

function advice(store: string, key: string | null) {
  if (store === "storage-like") return "Trace this wrapper to its backing store and player before importing.";
  if (store === "sessionStorage" || /audio|volume|quality|settings|prefs|graphics|muted|resolution|language/i.test(key ?? ""))
    return "Keep device preferences and session data local.";
  if (!key) return "Trace the dynamic key and its owner before mapping it.";
  if (/coin|credit|gold|inventory|wallet|reward|score|purchase/i.test(key))
    return "Review authority. Verify competitive results and economic changes on the server.";
  if (store === "indexedDB" || /replay|chunk|ghost|blob/i.test(key))
    return "Measure records. Keep large payloads in files with a versioned manifest.";
  return "Review for a private checkpoint. Validate ownership, revisions and conflicts before import.";
}

// Candidate references only. Never evaluate source, resolve imports or inspect a browser profile.
export function inspectStorage(root: string) {
  const findings: { file: string; line: number; store: string; operation: string; key: string | null; recommendation: string }[] = [];
  const review = new Set<string>();
  let scanned = 0, bytes = 0, skipped = 0, entries = 0, truncated = false;
  function scan(file: string, text: string) {
    const constants = new Map<string, string | null>();
    // Mask comments and strings for API detection. Keep offsets into the original text for key literals.
    const masked = text.replace(/\/\*[\s\S]*?\*\/|\/\/[^\n]*|"(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*'|\x60(?:\\.|[^\x60\\])*\x60/g,
      value => value.replace(/[^\n]/g, " "));
    for (const m of masked.matchAll(/\bconst\s+(\w+)\s*=/g)) {
      const literal = /^\s*(["'])([\w.:/-]{1,80})\1[ \t]*(?=[;,\r\n]|$)/.exec(text.slice(m.index! + m[0].length, m.index! + m[0].length + 128));
      constants.set(m[1]!, constants.has(m[1]!) ? null : literal?.[2] ?? null);
    }
    const calls = /\b(localStorage|sessionStorage|indexedDB|PlayerPrefs|FileAccess|\w{1,80}(?=\s*[!?]?\.\s*(?:getItem|setItem|removeItem)\b))\s*[!?]?\.\s*(getItem|setItem|removeItem|clear|open|deleteDatabase|[GS]et(?:Int|Float|String))\s*\(/g;
    let line = 1, cursor = 0;
    for (const m of masked.matchAll(calls)) {
      if (findings.length >= 1000) { truncated = true; break; }
      const store = /^(localStorage|sessionStorage|indexedDB|PlayerPrefs|FileAccess)$/.test(m[1]!) ? m[1]! : "storage-like";
      const operation = m[2]!;
      const at = m.index! + m[0].length;
      const token = /^\s*(?:(["'\x60])([\w.:/-]{1,80})\1|(\w+))\s*(?=[,)])/.exec(text.slice(at, at + 128));
      let key = token?.[2] ?? constants.get(token?.[3] ?? "") ?? null;
      if (key && /token|auth|secret|password|session|cookie|credential|api[-_]?key|^and_(sec|pub)_/i.test(key)) key = null;
      line += masked.slice(cursor, m.index).split("\n").length - 1;
      cursor = m.index!;
      findings.push({ file, line, store, operation, key, recommendation: advice(store, key) });
    }
    if (/\b(?:merge\w*|reconcile\w*|conflict\w*|revision|CompressionStream)\b/i.test(masked) && review.size < 100)
      review.add(file);
  }
  function walk(dir: string, depth: number) {
    if (depth > 24) { skipped++; return; }
    for (const item of readdirSync(dir, { withFileTypes: true })) {
      if (++entries > 20000 || truncated) { truncated = true; return; }
      if (item.name.startsWith(".") || item.isSymbolicLink()) continue;
      const path = join(dir, item.name);
      try {
        if (item.isDirectory()) {
          if (!skip.has(item.name)) walk(path, depth + 1);
        } else if (item.isFile() && source.test(item.name) && !item.name.endsWith(".min.js")) {
          const { size } = statSync(path);
          if (size > 1024 * 1024) { skipped++; continue; }
          if (bytes + size > budget) { truncated = true; return; }
          bytes += size;
          const text = readFileSync(path, "utf8");
          scanned++;
          scan(relative(root, path).replace(/[\x00-\x1f\x7f]/g, "?"), text);
        }
      } catch { skipped++; }
    }
  }
  walk(root, 0);
  return { ok: true, game: gameHost(root), scanned, skipped, truncated, findings, review: [...review],
    note: "Static candidates only. Wrappers, computed keys and generated code can be missed. No player data measured or changed.",
    next: "Confirm save ownership and preserve existing merge logic. Test a fresh account, an existing save and offline retry before switching reads. https://andromedus.dev/games/localstorage-migration" };
}

export function describeStorage(report: ReturnType<typeof inspectStorage>) {
  return [
    `Scanned ${report.scanned} source files. Skipped ${report.skipped}.${report.truncated ? " Scan limit reached." : ""}`,
    ...report.findings.map(f => `${f.file}:${f.line}  ${f.store}.${f.operation}  ${f.key ?? "(dynamic or private)"}  ${f.recommendation}`),
    ...report.review.map(file => "Review possible merge, revision or compression logic in " + file),
    ...(report.game ? [report.game.next, report.game.docs] : []),
    report.note, report.next,
  ].join("\n");
}
