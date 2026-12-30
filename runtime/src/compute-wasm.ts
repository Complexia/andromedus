import { LiveError } from "./types";

const prefix = "/*andromedus-wasm-v1:";

/** Decode only SDK-generated module names. The existing deployment size
 * limit covers both the header and JS, including exports and rollbacks. */
export function workerModules(code: string): WorkerLoaderWorkerCode["modules"] {
  if (!code.startsWith(prefix)) return { "handlers.js": code };
  const end = code.indexOf("*/\n", prefix.length);
  const invalid = () => new LiveError("invalid", "Malformed WebAssembly bundle.");
  if (end < 0) throw invalid();
  const binaries = code.slice(prefix.length, end).split(",", 17);
  if (binaries.length > 16) throw invalid();
  const modules: WorkerLoaderWorkerCode["modules"] = { "handlers.js": code.slice(end + 3) };
  binaries.forEach((encoded, i) => {
    try {
      if (!encoded || !/^[A-Za-z0-9+/]+={0,2}$/.test(encoded)) throw invalid();
      modules[`compute-${i}.wasm`] = { wasm: Uint8Array.from(atob(encoded), c => c.charCodeAt(0)) };
    } catch {
      throw invalid();
    }
  });
  return modules;
}
