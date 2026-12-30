import { expect, test } from "bun:test";
import { workerModules } from "./compute-wasm";

test("Compute modules preserve old releases and bind only fixed WebAssembly paths", () => {
  const js = "export default {}";
  expect(workerModules(js)).toEqual({ "handlers.js": js });
  const binary = "AGFzbQEAAAA=";
  const modules = workerModules(`/*andromedus-wasm-v1:${binary},${binary}*/\n${js}`);
  expect(modules["handlers.js"]).toBe(js);
  for (const name of ["compute-0.wasm", "compute-1.wasm"]) {
    expect(modules[name]).toEqual({ wasm: Uint8Array.of(0, 97, 115, 109, 1, 0, 0, 0) });
  }
  for (const bad of ["", "!", "handlers.js", Array(17).fill(binary).join(",")]) {
    expect(() => workerModules(`/*andromedus-wasm-v1:${bad}*/\n${js}`)).toThrow("Malformed");
  }
});
