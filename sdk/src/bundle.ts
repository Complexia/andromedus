import { existsSync, readFileSync, realpathSync, statSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";
import { discoverFunctionFiles } from "./codegen.js";
import type { BackendManifest } from "./dev-functions.js";

async function loadEsbuild(): Promise<typeof import("esbuild")> {
  try {
    return await import("esbuild");
  } catch (err) {
    throw new Error(
      `esbuild is required to bundle or deploy Andromedus functions. Install it with "bun add -d esbuild" or "npm install --save-dev esbuild". (${err instanceof Error ? err.message : String(err)})`,
    );
  }
}

const NONDETERMINISTIC_RE = /\b(?:Date|Math\.random|crypto|performance)\b/;
const TRUSTED_BUILDER_MODULES = new Set(["andromedus", "andromedus/functions", "andromedus/server"]);
const TRUSTED_VALIDATOR_MODULES = new Set(["andromedus", "andromedus/values", "andromedus/server"]);
const PURE_SDK_MODULES = new Set([
  "andromedus",
  "andromedus/functions",
  "andromedus/server",
  "andromedus/schema",
  "andromedus/values",
  "andromedus/reactivity",
]);

// ---------------------------------------------------------------------------
// Bundle-time declarative FastPlan types & conservative static analyzer
// ---------------------------------------------------------------------------

export type FastArgType = "string" | "number" | "integer" | "boolean" | "id";

export interface FastArgSpec {
  type: FastArgType;
  optional?: boolean;
}

export type FastGuard =
  | {
      kind: "argEq";
      arg: string;
      literal: string | number | boolean;
      errorKind: "error" | "appError";
      errorMessage?: string;
      errorCode?: string;
    }
  | {
      kind: "argEqEnv";
      arg: string;
      envKey: string;
      errorKind: "error" | "appError";
      errorMessage?: string;
      errorCode?: string;
    };

export type FastValueRef =
  | { kind: "arg"; name: string; defaultValue?: string | number | boolean | null }
  | { kind: "literal"; value: string | number | boolean | null }
  | { kind: "id" };

export interface FastIndexClause {
  op: "eq" | "gt" | "gte" | "lt" | "lte";
  field: string;
  value: FastValueRef;
}

export interface FastProjectionField {
  outKey: string;
  sourceField: string;
}

export interface FastQueryPlan {
  kind: "query";
  args: Record<string, FastArgSpec>;
  guards?: FastGuard[];
  table: string;
  index?: string;
  clauses?: FastIndexClause[];
  where?: Record<string, FastValueRef>;
  order?: "asc" | "desc";
  orderField?: string;
  terminal: "take" | "first" | "collect" | "count" | "unique";
  limit?: FastValueRef;
  projection?: FastProjectionField[];
  countFromCollect?: boolean;
  fieldExtract?: {
    field: string;
    defaultValue: string | number | boolean | null;
    mode?: "nullish" | "rowExists";
  };
}

export interface FastInsertPlan {
  kind: "mutation";
  op: "insert";
  args: Record<string, FastArgSpec>;
  guards?: FastGuard[];
  table: string;
  fields: Record<string, FastValueRef>;
  returnValue: FastValueRef | { kind: "object"; fields: Record<string, FastValueRef> };
}

export type FastPatchFieldOp =
  | { kind: "set"; value: FastValueRef }
  | { kind: "add"; field: string; delta: FastValueRef };

export type FastRmwReturn =
  | FastValueRef
  | { kind: "rowField"; field: string }
  | { kind: "preRowField"; field: string }
  | {
      kind: "object";
      fields: Record<string, FastValueRef | { kind: "rowField"; field: string } | { kind: "preRowField"; field: string }>;
    };

export interface FastRmwPatchPlan {
  kind: "mutation";
  op: "rmw_patch";
  args: Record<string, FastArgSpec>;
  guards?: FastGuard[];
  table: string;
  lookup:
    | { kind: "get"; id: FastValueRef }
    | { kind: "indexFirst"; index?: string; clauses?: FastIndexClause[]; where?: Record<string, FastValueRef> };
  onMissing:
    | { kind: "throw"; errorKind: "error" | "appError"; errorMessage?: string; errorCode?: string }
    | { kind: "returnNull" }
    | { kind: "insert"; fields: Record<string, FastValueRef>; returnValue: FastValueRef };
  patches: Record<string, FastPatchFieldOp>;
  returnValue: FastRmwReturn;
}

export type FastPlan = FastQueryPlan | FastInsertPlan | FastRmwPatchPlan;

// ---------------------------------------------------------------------------
// Minimal zero-dependency JS tokenizer for conservative AST pattern matching
// ---------------------------------------------------------------------------

type TokKind = "id" | "str" | "num" | "punc";
interface Tok {
  kind: TokKind;
  value: string;
  num?: number;
}

const MULTI_PUNCS = ["===", "!==", "...", "=>", "??", "?.", "==", "!=", "<=", ">=", "&&", "||"];

function tokenizeJs(code: string): Tok[] {
  const out: Tok[] = [];
  let i = 0;
  const n = code.length;
  while (i < n) {
    const ch = code[i]!;
    if (ch <= " ") {
      i++;
      continue;
    }
    // Line comment
    if (ch === "/" && code[i + 1] === "/") {
      i += 2;
      while (i < n && code[i] !== "\n") i++;
      continue;
    }
    // Block comment
    if (ch === "/" && code[i + 1] === "*") {
      i += 2;
      while (i < n && !(code[i] === "*" && code[i + 1] === "/")) i++;
      i += 2;
      continue;
    }
    // String literal
    if (ch === '"' || ch === "'" || ch === "`") {
      const quote = ch;
      let str = "";
      let j = i + 1;
      let hasInterp = false;
      while (j < n && code[j] !== quote) {
        if (quote === "`" && code[j] === "$" && code[j + 1] === "{") {
          hasInterp = true;
          break;
        }
        if (code[j] === "\\" && j + 1 < n) {
          const esc = code[j + 1]!;
          if (esc === "n") str += "\n";
          else if (esc === "r") str += "\r";
          else if (esc === "t") str += "\t";
          else if (esc === "0") str += "\0";
          else if (esc === "u" && code[j + 2] === "{") {
            const end = code.indexOf("}", j + 3);
            if (end !== -1) {
              str += String.fromCodePoint(parseInt(code.slice(j + 3, end), 16));
              j = end + 1;
              continue;
            }
          } else if (esc === "u" && j + 5 < n) {
            str += String.fromCharCode(parseInt(code.slice(j + 2, j + 6), 16));
            j += 6;
            continue;
          } else {
            str += esc;
          }
          j += 2;
          continue;
        }
        str += code[j]!;
        j++;
      }
      if (hasInterp || j >= n) {
        // Skip interpolated template as opaque token so analyzer conservatively bails on it.
        out.push({ kind: "punc", value: "`" });
        i++;
        continue;
      }
      out.push({ kind: "str", value: str });
      i = j + 1;
      continue;
    }
    // Number literal
    if ((ch >= "0" && ch <= "9") || (ch === "." && code[i + 1]! >= "0" && code[i + 1]! <= "9")) {
      let j = i;
      while (j < n && /[0-9._eE+-]/.test(code[j]!)) {
        if ((code[j] === "+" || code[j] === "-") && code[j - 1] !== "e" && code[j - 1] !== "E") break;
        j++;
      }
      const raw = code.slice(i, j).replace(/_/g, "");
      const num = Number(raw);
      out.push({ kind: "num", value: raw, num });
      i = j;
      continue;
    }
    // Identifier
    if ((ch >= "a" && ch <= "z") || (ch >= "A" && ch <= "Z") || ch === "_" || ch === "$") {
      let j = i + 1;
      while (j < n && /[a-zA-Z0-9_$]/.test(code[j]!)) j++;
      out.push({ kind: "id", value: code.slice(i, j) });
      i = j;
      continue;
    }
    // Multi-char punctuation
    let matched = false;
    for (const p of MULTI_PUNCS) {
      if (code.startsWith(p, i)) {
        out.push({ kind: "punc", value: p });
        i += p.length;
        matched = true;
        break;
      }
    }
    if (!matched) {
      out.push({ kind: "punc", value: ch });
      i++;
    }
  }
  return out;
}

function findMatching(toks: Tok[], openIdx: number, open: string, close: string): number {
  if (toks[openIdx]?.value !== open) return -1;
  let depth = 0;
  for (let i = openIdx; i < toks.length; i++) {
    const v = toks[i]!.value;
    if (toks[i]!.kind === "punc") {
      if (v === open) depth++;
      else if (v === close) {
        depth--;
        if (depth === 0) return i;
      }
    }
  }
  return -1;
}

function splitTopLevel(toks: Tok[], sep = ","): Tok[][] {
  const parts: Tok[][] = [];
  let start = 0;
  let depth = 0;
  for (let i = 0; i < toks.length; i++) {
    const t = toks[i]!;
    if (t.kind === "punc") {
      if (t.value === "(" || t.value === "{" || t.value === "[") depth++;
      else if (t.value === ")" || t.value === "}" || t.value === "]") depth--;
      else if (depth === 0 && t.value === sep) {
        parts.push(toks.slice(start, i));
        start = i + 1;
      }
    }
  }
  if (start < toks.length) parts.push(toks.slice(start));
  return parts.filter((p) => p.length > 0);
}

function splitStatements(toks: Tok[]): Tok[][] {
  const stmts: Tok[][] = [];
  let i = 0;
  while (i < toks.length) {
    while (i < toks.length && toks[i]!.kind === "punc" && toks[i]!.value === ";") i++;
    if (i >= toks.length) break;
    const start = i;
    let depth = 0;
    while (i < toks.length) {
      const t = toks[i]!;
      if (t.kind === "punc") {
        if (t.value === "(" || t.value === "{" || t.value === "[") depth++;
        else if (t.value === ")" || t.value === "}" || t.value === "]") {
          depth--;
          if (depth === 0 && t.value === "}" && toks[start]?.value === "if") {
            // `if (...) { ... }` statement ends at matching `}` (unless followed by `else`)
            if (toks[i + 1]?.kind === "id" && toks[i + 1]?.value === "else") {
              i++;
              continue;
            }
            i++;
            break;
          }
        } else if (depth === 0 && t.value === ";") {
          i++;
          break;
        }
      }
      i++;
    }
    const slice = toks.slice(start, i);
    while (slice.length > 0 && slice[slice.length - 1]!.kind === "punc" && slice[slice.length - 1]!.value === ";") {
      slice.pop();
    }
    if (slice.length > 0) stmts.push(slice);
  }
  return stmts;
}

function unwrapParens(toks: Tok[]): Tok[] {
  let cur = toks;
  while (cur.length >= 2 && cur[0]!.kind === "punc" && cur[0]!.value === "(") {
    const close = findMatching(cur, 0, "(", ")");
    if (close === cur.length - 1) cur = cur.slice(1, -1);
    else break;
  }
  return cur;
}

function parseLiteral(toks: Tok[], consts: Map<string, string | number | boolean | null>): { ok: true; value: string | number | boolean | null } | null {
  const t = unwrapParens(toks);
  if (t.length === 1) {
    const tok = t[0]!;
    if (tok.kind === "str") return { ok: true, value: tok.value };
    if (tok.kind === "num" && tok.num !== undefined && Number.isFinite(tok.num)) return { ok: true, value: tok.num };
    if (tok.kind === "id") {
      if (tok.value === "true") return { ok: true, value: true };
      if (tok.value === "false") return { ok: true, value: false };
      if (tok.value === "null") return { ok: true, value: null };
      if (consts.has(tok.value)) return { ok: true, value: consts.get(tok.value)! };
    }
  }
  if (t.length === 2 && t[0]!.kind === "punc" && t[0]!.value === "-" && t[1]!.kind === "num" && t[1]!.num !== undefined) {
    return { ok: true, value: -t[1]!.num };
  }
  return null;
}

interface GuardHelperSpec {
  paramIdx: number;
  ctxParamIdx: number; // -1 if none
  literal?: string | number | boolean;
  envKey?: string;
  errorKind: "error" | "appError";
  errorMessage?: string;
  errorCode?: string;
}

interface TrustedModuleBindings {
  directBuilders: Map<string, "query" | "mutation">;
  builderNamespaces: Set<string>;
  appErrorNames: Set<string>;
  appErrorNamespaces: Set<string>;
  validatorNames: Set<string>;
  validatorNamespaces: Set<string>;
}

function parseThrowSpec(
  toks: Tok[],
  consts: Map<string, string | number | boolean | null>,
  bindings?: TrustedModuleBindings,
): { errorKind: "error" | "appError"; errorMessage?: string; errorCode?: string } | null {
  if (toks[0]?.kind !== "id" || toks[0].value !== "throw") return null;
  let i = 1;
  if (toks[i]?.kind === "id" && toks[i]!.value === "new") i++;
  const ctor = toks[i];
  if (!ctor || ctor.kind !== "id") return null;
  let isAppErrorCtor = false;
  let isPlainErrorCtor = false;
  let open = i + 1;
  if (toks[i + 1]?.value === "." && toks[i + 2]?.kind === "id") {
    if (toks[i + 2]!.value === "AppError" && bindings?.appErrorNamespaces.has(ctor.value)) {
      isAppErrorCtor = true;
      open = i + 3;
    } else {
      return null;
    }
  } else if (ctor.value === "Error") {
    isPlainErrorCtor = true;
  } else if (bindings ? bindings.appErrorNames.has(ctor.value) : ctor.value === "AppError") {
    isAppErrorCtor = true;
  }
  const close = findMatching(toks, open, "(", ")");
  if (close !== toks.length - 1) return null;
  const args = splitTopLevel(toks.slice(open + 1, close));
  if (isPlainErrorCtor) {
    return { errorKind: "error" };
  }
  if (isAppErrorCtor) {
    if (args.length === 0) return null;
    const msgLit = parseLiteral(args[0]!, consts);
    if (!msgLit || typeof msgLit.value !== "string") return null;
    let errorCode: string | undefined;
    if (args.length === 2) {
      const optToks = args[1]!;
      if (optToks[0]?.value === "{" && findMatching(optToks, 0, "{", "}") === optToks.length - 1) {
        const props = splitTopLevel(optToks.slice(1, -1));
        for (const prop of props) {
          if (prop.length >= 3 && prop[0]!.kind === "id" && prop[0]!.value === "code" && prop[1]!.value === ":") {
            const codeLit = parseLiteral(prop.slice(2), consts);
            if (!codeLit || typeof codeLit.value !== "string") return null;
            errorCode = codeLit.value;
          } else {
            return null;
          }
        }
      } else {
        return null;
      }
    } else if (args.length > 2) {
      return null;
    }
    return { errorKind: "appError", errorMessage: msgLit.value, ...(errorCode ? { errorCode } : {}) };
  }
  return null;
}

function parseSimpleGuardStmt(
  stmt: Tok[],
  ctxName: string | null,
  consts: Map<string, string | number | boolean | null>,
  bindings?: TrustedModuleBindings,
): {
  lhsToks: Tok[];
  literal?: string | number | boolean;
  envKey?: string;
  errorKind: "error" | "appError";
  errorMessage?: string;
  errorCode?: string;
} | null {
  // Match: if (<lhs> !== <rhs>) throw ...   OR   if (<lhs> !== <rhs>) { throw ... }
  if (stmt[0]?.kind !== "id" || stmt[0].value !== "if") return null;
  const condClose = findMatching(stmt, 1, "(", ")");
  if (condClose === -1) return null;
  const cond = unwrapParens(stmt.slice(2, condClose));
  let neqIdx = -1;
  let depth = 0;
  for (let i = 0; i < cond.length; i++) {
    const t = cond[i]!;
    if (t.kind === "punc") {
      if (t.value === "(" || t.value === "{" || t.value === "[") depth++;
      else if (t.value === ")" || t.value === "}" || t.value === "]") depth--;
      else if (depth === 0 && t.value === "!==") {
        if (neqIdx !== -1) return null;
        neqIdx = i;
      }
    }
  }
  if (neqIdx <= 0 || neqIdx >= cond.length - 1) return null;
  const lhsToks = unwrapParens(cond.slice(0, neqIdx));
  const rhsToks = unwrapParens(cond.slice(neqIdx + 1));

  let bodyToks = stmt.slice(condClose + 1);
  if (bodyToks[0]?.kind === "punc" && bodyToks[0].value === "{") {
    const bClose = findMatching(bodyToks, 0, "{", "}");
    if (bClose !== bodyToks.length - 1) return null;
    const inner = splitStatements(bodyToks.slice(1, -1));
    if (inner.length !== 1) return null;
    bodyToks = inner[0]!;
  }
  const throwSpec = parseThrowSpec(bodyToks, consts, bindings);
  if (!throwSpec) return null;

  // Check rhs is literal/const or ctx.env.KEY
  const lit = parseLiteral(rhsToks, consts);
  if (lit && (typeof lit.value === "string" || typeof lit.value === "number" || typeof lit.value === "boolean")) {
    return { lhsToks, literal: lit.value, ...throwSpec };
  }
  if (
    ctxName &&
    rhsToks.length === 5 &&
    rhsToks[0]!.kind === "id" &&
    rhsToks[0]!.value === ctxName &&
    rhsToks[1]!.value === "." &&
    rhsToks[2]!.kind === "id" &&
    rhsToks[2]!.value === "env" &&
    rhsToks[3]!.value === "." &&
    rhsToks[4]!.kind === "id"
  ) {
    return { lhsToks, envKey: rhsToks[4]!.value, ...throwSpec };
  }
  return null;
}

function parseValidatorSpec(toks: Tok[], bindings?: TrustedModuleBindings): FastArgSpec | null {
  let t = unwrapParens(toks);
  // Support `ns.v.string()` as well as `v.string()` / aliased `val.string()`
  if (
    bindings &&
    t.length >= 7 &&
    t[0]!.kind === "id" &&
    bindings.validatorNamespaces.has(t[0]!.value) &&
    t[1]!.value === "." &&
    t[2]!.kind === "id" &&
    t[2]!.value === "v" &&
    t[3]!.value === "."
  ) {
    t = t.slice(2);
  }
  const isVRoot =
    t.length >= 5 &&
    t[0]!.kind === "id" &&
    (bindings ? bindings.validatorNames.has(t[0]!.value) : t[0]!.value === "v") &&
    t[1]!.value === "." &&
    t[2]!.kind === "id" &&
    t[3]!.value === "(";
  if (!isVRoot) return null;
  const close = findMatching(t, 3, "(", ")");
  if (close !== t.length - 1) return null;
  const kind = t[2]!.value;
  // v.optional(inner)
  if (kind === "optional") {
    const inner = parseValidatorSpec(t.slice(4, close), bindings);
    if (!inner || inner.optional) return null;
    return { type: inner.type, optional: true };
  }
  const innerArgs = t.slice(4, close);
  if (innerArgs.length === 0) {
    if (kind === "string") return { type: "string" };
    if (kind === "number") return { type: "number" };
    if (kind === "int" || kind === "int64") return { type: "integer" };
    if (kind === "boolean") return { type: "boolean" };
  }
  if (kind === "id" && innerArgs.length === 1 && innerArgs[0]!.kind === "str") {
    return { type: "id" };
  }
  return null;
}

interface ArgScope {
  argsObjName: string | null;
  localToArg: Map<string, { arg: string; defaultValue?: string | number | boolean | null }>;
  restObjName: string | null;
  restArgNames: string[];
  allArgNames: Set<string>;
}

function resolveValueRef(
  toks: Tok[],
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
  idVarName?: string,
): FastValueRef | null {
  const t = unwrapParens(toks);
  if (t.length === 0) return null;

  // Handle `expr ?? literal`
  let nullishIdx = -1;
  let depth = 0;
  for (let i = 0; i < t.length; i++) {
    const tk = t[i]!;
    if (tk.kind === "punc") {
      if (tk.value === "(" || tk.value === "{" || tk.value === "[") depth++;
      else if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth--;
      else if (depth === 0 && tk.value === "??") {
        if (nullishIdx !== -1) return null;
        nullishIdx = i;
      }
    }
  }
  if (nullishIdx !== -1) {
    const left = resolveValueRef(t.slice(0, nullishIdx), scope, consts, idVarName);
    const right = parseLiteral(t.slice(nullishIdx + 1), consts);
    if (left && left.kind === "arg" && right) {
      return { kind: "arg", name: left.name, defaultValue: right.value };
    }
    return null;
  }

  // Literal / top-level const
  const lit = parseLiteral(t, consts);
  if (lit) return { kind: "literal", value: lit.value };

  // Single identifier: idVarName or destructured arg
  if (t.length === 1 && t[0]!.kind === "id") {
    const name = t[0]!.value;
    if (idVarName && name === idVarName) return { kind: "id" };
    const mapped = scope.localToArg.get(name);
    if (mapped) {
      return mapped.defaultValue !== undefined
        ? { kind: "arg", name: mapped.arg, defaultValue: mapped.defaultValue }
        : { kind: "arg", name: mapped.arg };
    }
    return null;
  }

  // args.field or rest.field
  if (t.length === 3 && t[0]!.kind === "id" && t[1]!.value === "." && t[2]!.kind === "id") {
    const obj = t[0]!.value;
    const prop = t[2]!.value;
    if (scope.argsObjName && obj === scope.argsObjName && scope.allArgNames.has(prop)) {
      return { kind: "arg", name: prop };
    }
    if (scope.restObjName && obj === scope.restObjName && scope.restArgNames.includes(prop)) {
      return { kind: "arg", name: prop };
    }
  }
  return null;
}

function parseDestructureBinding(
  toks: Tok[],
  declaredArgs: Record<string, FastArgSpec>,
  consts: Map<string, string | number | boolean | null>,
): ArgScope | null {
  const allArgNames = new Set(Object.keys(declaredArgs));
  if (toks.length === 0) {
    return { argsObjName: null, localToArg: new Map(), restObjName: null, restArgNames: [], allArgNames };
  }
  if (toks.length === 1 && toks[0]!.kind === "id") {
    return { argsObjName: toks[0]!.value, localToArg: new Map(), restObjName: null, restArgNames: [], allArgNames };
  }
  if (toks[0]?.value === "{" && findMatching(toks, 0, "{", "}") === toks.length - 1) {
    const parts = splitTopLevel(toks.slice(1, -1));
    const localToArg = new Map<string, { arg: string; defaultValue?: string | number | boolean | null }>();
    const picked = new Set<string>();
    let restObjName: string | null = null;
    for (const part of parts) {
      if (part[0]?.kind === "punc" && part[0].value === "...") {
        if (part.length !== 2 || part[1]!.kind !== "id" || restObjName !== null) return null;
        restObjName = part[1]!.value;
        continue;
      }
      if (part[0]?.kind !== "id") return null;
      const argName = part[0]!.value;
      if (!allArgNames.has(argName)) return null;
      picked.add(argName);
      if (part.length === 1) {
        localToArg.set(argName, { arg: argName });
      } else if (part[1]!.value === "=" && part.length >= 3) {
        const def = parseLiteral(part.slice(2), consts);
        if (!def) return null;
        localToArg.set(argName, { arg: argName, defaultValue: def.value });
      } else if (part[1]!.value === ":" && part[2]?.kind === "id") {
        const localName = part[2]!.value;
        if (part.length === 3) {
          localToArg.set(localName, { arg: argName });
        } else if (part[3]?.value === "=" && part.length >= 5) {
          const def = parseLiteral(part.slice(4), consts);
          if (!def) return null;
          localToArg.set(localName, { arg: argName, defaultValue: def.value });
        } else {
          return null;
        }
      } else {
        return null;
      }
    }
    const restArgNames = restObjName ? [...allArgNames].filter((k) => !picked.has(k)) : [];
    return { argsObjName: null, localToArg, restObjName, restArgNames, allArgNames };
  }
  return null;
}

interface ParsedDbQueryChain {
  table: string;
  index?: string;
  clauses?: FastIndexClause[];
  where?: Record<string, FastValueRef>;
  order?: "asc" | "desc";
  orderField?: string;
  terminal: "take" | "first" | "collect" | "count" | "unique";
  limit?: FastValueRef;
  isGet?: boolean;
  getId?: FastValueRef;
}

function parseDbQueryChain(
  toks: Tok[],
  ctxName: string,
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
): ParsedDbQueryChain | null {
  let t = unwrapParens(toks);
  if (t[0]?.kind === "id" && t[0].value === "await") t = unwrapParens(t.slice(1));
  if (
    t.length < 7 ||
    t[0]!.kind !== "id" ||
    t[0]!.value !== ctxName ||
    t[1]!.value !== "." ||
    t[2]!.kind !== "id" ||
    t[2]!.value !== "db" ||
    t[3]!.value !== "." ||
    t[4]!.kind !== "id"
  ) {
    return null;
  }

  // Case A: ctx.db.get("table", idExpr)
  if (t[4]!.value === "get") {
    const close = findMatching(t, 5, "(", ")");
    if (close !== t.length - 1) return null;
    const callArgs = splitTopLevel(t.slice(6, close));
    if (callArgs.length !== 2) return null;
    const tbl = parseLiteral(callArgs[0]!, consts);
    if (!tbl || typeof tbl.value !== "string") return null;
    const idRef = resolveValueRef(callArgs[1]!, scope, consts);
    if (!idRef) return null;
    return {
      table: tbl.value,
      where: { _id: idRef },
      terminal: "first",
      isGet: true,
      getId: idRef,
    };
  }

  // Case B: ctx.db.query("table")...
  if (t[4]!.value !== "query") return null;
  const qClose = findMatching(t, 5, "(", ")");
  if (qClose === -1) return null;
  const qArgs = splitTopLevel(t.slice(6, qClose));
  if (qArgs.length !== 1) return null;
  const tbl = parseLiteral(qArgs[0]!, consts);
  if (!tbl || typeof tbl.value !== "string") return null;

  const chain: ParsedDbQueryChain = {
    table: tbl.value,
    terminal: "collect",
  };
  let hasTerminal = false;
  let i = qClose + 1;

  while (i < t.length) {
    if (hasTerminal) return null; // nothing allowed after terminal in this helper
    if (t[i]?.value !== "." || t[i + 1]?.kind !== "id" || t[i + 2]?.value !== "(") return null;
    const method = t[i + 1]!.value;
    const close = findMatching(t, i + 2, "(", ")");
    if (close === -1) return null;
    const callArgs = splitTopLevel(t.slice(i + 3, close));

    if (method === "withIndex") {
      if (chain.index !== undefined || callArgs.length < 1 || callArgs.length > 2) return null;
      const idx = parseLiteral(callArgs[0]!, consts);
      if (!idx || typeof idx.value !== "string") return null;
      chain.index = idx.value;
      if (callArgs.length === 2) {
        const clauses = parseIndexCallback(callArgs[1]!, scope, consts);
        if (!clauses) return null;
        if (clauses.length > 0) chain.clauses = clauses;
      }
    } else if (method === "where") {
      if (callArgs.length !== 1) return null;
      const obj = parseObjectToValueRefs(callArgs[0]!, scope, consts);
      if (!obj) return null;
      chain.where = { ...(chain.where ?? {}), ...obj };
    } else if (method === "order") {
      if (chain.order !== undefined || callArgs.length < 1 || callArgs.length > 2) return null;
      const dir = parseLiteral(callArgs[0]!, consts);
      if (!dir || (dir.value !== "asc" && dir.value !== "desc")) return null;
      chain.order = dir.value;
      if (callArgs.length === 2) {
        const f = parseLiteral(callArgs[1]!, consts);
        if (!f || typeof f.value !== "string") return null;
        chain.orderField = f.value;
      }
    } else if (method === "take") {
      if (callArgs.length !== 1) return null;
      const lim = resolveValueRef(callArgs[0]!, scope, consts);
      if (!lim) return null;
      chain.terminal = "take";
      chain.limit = lim;
      hasTerminal = true;
    } else if (method === "first" || method === "collect" || method === "count" || method === "unique") {
      if (callArgs.length !== 0) return null;
      chain.terminal = method;
      hasTerminal = true;
    } else {
      return null; // filter, withSearchIndex, paginate, etc. -> fallback to isolate
    }
    i = close + 1;
  }

  if (!hasTerminal) return null;
  return chain;
}

function parseIndexCallback(
  toks: Tok[],
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
): FastIndexClause[] | null {
  const t = unwrapParens(toks);
  let paramName: string;
  let bodyStart: number;
  if (t[0]?.value === "(" && t[1]?.kind === "id" && t[2]?.value === ")" && t[3]?.value === "=>") {
    paramName = t[1]!.value;
    bodyStart = 4;
  } else if (t[0]?.kind === "id" && t[1]?.value === "=>") {
    paramName = t[0]!.value;
    bodyStart = 2;
  } else {
    return null;
  }
  const body = unwrapParens(t.slice(bodyStart));
  if (body[0]?.kind !== "id" || body[0].value !== paramName) return null;
  const clauses: FastIndexClause[] = [];
  let i = 1;
  while (i < body.length) {
    if (body[i]?.value !== "." || body[i + 1]?.kind !== "id" || body[i + 2]?.value !== "(") return null;
    const op = body[i + 1]!.value;
    if (op !== "eq" && op !== "gt" && op !== "gte" && op !== "lt" && op !== "lte") return null;
    const close = findMatching(body, i + 2, "(", ")");
    if (close === -1) return null;
    const args = splitTopLevel(body.slice(i + 3, close));
    if (args.length !== 2) return null;
    const field = parseLiteral(args[0]!, consts);
    if (!field || typeof field.value !== "string") return null;
    const val = resolveValueRef(args[1]!, scope, consts);
    if (!val) return null;
    clauses.push({ op, field: field.value, value: val });
    i = close + 1;
  }
  return clauses;
}

function parseObjectToValueRefs(
  toks: Tok[],
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
  idVarName?: string,
): Record<string, FastValueRef> | null {
  const t = unwrapParens(toks);
  // Whole args object reference (e.g. `ctx.db.insert("messages", args)`)
  if (t.length === 1 && t[0]!.kind === "id" && scope.argsObjName && t[0]!.value === scope.argsObjName) {
    const out: Record<string, FastValueRef> = {};
    for (const k of scope.allArgNames) {
      out[k] = { kind: "arg", name: k };
    }
    return out;
  }
  // Rest object reference (e.g. `message` from `const { token, ...message } = args`)
  if (t.length === 1 && t[0]!.kind === "id" && scope.restObjName && t[0]!.value === scope.restObjName) {
    const out: Record<string, FastValueRef> = {};
    for (const k of scope.restArgNames) {
      out[k] = { kind: "arg", name: k };
    }
    return out;
  }
  if (t[0]?.value !== "{" || findMatching(t, 0, "{", "}") !== t.length - 1) return null;
  const props = splitTopLevel(t.slice(1, -1));
  const out: Record<string, FastValueRef> = {};
  for (const prop of props) {
    if (prop[0]?.value === "...") {
      if (prop.length === 2 && prop[1]!.kind === "id" && scope.restObjName && prop[1]!.value === scope.restObjName) {
        for (const k of scope.restArgNames) out[k] = { kind: "arg", name: k };
        continue;
      }
      return null;
    }
    let key: string;
    let valToks: Tok[];
    if (prop.length === 1 && prop[0]!.kind === "id") {
      key = prop[0]!.value;
      valToks = prop;
    } else if ((prop[0]?.kind === "id" || prop[0]?.kind === "str") && prop[1]?.value === ":") {
      key = prop[0]!.value;
      valToks = prop.slice(2);
    } else {
      return null;
    }
    const ref = resolveValueRef(valToks, scope, consts, idVarName);
    if (!ref) return null;
    out[key] = ref;
  }
  return out;
}

function parseMapProjection(toks: Tok[]): FastProjectionField[] | null {
  const t = unwrapParens(toks);
  // Pattern 1: ({ f1, f2: alias }) => ({ f1, f2: alias })
  // Pattern 2: (r) => ({ k1: r.f1, k2: r.f2 })   or   r => ({ ... })
  let arrowIdx = -1;
  let depth = 0;
  for (let i = 0; i < t.length; i++) {
    const tk = t[i]!;
    if (tk.kind === "punc") {
      if (tk.value === "(" || tk.value === "{" || tk.value === "[") depth++;
      else if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth--;
      else if (depth === 0 && tk.value === "=>") {
        arrowIdx = i;
        break;
      }
    }
  }
  if (arrowIdx <= 0 || arrowIdx >= t.length - 1) return null;
  const paramToks = unwrapParens(t.slice(0, arrowIdx));
  const bodyToks = unwrapParens(t.slice(arrowIdx + 1));
  if (bodyToks[0]?.value !== "{" || findMatching(bodyToks, 0, "{", "}") !== bodyToks.length - 1) return null;
  const bodyProps = splitTopLevel(bodyToks.slice(1, -1));
  if (bodyProps.length === 0) return null;

  if (paramToks.length === 1 && paramToks[0]!.kind === "id") {
    const rowVar = paramToks[0]!.value;
    const fields: FastProjectionField[] = [];
    for (const prop of bodyProps) {
      if ((prop[0]?.kind === "id" || prop[0]?.kind === "str") && prop[1]?.value === ":") {
        const val = unwrapParens(prop.slice(2));
        if (val.length === 3 && val[0]!.kind === "id" && val[0]!.value === rowVar && val[1]!.value === "." && val[2]!.kind === "id") {
          fields.push({ outKey: prop[0]!.value, sourceField: val[2]!.value });
          continue;
        }
      }
      return null;
    }
    return fields;
  }

  if (paramToks[0]?.value === "{" && findMatching(paramToks, 0, "{", "}") === paramToks.length - 1) {
    const localToSource = new Map<string, string>();
    for (const pp of splitTopLevel(paramToks.slice(1, -1))) {
      if (pp.length === 1 && pp[0]!.kind === "id") {
        localToSource.set(pp[0]!.value, pp[0]!.value);
      } else if (pp.length === 3 && pp[0]!.kind === "id" && pp[1]!.value === ":" && pp[2]!.kind === "id") {
        localToSource.set(pp[2]!.value, pp[0]!.value);
      } else {
        return null;
      }
    }
    const fields: FastProjectionField[] = [];
    for (const prop of bodyProps) {
      if (prop.length === 1 && prop[0]!.kind === "id") {
        const src = localToSource.get(prop[0]!.value);
        if (!src) return null;
        fields.push({ outKey: prop[0]!.value, sourceField: src });
      } else if ((prop[0]?.kind === "id" || prop[0]?.kind === "str") && prop[1]?.value === ":" && prop.length === 3 && prop[2]!.kind === "id") {
        const src = localToSource.get(prop[2]!.value);
        if (!src) return null;
        fields.push({ outKey: prop[0]!.value, sourceField: src });
      } else {
        return null;
      }
    }
    return fields;
  }
  return null;
}

function parseInsertCall(
  toks: Tok[],
  ctxName: string,
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
): { table: string; fields: Record<string, FastValueRef> } | null {
  let t = unwrapParens(toks);
  if (t[0]?.kind === "id" && t[0].value === "await") t = unwrapParens(t.slice(1));
  if (
    t.length < 7 ||
    t[0]!.kind !== "id" ||
    t[0]!.value !== ctxName ||
    t[1]!.value !== "." ||
    t[2]!.kind !== "id" ||
    t[2]!.value !== "db" ||
    t[3]!.value !== "." ||
    t[4]!.kind !== "id" ||
    t[4]!.value !== "insert" ||
    t[5]!.value !== "("
  ) {
    return null;
  }
  const close = findMatching(t, 5, "(", ")");
  if (close !== t.length - 1) return null;
  const callArgs = splitTopLevel(t.slice(6, close));
  if (callArgs.length !== 2) return null;
  const tbl = parseLiteral(callArgs[0]!, consts);
  if (!tbl || typeof tbl.value !== "string") return null;
  const fields = parseObjectToValueRefs(callArgs[1]!, scope, consts);
  if (!fields) return null;
  return { table: tbl.value, fields };
}

function parseRmwPatchMutation(
  stmts: Tok[][],
  ctxName: string,
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
  declaredArgs: Record<string, FastArgSpec>,
  guards: FastGuard[],
  bindings?: TrustedModuleBindings,
): FastRmwPatchPlan | null {
  if (stmts.length < 3 || stmts.length > 5) return null;
  // Stmt 0: const row = await ctx.db.query(...).withIndex(...).first()   OR   const row = await ctx.db.get(...)
  const s0 = stmts[0]!;
  if (s0[0]?.kind !== "id" || (s0[0].value !== "const" && s0[0].value !== "let") || s0[1]?.kind !== "id" || s0[2]?.value !== "=") {
    return null;
  }
  const rowVar = s0[1]!.value;
  const lookupChain = parseDbQueryChain(s0.slice(3), ctxName, scope, consts);
  if (!lookupChain || lookupChain.terminal !== "first") return null;
  const table = lookupChain.table;
  const lookup: FastRmwPatchPlan["lookup"] =
    lookupChain.isGet && lookupChain.getId
      ? { kind: "get", id: lookupChain.getId }
      : {
          kind: "indexFirst",
          ...(lookupChain.index !== undefined ? { index: lookupChain.index } : {}),
          ...(lookupChain.clauses ? { clauses: lookupChain.clauses } : {}),
          ...(lookupChain.where ? { where: lookupChain.where } : {}),
        };

  let idx = 1;
  let onMissing: FastRmwPatchPlan["onMissing"] = { kind: "throw", errorKind: "error" };

  // Optional Stmt 1: if (!row) ...
  const s1 = stmts[idx]!;
  if (s1[0]?.kind === "id" && s1[0].value === "if") {
    const condClose = findMatching(s1, 1, "(", ")");
    if (condClose === -1) return null;
    const cond = unwrapParens(s1.slice(2, condClose));
    if (!(cond.length === 2 && cond[0]!.value === "!" && cond[1]!.kind === "id" && cond[1]!.value === rowVar)) {
      return null;
    }
    let bodyToks = s1.slice(condClose + 1);
    let innerStmts: Tok[][];
    if (bodyToks[0]?.value === "{") {
      const bClose = findMatching(bodyToks, 0, "{", "}");
      if (bClose !== bodyToks.length - 1) return null;
      innerStmts = splitStatements(bodyToks.slice(1, -1));
    } else {
      innerStmts = [bodyToks];
    }
    if (innerStmts.length === 1) {
      const only = innerStmts[0]!;
      const th = parseThrowSpec(only, consts, bindings);
      if (th) {
        onMissing = { kind: "throw", ...th };
      } else if (only[0]?.kind === "id" && only[0].value === "return" && only.length === 2 && only[1]!.value === "null") {
        onMissing = { kind: "returnNull" };
      } else if (only[0]?.kind === "id" && only[0].value === "return") {
        const ins = parseInsertCall(only.slice(1), ctxName, scope, consts);
        if (!ins || ins.table !== table) return null;
        onMissing = { kind: "insert", fields: ins.fields, returnValue: { kind: "id" } };
      } else {
        return null;
      }
    } else if (innerStmts.length === 2) {
      // await ctx.db.insert(table, fields); return retVal;
      let insStmt = innerStmts[0]!;
      let insIdVar: string | undefined;
      if (
        insStmt[0]?.kind === "id" &&
        (insStmt[0].value === "const" || insStmt[0].value === "let") &&
        insStmt[1]?.kind === "id" &&
        insStmt[2]?.value === "="
      ) {
        insIdVar = insStmt[1]!.value;
        insStmt = insStmt.slice(3);
      }
      const ins = parseInsertCall(insStmt, ctxName, scope, consts);
      if (!ins || ins.table !== table) return null;
      const retStmt = innerStmts[1]!;
      if (retStmt[0]?.kind !== "id" || retStmt[0].value !== "return") return null;
      const retVal = resolveValueRef(retStmt.slice(1), scope, consts, insIdVar);
      if (!retVal) return null;
      onMissing = { kind: "insert", fields: ins.fields, returnValue: retVal };
    } else {
      return null;
    }
    idx++;
  }

  // Optional arithmetic local: const next = row.field + delta;
  const computedLocals = new Map<string, { field: string; delta: FastValueRef }>();
  while (idx < stmts.length - 2) {
    const s = stmts[idx]!;
    if (s[0]?.kind !== "id" || (s[0].value !== "const" && s[0].value !== "let") || s[1]?.kind !== "id" || s[2]?.value !== "=") {
      return null;
    }
    const localName = s[1]!.value;
    const expr = unwrapParens(s.slice(3));
    const addExpr = parseRowAddExpr(expr, rowVar, scope, consts);
    if (!addExpr) return null;
    computedLocals.set(localName, addExpr);
    idx++;
  }

  if (idx + 2 !== stmts.length) return null;

  // Patch stmt: await ctx.db.patch("table", row._id, { ... })
  let patchToks = unwrapParens(stmts[idx]!);
  if (patchToks[0]?.kind === "id" && patchToks[0].value === "await") patchToks = unwrapParens(patchToks.slice(1));
  if (
    patchToks.length < 7 ||
    patchToks[0]!.value !== ctxName ||
    patchToks[1]!.value !== "." ||
    patchToks[2]!.value !== "db" ||
    patchToks[3]!.value !== "." ||
    patchToks[4]!.value !== "patch" ||
    patchToks[5]!.value !== "("
  ) {
    return null;
  }
  const pClose = findMatching(patchToks, 5, "(", ")");
  if (pClose !== patchToks.length - 1) return null;
  const pArgs = splitTopLevel(patchToks.slice(6, pClose));
  if (pArgs.length !== 3) return null;
  const pTbl = parseLiteral(pArgs[0]!, consts);
  if (!pTbl || pTbl.value !== table) return null;
  const idArg = unwrapParens(pArgs[1]!);
  const idMatchesRow =
    idArg.length === 3 && idArg[0]!.value === rowVar && idArg[1]!.value === "." && idArg[2]!.value === "_id";
  if (!idMatchesRow) return null;

  const patchObj = unwrapParens(pArgs[2]!);
  if (patchObj[0]?.value !== "{" || findMatching(patchObj, 0, "{", "}") !== patchObj.length - 1) return null;
  const patches: Record<string, FastPatchFieldOp> = {};
  for (const prop of splitTopLevel(patchObj.slice(1, -1))) {
    let key: string;
    let valToks: Tok[];
    if (prop.length === 1 && prop[0]!.kind === "id") {
      key = prop[0]!.value;
      valToks = prop;
    } else if ((prop[0]?.kind === "id" || prop[0]?.kind === "str") && prop[1]?.value === ":") {
      key = prop[0]!.value;
      valToks = prop.slice(2);
    } else {
      return null;
    }
    if (Object.hasOwn(patches, key)) return null;
    const vt = unwrapParens(valToks);
    if (vt.length === 1 && vt[0]!.kind === "id" && computedLocals.has(vt[0]!.value)) {
      const comp = computedLocals.get(vt[0]!.value)!;
      patches[key] = { kind: "add", field: comp.field, delta: comp.delta };
      continue;
    }
    const inlineAdd = parseRowAddExpr(vt, rowVar, scope, consts);
    if (inlineAdd) {
      patches[key] = { kind: "add", field: inlineAdd.field, delta: inlineAdd.delta };
      continue;
    }
    const ref = resolveValueRef(vt, scope, consts);
    if (!ref) return null;
    patches[key] = { kind: "set", value: ref };
  }
  if (Object.keys(patches).length === 0) return null;

  // Return stmt
  const retStmt = stmts[idx + 1]!;
  if (retStmt[0]?.kind !== "id" || retStmt[0].value !== "return") return null;
  const retExpr = unwrapParens(retStmt.slice(1));
  const resolveRmwAtom = (
    toks: Tok[],
  ): FastValueRef | { kind: "rowField"; field: string } | { kind: "preRowField"; field: string } | null => {
    const u = unwrapParens(toks);
    if (u.length === 1 && u[0]!.kind === "id" && computedLocals.has(u[0]!.value)) {
      // Find which patched field has the same computed local (post-patch value)
      const comp = computedLocals.get(u[0]!.value)!;
      for (const [pk, pv] of Object.entries(patches)) {
        if (pv.kind === "add" && pv.field === comp.field && JSON.stringify(pv.delta) === JSON.stringify(comp.delta)) {
          return { kind: "rowField", field: pk };
        }
      }
      return null;
    }
    if (u.length === 3 && u[0]!.value === rowVar && u[1]!.value === "." && u[2]!.kind === "id") {
      // `row.<field>` in JS always reads the pre-patch row snapshot (ctx.db.patch does not mutate `row`).
      const fieldName = u[2]!.value;
      return Object.hasOwn(patches, fieldName)
        ? { kind: "preRowField", field: fieldName }
        : { kind: "rowField", field: fieldName };
    }
    return resolveValueRef(u, scope, consts);
  };

  let returnValue: FastRmwReturn;
  const atom = resolveRmwAtom(retExpr);
  if (atom) {
    returnValue = atom;
  } else if (retExpr[0]?.value === "{" && findMatching(retExpr, 0, "{", "}") === retExpr.length - 1) {
    const objFields: Record<
      string,
      FastValueRef | { kind: "rowField"; field: string } | { kind: "preRowField"; field: string }
    > = {};
    for (const prop of splitTopLevel(retExpr.slice(1, -1))) {
      let key: string;
      let valToks: Tok[];
      if (prop.length === 1 && prop[0]!.kind === "id") {
        key = prop[0]!.value;
        valToks = prop;
      } else if ((prop[0]?.kind === "id" || prop[0]?.kind === "str") && prop[1]?.value === ":") {
        key = prop[0]!.value;
        valToks = prop.slice(2);
      } else {
        return null;
      }
      const resolved = resolveRmwAtom(valToks);
      if (!resolved) return null;
      objFields[key] = resolved;
    }
    returnValue = { kind: "object", fields: objFields };
  } else {
    return null;
  }

  return {
    kind: "mutation",
    op: "rmw_patch",
    args: declaredArgs,
    ...(guards.length > 0 ? { guards } : {}),
    table,
    lookup,
    onMissing,
    patches,
    returnValue,
  };
}

function parseRowAddExpr(
  expr: Tok[],
  rowVar: string,
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
): { field: string; delta: FastValueRef } | null {
  // Match: row.field + deltaExpr
  if (
    expr.length >= 5 &&
    expr[0]!.kind === "id" &&
    expr[0]!.value === rowVar &&
    expr[1]!.value === "." &&
    expr[2]!.kind === "id" &&
    expr[3]!.value === "+"
  ) {
    const delta = resolveValueRef(expr.slice(4), scope, consts);
    if (delta) return { field: expr[2]!.value, delta };
  }
  return null;
}

function analyzeHandlerConfig(
  kind: "query" | "mutation",
  configToks: Tok[],
  consts: Map<string, string | number | boolean | null>,
  guardHelpers: Map<string, GuardHelperSpec>,
  bindings?: TrustedModuleBindings,
): FastPlan | null {
  const t = unwrapParens(configToks);
  if (t[0]?.value !== "{" || findMatching(t, 0, "{", "}") !== t.length - 1) return null;
  const props = splitTopLevel(t.slice(1, -1));

  let declaredArgs: Record<string, FastArgSpec> = {};
  let handlerToks: Tok[] | null = null;
  let handlerParamsToks: Tok[] | null = null;
  let handlerBodyToks: Tok[] | null = null;

  for (const prop of props) {
    if (prop.length === 0) continue;
    // Method shorthand: `async handler(ctx, args) { ... }` or `handler(ctx, args) { ... }`
    if (
      (prop[0]!.kind === "id" && prop[0]!.value === "async" && prop[1]?.kind === "id" && prop[1]!.value === "handler" && prop[2]?.value === "(") ||
      (prop[0]!.kind === "id" && prop[0]!.value === "handler" && prop[1]?.value === "(")
    ) {
      const pOpen = prop[0]!.value === "async" ? 2 : 1;
      const pClose = findMatching(prop, pOpen, "(", ")");
      if (pClose === -1 || prop[pClose + 1]?.value !== "{") return null;
      const bClose = findMatching(prop, pClose + 1, "{", "}");
      if (bClose !== prop.length - 1) return null;
      handlerParamsToks = prop.slice(pOpen + 1, pClose);
      handlerBodyToks = prop.slice(pClose + 2, bClose);
      continue;
    }

    if (prop[0]?.kind !== "id" || prop[1]?.value !== ":") return null;
    const key = prop[0]!.value;
    const val = prop.slice(2);
    if (key === "returns") {
      // Conservatively skip functions with return validators
      return null;
    }
    if (key === "args") {
      const argObj = unwrapParens(val);
      if (argObj[0]?.value !== "{" || findMatching(argObj, 0, "{", "}") !== argObj.length - 1) return null;
      const argProps = splitTopLevel(argObj.slice(1, -1));
      const parsed: Record<string, FastArgSpec> = {};
      for (const ap of argProps) {
        if (ap[0]?.kind !== "id" || ap[1]?.value !== ":") return null;
        const spec = parseValidatorSpec(ap.slice(2), bindings);
        if (!spec) return null;
        parsed[ap[0]!.value] = spec;
      }
      declaredArgs = parsed;
    } else if (key === "handler") {
      handlerToks = val;
    } else {
      return null;
    }
  }

  if (handlerToks && !handlerBodyToks) {
    let h = unwrapParens(handlerToks);
    if (h[0]?.kind === "id" && h[0].value === "async") h = h.slice(1);
    if (h[0]?.kind === "id" && h[0].value === "function") {
      let pOpen = 1;
      if (h[pOpen]?.kind === "id") pOpen++;
      const pClose = findMatching(h, pOpen, "(", ")");
      if (pClose === -1 || h[pClose + 1]?.value !== "{") return null;
      const bClose = findMatching(h, pClose + 1, "{", "}");
      if (bClose !== h.length - 1) return null;
      handlerParamsToks = h.slice(pOpen + 1, pClose);
      handlerBodyToks = h.slice(pClose + 2, bClose);
    } else if (h[0]?.value === "(") {
      const pClose = findMatching(h, 0, "(", ")");
      if (pClose === -1 || h[pClose + 1]?.value !== "=>") return null;
      handlerParamsToks = h.slice(1, pClose);
      const rest = h.slice(pClose + 2);
      if (rest[0]?.value === "{") {
        const bClose = findMatching(rest, 0, "{", "}");
        if (bClose !== rest.length - 1) return null;
        handlerBodyToks = rest.slice(1, bClose);
      } else {
        // Expression arrow: synthesize `return <expr>`
        handlerBodyToks = [{ kind: "id", value: "return" }, ...rest];
      }
    } else {
      return null;
    }
  }

  if (!handlerParamsToks || !handlerBodyToks) return null;

  // Reject any nondeterministic or forbidden identifier inside handler body
  for (let i = 0; i < handlerBodyToks.length; i++) {
    const tk = handlerBodyToks[i]!;
    if (tk.kind === "id") {
      if (
        tk.value === "Date" ||
        tk.value === "Math" ||
        tk.value === "crypto" ||
        tk.value === "performance" ||
        tk.value === "fetch" ||
        tk.value === "console" ||
        tk.value === "eval" ||
        tk.value === "Function" ||
        tk.value === "for" ||
        tk.value === "while" ||
        tk.value === "try" ||
        tk.value === "catch"
      ) {
        return null;
      }
    }
  }

  const params = splitTopLevel(handlerParamsToks);
  if (params.length < 1 || params.length > 2) return null;
  if (params[0]!.length !== 1 || params[0]![0]!.kind !== "id") return null;
  const ctxName = params[0]![0]!.value;
  let scope = parseDestructureBinding(params[1] ?? [], declaredArgs, consts);
  if (!scope) return null;

  const stmts = splitStatements(handlerBodyToks);
  if (stmts.length === 0) return null;

  let stmtIdx = 0;
  // Allow leading destructuring: `const { token, ...message } = args;`
  if (
    scope.argsObjName &&
    stmts[stmtIdx] &&
    stmts[stmtIdx]![0]?.kind === "id" &&
    stmts[stmtIdx]![0]!.value === "const" &&
    stmts[stmtIdx]![1]?.value === "{"
  ) {
    const s = stmts[stmtIdx]!;
    const close = findMatching(s, 1, "{", "}");
    if (close !== -1 && s[close + 1]?.value === "=" && s.length === close + 3 && s[close + 2]?.value === scope.argsObjName) {
      const innerScope = parseDestructureBinding(s.slice(1, close + 1), declaredArgs, consts);
      if (innerScope) {
        scope = { ...innerScope, argsObjName: scope.argsObjName };
        stmtIdx++;
      }
    }
  }

  // Parse leading guards
  const guards: FastGuard[] = [];
  while (stmtIdx < stmts.length) {
    const s = stmts[stmtIdx]!;
    // Inline guard: if (token !== "...") throw ...
    const inlineGuard = parseSimpleGuardStmt(s, ctxName, consts, bindings);
    if (inlineGuard) {
      const lhsRef = resolveValueRef(inlineGuard.lhsToks, scope, consts);
      // Bail out if the guarded arg has a destructured or nullish default (e.g. `const { a = 1 } = args`)
      if (!lhsRef || lhsRef.kind !== "arg" || lhsRef.defaultValue !== undefined) return null;
      if (inlineGuard.envKey !== undefined) {
        guards.push({
          kind: "argEqEnv",
          arg: lhsRef.name,
          envKey: inlineGuard.envKey,
          errorKind: inlineGuard.errorKind,
          ...(inlineGuard.errorMessage !== undefined ? { errorMessage: inlineGuard.errorMessage } : {}),
          ...(inlineGuard.errorCode !== undefined ? { errorCode: inlineGuard.errorCode } : {}),
        });
      } else if (inlineGuard.literal !== undefined) {
        guards.push({
          kind: "argEq",
          arg: lhsRef.name,
          literal: inlineGuard.literal,
          errorKind: inlineGuard.errorKind,
          ...(inlineGuard.errorMessage !== undefined ? { errorMessage: inlineGuard.errorMessage } : {}),
          ...(inlineGuard.errorCode !== undefined ? { errorCode: inlineGuard.errorCode } : {}),
        });
      } else {
        return null;
      }
      stmtIdx++;
      continue;
    }

    // Helper guard call: member(token) or member(ctx, token)
    if (s[0]?.kind === "id" && guardHelpers.has(s[0]!.value) && s[1]?.value === "(") {
      const close = findMatching(s, 1, "(", ")");
      if (close === s.length - 1) {
        const helper = guardHelpers.get(s[0]!.value)!;
        const callArgs = splitTopLevel(s.slice(2, close));
        if (helper.ctxParamIdx !== -1) {
          if (callArgs.length !== 2) return null;
          if (callArgs[helper.ctxParamIdx]!.length !== 1 || callArgs[helper.ctxParamIdx]![0]!.value !== ctxName) {
            return null;
          }
        } else if (callArgs.length !== 1) {
          return null;
        }
        const argToks = callArgs[helper.paramIdx];
        if (!argToks) return null;
        const argRef = resolveValueRef(argToks, scope, consts);
        // Bail out if the guarded arg has a destructured or nullish default
        if (!argRef || argRef.kind !== "arg" || argRef.defaultValue !== undefined) return null;
        if (helper.envKey !== undefined) {
          guards.push({
            kind: "argEqEnv",
            arg: argRef.name,
            envKey: helper.envKey,
            errorKind: helper.errorKind,
            ...(helper.errorMessage !== undefined ? { errorMessage: helper.errorMessage } : {}),
            ...(helper.errorCode !== undefined ? { errorCode: helper.errorCode } : {}),
          });
        } else if (helper.literal !== undefined) {
          guards.push({
            kind: "argEq",
            arg: argRef.name,
            literal: helper.literal,
            errorKind: helper.errorKind,
            ...(helper.errorMessage !== undefined ? { errorMessage: helper.errorMessage } : {}),
            ...(helper.errorCode !== undefined ? { errorCode: helper.errorCode } : {}),
          });
        } else {
          return null;
        }
        stmtIdx++;
        continue;
      }
    }
    break;
  }

  const remaining = stmts.slice(stmtIdx);
  if (remaining.length === 0) return null;

  // Reject any ctx.<non-db> access in remaining statements
  for (const s of remaining) {
    for (let i = 0; i < s.length - 2; i++) {
      if (s[i]!.kind === "id" && s[i]!.value === ctxName && s[i + 1]!.value === "." && s[i + 2]!.value !== "db") {
        return null;
      }
    }
  }

  if (kind === "query") {
    return analyzeQueryBody(remaining, ctxName, scope, consts, declaredArgs, guards);
  }
  return analyzeMutationBody(remaining, ctxName, scope, consts, declaredArgs, guards, bindings);
}

function analyzeQueryBody(
  stmts: Tok[][],
  ctxName: string,
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
  declaredArgs: Record<string, FastArgSpec>,
  guards: FastGuard[],
): FastQueryPlan | null {
  // Pattern 1: single `return <chain>` OR `return (await <chain>).length` OR `return (await <chain>).map(...)`
  if (stmts.length === 1) {
    const s = stmts[0]!;
    if (s[0]?.kind !== "id" || s[0].value !== "return") return null;
    const expr = unwrapParens(s.slice(1));
    // Direct chain
    const direct = parseDbQueryChain(expr, ctxName, scope, consts);
    if (direct) {
      return buildFastQueryPlan(declaredArgs, guards, direct);
    }
    // (await <chain>).length
    if (expr.length >= 4 && expr[expr.length - 2]?.value === "." && expr[expr.length - 1]?.value === "length") {
      const inner = parseDbQueryChain(expr.slice(0, -2), ctxName, scope, consts);
      if (inner && inner.terminal === "collect") {
        return buildFastQueryPlan(declaredArgs, guards, { ...inner, terminal: "count" }, { countFromCollect: true });
      }
    }
    // (await <chain>).map(...)
    const mapIdx = findTrailingMethodCall(expr, "map");
    if (mapIdx !== -1) {
      const close = findMatching(expr, mapIdx + 2, "(", ")");
      if (close === expr.length - 1) {
        const inner = parseDbQueryChain(expr.slice(0, mapIdx), ctxName, scope, consts);
        const proj = parseMapProjection(expr.slice(mapIdx + 3, close));
        if (inner && (inner.terminal === "take" || inner.terminal === "collect") && proj) {
          return buildFastQueryPlan(declaredArgs, guards, inner, { projection: proj });
        }
      }
    }
    return null;
  }

  // Pattern 2: `const rows = await <chain>; return <rows | rows.length | rows.map(...) | row?.field ?? def>;`
  if (stmts.length === 2) {
    const s0 = stmts[0]!;
    const s1 = stmts[1]!;
    if (s0[0]?.kind !== "id" || (s0[0].value !== "const" && s0[0].value !== "let") || s0[1]?.kind !== "id" || s0[2]?.value !== "=") {
      return null;
    }
    const varName = s0[1]!.value;
    const chain = parseDbQueryChain(s0.slice(3), ctxName, scope, consts);
    if (!chain) return null;
    if (s1[0]?.kind !== "id" || s1[0].value !== "return") return null;
    const ret = unwrapParens(s1.slice(1));

    // `return rows;`
    if (ret.length === 1 && ret[0]!.kind === "id" && ret[0]!.value === varName) {
      return buildFastQueryPlan(declaredArgs, guards, chain);
    }
    // `return rows.length;` when terminal === "collect"
    if (
      chain.terminal === "collect" &&
      ret.length === 3 &&
      ret[0]!.kind === "id" &&
      ret[0]!.value === varName &&
      ret[1]!.value === "." &&
      ret[2]!.value === "length"
    ) {
      return buildFastQueryPlan(declaredArgs, guards, { ...chain, terminal: "count" }, { countFromCollect: true });
    }
    // `return rows.map(...)`
    if (
      (chain.terminal === "take" || chain.terminal === "collect") &&
      ret[0]?.kind === "id" &&
      ret[0].value === varName &&
      ret[1]?.value === "." &&
      ret[2]?.value === "map" &&
      ret[3]?.value === "("
    ) {
      const close = findMatching(ret, 3, "(", ")");
      if (close === ret.length - 1) {
        const proj = parseMapProjection(ret.slice(4, close));
        if (proj) return buildFastQueryPlan(declaredArgs, guards, chain, { projection: proj });
      }
    }
    // `return row?.field ?? defaultLiteral` OR `return row ? row.field : defaultLiteral`
    if (chain.terminal === "first" || chain.terminal === "unique") {
      if (
        ret.length >= 5 &&
        ret[0]!.kind === "id" &&
        ret[0]!.value === varName &&
        ret[1]!.value === "?." &&
        ret[2]!.kind === "id" &&
        ret[3]!.value === "??"
      ) {
        const def = parseLiteral(ret.slice(4), consts);
        if (def) {
          return buildFastQueryPlan(declaredArgs, guards, chain, {
            fieldExtract: { field: ret[2]!.value, defaultValue: def.value, mode: "nullish" },
          });
        }
      }
      if (
        ret.length >= 7 &&
        ret[0]!.kind === "id" &&
        ret[0]!.value === varName &&
        ret[1]!.value === "?" &&
        ret[2]!.kind === "id" &&
        ret[2]!.value === varName &&
        ret[3]!.value === "." &&
        ret[4]!.kind === "id" &&
        ret[5]!.value === ":"
      ) {
        const def = parseLiteral(ret.slice(6), consts);
        if (def) {
          return buildFastQueryPlan(declaredArgs, guards, chain, {
            fieldExtract: { field: ret[4]!.value, defaultValue: def.value, mode: "rowExists" },
          });
        }
      }
    }
  }
  return null;
}

function findTrailingMethodCall(expr: Tok[], method: string): number {
  let depth = 0;
  for (let i = expr.length - 1; i >= 2; i--) {
    const tk = expr[i]!;
    if (tk.kind === "punc") {
      if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth++;
      else if (tk.value === "(" || tk.value === "{" || tk.value === "[") {
        depth--;
        if (depth === 0 && expr[i - 1]?.kind === "id" && expr[i - 1]!.value === method && expr[i - 2]?.value === ".") {
          return i - 2;
        }
      }
    }
  }
  return -1;
}

function buildFastQueryPlan(
  args: Record<string, FastArgSpec>,
  guards: FastGuard[],
  chain: ParsedDbQueryChain,
  extra?: {
    projection?: FastProjectionField[];
    countFromCollect?: boolean;
    fieldExtract?: {
    field: string;
    defaultValue: string | number | boolean | null;
    mode?: "nullish" | "rowExists";
  };
  },
): FastQueryPlan {
  return {
    kind: "query",
    args,
    ...(guards.length > 0 ? { guards } : {}),
    table: chain.table,
    ...(chain.index !== undefined ? { index: chain.index } : {}),
    ...(chain.clauses ? { clauses: chain.clauses } : {}),
    ...(chain.where ? { where: chain.where } : {}),
    ...(chain.order ? { order: chain.order } : {}),
    ...(chain.orderField ? { orderField: chain.orderField } : {}),
    terminal: chain.terminal,
    ...(chain.limit ? { limit: chain.limit } : {}),
    ...(extra?.projection ? { projection: extra.projection } : {}),
    ...(extra?.countFromCollect ? { countFromCollect: true } : {}),
    ...(extra?.fieldExtract ? { fieldExtract: extra.fieldExtract } : {}),
  };
}

function analyzeMutationBody(
  stmts: Tok[][],
  ctxName: string,
  scope: ArgScope,
  consts: Map<string, string | number | boolean | null>,
  declaredArgs: Record<string, FastArgSpec>,
  guards: FastGuard[],
  bindings?: TrustedModuleBindings,
): FastInsertPlan | FastRmwPatchPlan | null {
  // Pattern 1: single `return await ctx.db.insert("table", { ... })`
  if (stmts.length === 1) {
    const s = stmts[0]!;
    if (s[0]?.kind === "id" && s[0].value === "return") {
      const ins = parseInsertCall(s.slice(1), ctxName, scope, consts);
      if (ins) {
        return {
          kind: "mutation",
          op: "insert",
          args: declaredArgs,
          ...(guards.length > 0 ? { guards } : {}),
          table: ins.table,
          fields: ins.fields,
          returnValue: { kind: "id" },
        };
      }
    }
    // Void insert: `await ctx.db.insert("table", { ... });`
    const ins = parseInsertCall(s, ctxName, scope, consts);
    if (ins) {
      return {
        kind: "mutation",
        op: "insert",
        args: declaredArgs,
        ...(guards.length > 0 ? { guards } : {}),
        table: ins.table,
        fields: ins.fields,
        returnValue: { kind: "literal", value: null },
      };
    }
    return null;
  }

  // Pattern 2: `[const id =] await ctx.db.insert("table", doc); return <ret>;`
  if (stmts.length === 2) {
    let s0 = stmts[0]!;
    let idVar: string | undefined;
    if (s0[0]?.kind === "id" && (s0[0].value === "const" || s0[0].value === "let") && s0[1]?.kind === "id" && s0[2]?.value === "=") {
      idVar = s0[1]!.value;
      s0 = s0.slice(3);
    }
    const ins = parseInsertCall(s0, ctxName, scope, consts);
    if (ins) {
      const s1 = stmts[1]!;
      if (s1[0]?.kind !== "id" || s1[0].value !== "return") return null;
      const retToks = unwrapParens(s1.slice(1));
      const ref = resolveValueRef(retToks, scope, consts, idVar);
      if (ref) {
        return {
          kind: "mutation",
          op: "insert",
          args: declaredArgs,
          ...(guards.length > 0 ? { guards } : {}),
          table: ins.table,
          fields: ins.fields,
          returnValue: ref,
        };
      }
      const objRef = parseObjectToValueRefs(retToks, scope, consts, idVar);
      if (objRef) {
        return {
          kind: "mutation",
          op: "insert",
          args: declaredArgs,
          ...(guards.length > 0 ? { guards } : {}),
          table: ins.table,
          fields: ins.fields,
          returnValue: { kind: "object", fields: objRef },
        };
      }
      return null;
    }
  }

  // Pattern 3: RMW counter/patch mutation
  return parseRmwPatchMutation(stmts, ctxName, scope, consts, declaredArgs, guards, bindings);
}

function collectPatternIdentifiers(toks: Tok[], out: Set<string>): void {
  if (toks.length === 0) return;
  const t = unwrapParens(toks);
  if (t.length === 1 && t[0]!.kind === "id") {
    out.add(t[0]!.value);
    return;
  }
  if (t[0]?.value === "{" && findMatching(t, 0, "{", "}") === t.length - 1) {
    for (const part of splitTopLevel(t.slice(1, -1))) {
      if (part[0]?.value === "..." && part[1]?.kind === "id") {
        out.add(part[1]!.value);
      } else if (part.length >= 3 && (part[0]?.kind === "id" || part[0]?.kind === "str") && part[1]?.value === ":") {
        let end = part.length;
        for (let k = 2; k < part.length; k++) {
          if (part[k]!.value === "=") {
            end = k;
            break;
          }
        }
        collectPatternIdentifiers(part.slice(2, end), out);
      } else if (part[0]?.kind === "id") {
        out.add(part[0]!.value);
      }
    }
    return;
  }
  if (t[0]?.value === "[" && findMatching(t, 0, "[", "]") === t.length - 1) {
    for (const part of splitTopLevel(t.slice(1, -1))) {
      if (part[0]?.value === "..." && part[1]?.kind === "id") {
        out.add(part[1]!.value);
      } else {
        let end = part.length;
        for (let k = 0; k < part.length; k++) {
          if (part[k]!.value === "=") {
            end = k;
            break;
          }
        }
        collectPatternIdentifiers(part.slice(0, end), out);
      }
    }
  }
}

async function resolveTrustedLocalBuilderExports(
  spec: string,
  fromFilePath: string,
): Promise<Map<string, "query" | "mutation"> | null> {
  if (!spec.startsWith("./") && !spec.startsWith("../")) return null;
  const resolved = resolveLocalModulePath(fromFilePath, spec);
  if (!resolved) return null;
  let rawSrc: string;
  try {
    rawSrc = readFileSync(resolved, "utf8");
  } catch {
    return null;
  }
  const loader: "ts" | "tsx" | "js" = resolved.endsWith(".tsx")
    ? "tsx"
    : resolved.endsWith(".ts") || resolved.endsWith(".mts") || resolved.endsWith(".cts")
      ? "ts"
      : "js";
  const { transform } = await loadEsbuild();
  let jsCode: string;
  try {
    jsCode = (await transform(rawSrc, { loader, format: "esm", target: "es2022" })).code;
  } catch {
    return null;
  }

  const toks = tokenizeJs(jsCode);
  const createFns = new Set<string>();
  const trustedNamespaces = new Set<string>();
  const directBuilders = new Map<string, "query" | "mutation">();
  const builderObjects = new Set<string>();
  const localVerified = new Map<string, "query" | "mutation">();
  const exported = new Map<string, "query" | "mutation">();
  const tainted = new Set<string>();

  const builderKind = (name: string): "query" | "mutation" | null => {
    if (name === "query" || name === "internalQuery") return "query";
    if (name === "mutation" || name === "internalMutation") return "mutation";
    return null;
  };

  // Detect any reassignment or property mutation anywhere in the file so wrappers/monkey-patches fail closed.
  for (let i = 0; i < toks.length; i++) {
    const tk = toks[i]!;
    if (tk.kind === "id" && toks[i + 1]?.value === "=") {
      const prev = toks[i - 1];
      if (!(prev?.kind === "id" && prev.value === "const")) {
        tainted.add(tk.value);
      }
    }
    if (tk.kind === "id" && toks[i + 1]?.value === "." && toks[i + 2]?.kind === "id" && toks[i + 3]?.value === "=") {
      tainted.add(tk.value);
    }
  }

  let depth = 0;
  for (let i = 0; i < toks.length; i++) {
    const tk = toks[i]!;
    if (tk.kind === "punc") {
      if (tk.value === "(" || tk.value === "{" || tk.value === "[") depth++;
      else if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth--;
      continue;
    }
    if (depth !== 0) continue;

    if (tk.kind === "id" && tk.value === "import") {
      let fromIdx = -1;
      let d = 0;
      for (let j = i + 1; j < toks.length; j++) {
        const cur = toks[j]!;
        if (cur.kind === "punc") {
          if (cur.value === "(" || cur.value === "{" || cur.value === "[") d++;
          else if (cur.value === ")" || cur.value === "}" || cur.value === "]") d--;
          else if (d === 0 && cur.value === ";") break;
        } else if (d === 0 && cur.kind === "id" && cur.value === "from") {
          fromIdx = j;
          break;
        }
      }
      if (fromIdx === -1 || toks[fromIdx + 1]?.kind !== "str") continue;
      const modSpec = toks[fromIdx + 1]!.value;
      if (TRUSTED_BUILDER_MODULES.has(modSpec)) {
        const clause = toks.slice(i + 1, fromIdx);
        let c = 0;
        if (clause[c]?.kind === "id" && clause[c + 1]?.value === ",") c += 2;
        if (clause[c]?.value === "*" && clause[c + 1]?.value === "as" && clause[c + 2]?.kind === "id") {
          trustedNamespaces.add(clause[c + 2]!.value);
        } else if (clause[c]?.value === "{") {
          const close = findMatching(clause, c, "{", "}");
          if (close !== -1) {
            for (const sp of splitTopLevel(clause.slice(c + 1, close))) {
              const orig = sp.length === 1 ? sp[0]?.value : sp.length === 3 && sp[1]?.value === "as" ? sp[0]?.value : null;
              const local = sp.length === 1 ? sp[0]?.value : sp.length === 3 && sp[1]?.value === "as" ? sp[2]?.value : null;
              if (!orig || !local) continue;
              if (orig === "createFunctionBuilders") createFns.add(local);
              else {
                const k = builderKind(orig);
                if (k) directBuilders.set(local, k);
              }
            }
          }
        }
      }
      i = fromIdx + 1;
      continue;
    }

    if (tk.kind === "id" && (tk.value === "let" || tk.value === "var" || tk.value === "function" || tk.value === "class")) {
      if (toks[i + 1]?.kind === "id") tainted.add(toks[i + 1]!.value);
      continue;
    }

    const isExportConst = tk.kind === "id" && tk.value === "export" && toks[i + 1]?.kind === "id" && toks[i + 1]!.value === "const";
    const isPlainConst = tk.kind === "id" && tk.value === "const" && !(toks[i - 1]?.kind === "id" && toks[i - 1]!.value === "export");
    if (isExportConst || isPlainConst) {
      const constIdx = isExportConst ? i + 1 : i;
      const nameTok = toks[constIdx + 1];
      if (nameTok?.kind === "id" && toks[constIdx + 2]?.value === "=") {
        const rhsStart = constIdx + 3;
        let rhsEnd = rhsStart;
        let d = 0;
        while (rhsEnd < toks.length) {
          const cur = toks[rhsEnd]!;
          if (cur.kind === "punc") {
            if (cur.value === "(" || cur.value === "{" || cur.value === "[") d++;
            else if (cur.value === ")" || cur.value === "}" || cur.value === "]") d--;
            else if (d === 0 && (cur.value === ";" || cur.value === ",")) break;
          } else if (
            d === 0 &&
            rhsEnd > rhsStart &&
            cur.kind === "id" &&
            (cur.value === "export" || cur.value === "const" || cur.value === "let" || cur.value === "var" || cur.value === "import")
          ) {
            break;
          }
          rhsEnd++;
        }
        const rhs = toks.slice(rhsStart, rhsEnd);
        const varName = nameTok.value;
        const isZeroArgFactory =
          (rhs.length === 3 &&
            rhs[0]!.kind === "id" &&
            createFns.has(rhs[0]!.value) &&
            !tainted.has(rhs[0]!.value) &&
            rhs[1]!.value === "(" &&
            rhs[2]!.value === ")") ||
          (rhs.length === 5 &&
            rhs[0]!.kind === "id" &&
            trustedNamespaces.has(rhs[0]!.value) &&
            !tainted.has(rhs[0]!.value) &&
            rhs[1]!.value === "." &&
            rhs[2]!.kind === "id" &&
            rhs[2]!.value === "createFunctionBuilders" &&
            rhs[3]!.value === "(" &&
            rhs[4]!.value === ")");

        const isMemberBuilder =
          rhs.length === 3 &&
          rhs[0]!.kind === "id" &&
          (builderObjects.has(rhs[0]!.value) || trustedNamespaces.has(rhs[0]!.value)) &&
          !tainted.has(rhs[0]!.value) &&
          rhs[1]!.value === "." &&
          rhs[2]!.kind === "id" &&
          builderKind(rhs[2]!.value) !== null;

        const isDirectAlias =
          rhs.length === 1 &&
          rhs[0]!.kind === "id" &&
          !tainted.has(rhs[0]!.value) &&
          (directBuilders.has(rhs[0]!.value) || localVerified.has(rhs[0]!.value));

        if (!tainted.has(varName)) {
          if (isZeroArgFactory) {
            builderObjects.add(varName);
          } else if (isMemberBuilder) {
            const k = builderKind(rhs[2]!.value)!;
            localVerified.set(varName, k);
            if (isExportConst) exported.set(varName, k);
          } else if (isDirectAlias) {
            const k = (directBuilders.get(rhs[0]!.value) ?? localVerified.get(rhs[0]!.value))!;
            localVerified.set(varName, k);
            if (isExportConst) exported.set(varName, k);
          } else {
            tainted.add(varName);
          }
        }
        i = rhsEnd > constIdx ? rhsEnd - 1 : i;
      }
      continue;
    }

    if (tk.kind === "id" && tk.value === "export" && toks[i + 1]?.value === "{") {
      const close = findMatching(toks, i + 1, "{", "}");
      if (close !== -1) {
        const isReexport = toks[close + 1]?.kind === "id" && toks[close + 1]!.value === "from" && toks[close + 2]?.kind === "str";
        const fromMod = isReexport ? toks[close + 2]!.value : null;
        for (const sp of splitTopLevel(toks.slice(i + 2, close))) {
          const orig = sp.length === 1 ? sp[0]?.value : sp.length === 3 && sp[1]?.value === "as" ? sp[0]?.value : null;
          const exp = sp.length === 1 ? sp[0]?.value : sp.length === 3 && sp[1]?.value === "as" ? sp[2]?.value : null;
          if (!orig || !exp) continue;
          if (fromMod) {
            if (TRUSTED_BUILDER_MODULES.has(fromMod)) {
              const k = builderKind(orig);
              if (k) exported.set(exp, k);
            }
          } else if (!tainted.has(orig)) {
            const k = localVerified.get(orig) ?? directBuilders.get(orig);
            if (k) exported.set(exp, k);
          }
        }
        i = isReexport ? close + 2 : close;
      }
    }
  }

  return exported.size > 0 ? exported : null;
}

async function collectTrustedBindings(toks: Tok[], sourceFilePath?: string): Promise<TrustedModuleBindings> {
  const directBuilders = new Map<string, "query" | "mutation">();
  const builderNamespaces = new Set<string>();
  const appErrorNames = new Set<string>();
  const appErrorNamespaces = new Set<string>();
  const validatorNames = new Set<string>();
  const validatorNamespaces = new Set<string>();
  const localDeclared = new Set<string>();

  let depth = 0;
  for (let i = 0; i < toks.length; i++) {
    const tk = toks[i]!;
    if (tk.kind === "punc") {
      if (tk.value === "(" || tk.value === "{" || tk.value === "[") depth++;
      else if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth--;
      continue;
    }
    if (depth !== 0) continue;

    // Parse top-level `import ... from "..."`
    if (tk.kind === "id" && tk.value === "import") {
      // Side-effect import `import "mod"` or dynamic `import(...)`
      if (toks[i + 1]?.kind === "str" || toks[i + 1]?.value === "(") continue;
      // Find `from` at depth 0
      let fromIdx = -1;
      let d = 0;
      for (let j = i + 1; j < toks.length; j++) {
        const cur = toks[j]!;
        if (cur.kind === "punc") {
          if (cur.value === "(" || cur.value === "{" || cur.value === "[") d++;
          else if (cur.value === ")" || cur.value === "}" || cur.value === "]") d--;
          else if (d === 0 && cur.value === ";") break;
        } else if (d === 0 && cur.kind === "id" && cur.value === "from") {
          fromIdx = j;
          break;
        }
      }
      if (fromIdx === -1 || toks[fromIdx + 1]?.kind !== "str") continue;
      const spec = toks[fromIdx + 1]!.value;
      const isBuilderMod = TRUSTED_BUILDER_MODULES.has(spec);
      const isValidatorMod = TRUSTED_VALIDATOR_MODULES.has(spec);
      const localVerifiedExports =
        !isBuilderMod && sourceFilePath && (spec.startsWith("./") || spec.startsWith("../"))
          ? await resolveTrustedLocalBuilderExports(spec, sourceFilePath)
          : null;
      if (isBuilderMod || isValidatorMod || localVerifiedExports) {
        const clause = toks.slice(i + 1, fromIdx);
        let c = 0;
        // Skip optional default import (`import def, ...`)
        if (clause[c]?.kind === "id" && clause[c + 1]?.value === ",") {
          c += 2;
        }
        // Namespace import: `* as ns`
        if (
          clause[c]?.value === "*" &&
          clause[c + 1]?.kind === "id" &&
          clause[c + 1]!.value === "as" &&
          clause[c + 2]?.kind === "id"
        ) {
          const ns = clause[c + 2]!.value;
          if (isBuilderMod) {
            builderNamespaces.add(ns);
            appErrorNamespaces.add(ns);
          } else if (
            localVerifiedExports &&
            localVerifiedExports.get("query") === "query" &&
            localVerifiedExports.get("mutation") === "mutation"
          ) {
            builderNamespaces.add(ns);
          }
          if (isValidatorMod) {
            validatorNamespaces.add(ns);
          }
        } else if (clause[c]?.value === "{") {
          const close = findMatching(clause, c, "{", "}");
          if (close !== -1) {
            for (const sp of splitTopLevel(clause.slice(c + 1, close))) {
              let orig: string | null = null;
              let local: string | null = null;
              if (sp.length === 1 && sp[0]!.kind === "id") {
                orig = sp[0]!.value;
                local = sp[0]!.value;
              } else if (
                sp.length === 3 &&
                (sp[0]!.kind === "id" || sp[0]!.kind === "str") &&
                sp[1]!.kind === "id" &&
                sp[1]!.value === "as" &&
                sp[2]!.kind === "id"
              ) {
                orig = sp[0]!.value;
                local = sp[2]!.value;
              }
              if (!orig || !local) continue;
              if (isBuilderMod) {
                if (orig === "query" || orig === "internalQuery") {
                  directBuilders.set(local, "query");
                } else if (orig === "mutation" || orig === "internalMutation") {
                  directBuilders.set(local, "mutation");
                } else if (orig === "AppError") {
                  appErrorNames.add(local);
                }
              } else if (localVerifiedExports) {
                const verifiedKind = localVerifiedExports.get(orig);
                if (verifiedKind) {
                  directBuilders.set(local, verifiedKind);
                }
              }
              if (isValidatorMod && orig === "v") {
                validatorNames.add(local);
              }
            }
          }
        }
      }
      i = fromIdx + 1;
      continue;
    }

    // Track top-level local declarations so shadowed variables can never be mistaken for trusted imports
    if (tk.kind === "id" && (tk.value === "const" || tk.value === "let" || tk.value === "var")) {
      let j = i + 1;
      let d = 0;
      let lhsStart = j;
      while (j < toks.length) {
        const cur = toks[j]!;
        if (cur.kind === "punc") {
          if (cur.value === "(" || cur.value === "{" || cur.value === "[") d++;
          else if (cur.value === ")" || cur.value === "}" || cur.value === "]") d--;
          else if (d === 0 && cur.value === "=") {
            collectPatternIdentifiers(toks.slice(lhsStart, j), localDeclared);
            // Skip initializer until `,` or `;` at depth 0
            j++;
            while (j < toks.length) {
              const initTok = toks[j]!;
              if (initTok.kind === "punc") {
                if (initTok.value === "(" || initTok.value === "{" || initTok.value === "[") d++;
                else if (initTok.value === ")" || initTok.value === "}" || initTok.value === "]") d--;
                else if (d === 0 && (initTok.value === "," || initTok.value === ";")) break;
              }
              j++;
            }
            if (toks[j]?.value === ",") {
              lhsStart = j + 1;
              j++;
              continue;
            }
            break;
          } else if (d === 0 && cur.value === ";") {
            collectPatternIdentifiers(toks.slice(lhsStart, j), localDeclared);
            break;
          } else if (d === 0 && cur.value === ",") {
            collectPatternIdentifiers(toks.slice(lhsStart, j), localDeclared);
            lhsStart = j + 1;
          }
        }
        j++;
      }
      continue;
    }
    if (tk.kind === "id" && (tk.value === "function" || tk.value === "class")) {
      let nameIdx = i + 1;
      if (tk.value === "function" && toks[nameIdx]?.value === "*") nameIdx++;
      if (toks[nameIdx]?.kind === "id") {
        localDeclared.add(toks[nameIdx]!.value);
      }
    }
  }

  // Remove any shadowed local bindings from trusted imports
  for (const name of localDeclared) {
    directBuilders.delete(name);
    builderNamespaces.delete(name);
    appErrorNames.delete(name);
    appErrorNamespaces.delete(name);
    validatorNames.delete(name);
    validatorNamespaces.delete(name);
  }

  return {
    directBuilders,
    builderNamespaces,
    appErrorNames,
    appErrorNamespaces,
    validatorNames,
    validatorNamespaces,
  };
}

/**
 * Conservatively extract declarative fast-execution plans from a single module's
 * TypeScript/JavaScript source. Any non-trivial handler is skipped cleanly.
 */
export async function extractFastPlansFromSource(
  sourceCode: string,
  modulePath: string,
  loader: "ts" | "tsx" | "js" = "ts",
  sourceFilePath?: string,
): Promise<Record<string, FastPlan>> {
  const { transform } = await loadEsbuild();
  let jsCode: string;
  try {
    const transformed = await transform(sourceCode, {
      loader,
      format: "esm",
      target: "es2022",
    });
    jsCode = transformed.code;
  } catch {
    return {};
  }

  const toks = tokenizeJs(jsCode);
  const bindings = await collectTrustedBindings(toks, sourceFilePath);
  const consts = new Map<string, string | number | boolean | null>();
  const guardHelpers = new Map<string, GuardHelperSpec>();
  const exportedLocals = new Map<string, string>(); // localName -> exportedName
  const plans: Record<string, FastPlan> = {};

  // Pass 1: Collect top-level literal constants, simple guard helpers, and export lists
  let depth = 0;
  for (let i = 0; i < toks.length; i++) {
    const tk = toks[i]!;
    if (tk.kind === "punc") {
      if (tk.value === "(" || tk.value === "{" || tk.value === "[") depth++;
      else if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth--;
      continue;
    }
    if (depth !== 0) continue;

    // Top-level `export { a, b as c };` (emitted by esbuild for `export const ...`)
    if (tk.kind === "id" && tk.value === "export" && toks[i + 1]?.value === "{") {
      const close = findMatching(toks, i + 1, "{", "}");
      if (close !== -1) {
        // Ignore re-exports `export { a } from "..."`
        if (toks[close + 1]?.kind === "id" && toks[close + 1]!.value === "from") {
          continue;
        }
        const specs = splitTopLevel(toks.slice(i + 2, close));
        for (const sp of specs) {
          if (sp.length === 1 && sp[0]!.kind === "id") {
            exportedLocals.set(sp[0]!.value, sp[0]!.value);
          } else if (sp.length === 3 && sp[0]!.kind === "id" && sp[1]!.kind === "id" && sp[1]!.value === "as" && sp[2]!.kind === "id") {
            exportedLocals.set(sp[0]!.value, sp[2]!.value);
          }
        }
      }
      continue;
    }

    // Top-level `const NAME = <literal>;` or arrow guard helper
    if (tk.kind === "id" && tk.value === "const" && toks[i + 1]?.kind === "id" && toks[i + 2]?.value === "=") {
      const name = toks[i + 1]!.value;
      // Find statement end at depth 0
      let j = i + 3;
      let d = 0;
      while (j < toks.length) {
        const cur = toks[j]!;
        if (cur.kind === "punc") {
          if (cur.value === "(" || cur.value === "{" || cur.value === "[") d++;
          else if (cur.value === ")" || cur.value === "}" || cur.value === "]") d--;
          else if (d === 0 && (cur.value === ";" || cur.value === ",")) break;
        }
        j++;
      }
      const valToks = toks.slice(i + 3, j);
      const lit = parseLiteral(valToks, consts);
      if (lit) {
        consts.set(name, lit.value);
      } else {
        // Check arrow guard helper: const member = (token) => { if (token !== "...") throw ...; };
        const arrowHelper = tryParseArrowGuardHelper(valToks, consts, bindings);
        if (arrowHelper) guardHelpers.set(name, arrowHelper);
      }
    }

    // Top-level `function NAME(...) { if (...) throw ...; }`
    if (tk.kind === "id" && tk.value === "function" && toks[i + 1]?.kind === "id" && toks[i + 2]?.value === "(") {
      const fnName = toks[i + 1]!.value;
      const pClose = findMatching(toks, i + 2, "(", ")");
      if (pClose !== -1 && toks[pClose + 1]?.value === "{") {
        const bClose = findMatching(toks, pClose + 1, "{", "}");
        if (bClose !== -1) {
          const helper = tryParseGuardHelperBody(
            toks.slice(i + 3, pClose),
            toks.slice(pClose + 2, bClose),
            consts,
            bindings,
          );
          if (helper) guardHelpers.set(fnName, helper);
        }
      }
    }
  }

  // Pass 2: Inspect exported `const <name> = <trustedBuilder>({ ... })`
  // Only direct calls to query/internalQuery/mutation/internalMutation imported from
  // "andromedus", "andromedus/functions", or "andromedus/server" (direct, aliased, or
  // namespace imports) are eligible — custom auth/RBAC wrappers are never fast-pathed.
  depth = 0;
  for (let i = 0; i < toks.length; i++) {
    const tk = toks[i]!;
    if (tk.kind === "punc") {
      if (tk.value === "(" || tk.value === "{" || tk.value === "[") depth++;
      else if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth--;
      continue;
    }
    if (depth !== 0) continue;

    let localName: string | null = null;
    let exportName: string | null = null;
    let fnIdx = -1;

    if (
      tk.kind === "id" &&
      tk.value === "export" &&
      toks[i + 1]?.kind === "id" &&
      toks[i + 1]!.value === "const" &&
      toks[i + 2]?.kind === "id" &&
      toks[i + 3]?.value === "="
    ) {
      localName = toks[i + 2]!.value;
      exportName = localName;
      fnIdx = i + 4;
    } else if (
      tk.kind === "id" &&
      tk.value === "const" &&
      toks[i + 1]?.kind === "id" &&
      toks[i + 2]?.value === "="
    ) {
      const cand = toks[i + 1]!.value;
      if (exportedLocals.has(cand)) {
        localName = cand;
        exportName = exportedLocals.get(cand)!;
        fnIdx = i + 3;
      }
    }

    if (!localName || !exportName || fnIdx === -1) continue;

    let kind: "query" | "mutation" | null = null;
    let openParenIdx = -1;
    if (toks[fnIdx]?.kind === "id" && toks[fnIdx + 1]?.value === "(") {
      kind = bindings.directBuilders.get(toks[fnIdx]!.value) ?? null;
      openParenIdx = fnIdx + 1;
    } else if (
      toks[fnIdx]?.kind === "id" &&
      toks[fnIdx + 1]?.value === "." &&
      toks[fnIdx + 2]?.kind === "id" &&
      toks[fnIdx + 3]?.value === "("
    ) {
      const ns = toks[fnIdx]!.value;
      const prop = toks[fnIdx + 2]!.value;
      if (bindings.builderNamespaces.has(ns)) {
        kind =
          prop === "query" || prop === "internalQuery"
            ? "query"
            : prop === "mutation" || prop === "internalMutation"
              ? "mutation"
              : null;
        openParenIdx = fnIdx + 3;
      }
    }
    if (!kind || openParenIdx === -1) continue;
    const callClose = findMatching(toks, openParenIdx, "(", ")");
    if (callClose === -1) continue;
    // Reject chained/compound expressions after the call (e.g. `query({...}).withAuth()`).
    const afterCall = toks[callClose + 1];
    if (
      afterCall &&
      afterCall.kind === "punc" &&
      afterCall.value !== ";" &&
      afterCall.value !== ","
    ) {
      continue;
    }
    try {
      const plan = analyzeHandlerConfig(kind, toks.slice(openParenIdx + 1, callClose), consts, guardHelpers, bindings);
      if (plan) {
        plans[`${modulePath}:${exportName}`] = plan;
      }
    } catch {
      // Never fail bundling on analyzer error; fall back cleanly to isolate execution.
    }
  }

  return plans;
}

function tryParseArrowGuardHelper(
  toks: Tok[],
  consts: Map<string, string | number | boolean | null>,
  bindings?: TrustedModuleBindings,
): GuardHelperSpec | null {
  const t = unwrapParens(toks);
  let params: Tok[];
  let bodyStart: number;
  if (t[0]?.value === "(") {
    const pClose = findMatching(t, 0, "(", ")");
    if (pClose === -1 || t[pClose + 1]?.value !== "=>") return null;
    params = t.slice(1, pClose);
    bodyStart = pClose + 2;
  } else if (t[0]?.kind === "id" && t[1]?.value === "=>") {
    params = [t[0]!];
    bodyStart = 2;
  } else {
    return null;
  }
  const rest = t.slice(bodyStart);
  if (rest[0]?.value !== "{") return null;
  const bClose = findMatching(rest, 0, "{", "}");
  if (bClose !== rest.length - 1) return null;
  return tryParseGuardHelperBody(params, rest.slice(1, bClose), consts, bindings);
}

function tryParseGuardHelperBody(
  paramsToks: Tok[],
  bodyToks: Tok[],
  consts: Map<string, string | number | boolean | null>,
  bindings?: TrustedModuleBindings,
): GuardHelperSpec | null {
  const params = splitTopLevel(paramsToks);
  if (params.length < 1 || params.length > 2) return null;
  const paramNames: string[] = [];
  for (const p of params) {
    if (p.length !== 1 || p[0]!.kind !== "id") return null;
    paramNames.push(p[0]!.value);
  }
  const stmts = splitStatements(bodyToks);
  if (stmts.length !== 1) return null;

  // Try matching with no ctx param first (1 param), or with ctx param (2 params)
  for (let ctxIdx = params.length === 2 ? 0 : -1; ctxIdx < (params.length === 2 ? 2 : 0); ctxIdx++) {
    const ctxName = ctxIdx >= 0 ? paramNames[ctxIdx]! : null;
    const guard = parseSimpleGuardStmt(stmts[0]!, ctxName, consts, bindings);
    if (!guard) continue;
    if (guard.lhsToks.length !== 1 || guard.lhsToks[0]!.kind !== "id") continue;
    const pIdx = paramNames.indexOf(guard.lhsToks[0]!.value);
    if (pIdx === -1 || pIdx === ctxIdx) continue;
    return {
      paramIdx: pIdx,
      ctxParamIdx: ctxIdx,
      ...(guard.literal !== undefined ? { literal: guard.literal } : {}),
      ...(guard.envKey !== undefined ? { envKey: guard.envKey } : {}),
      errorKind: guard.errorKind,
      ...(guard.errorMessage !== undefined ? { errorMessage: guard.errorMessage } : {}),
      ...(guard.errorCode !== undefined ? { errorCode: guard.errorCode } : {}),
    };
  }
  return null;
}

/**
 * Extract fast plans across all discovered modules in `functionsDir`.
 */
export async function extractFastPlans(
  functionsDir: string,
  manifest: BackendManifest,
): Promise<Record<string, FastPlan>> {
  const { modules } = discoverFunctionFiles(functionsDir);
  const validPaths = new Set([
    ...manifest.queries.map((q) => q.path),
    ...manifest.mutations.map((m) => m.path),
  ]);
  const allPlans: Record<string, FastPlan> = {};
  for (const mod of modules) {
    try {
      const filePath = resolve(functionsDir, mod.relPath);
      const src = readFileSync(filePath, "utf8");
      const loader = mod.relPath.endsWith(".tsx") ? "tsx" : mod.relPath.endsWith(".ts") ? "ts" : "js";
      const modPlans = await extractFastPlansFromSource(src, mod.modulePath, loader, filePath);
      for (const [path, plan] of Object.entries(modPlans)) {
        if (validPaths.has(path)) {
          allPlans[path] = plan;
        }
      }
    } catch {
      // Skip unreadable module
    }
  }
  return allPlans;
}

function extractRuntimeImportSpecifiers(source: string): { specifiers: string[]; dynamicUnknown: boolean } {
  const toks = tokenizeJs(source);
  const specifiers: string[] = [];
  let dynamicUnknown = false;
  let depth = 0;

  for (let i = 0; i < toks.length; i++) {
    const tk = toks[i]!;
    if (tk.kind === "punc") {
      if (tk.value === "(" || tk.value === "{" || tk.value === "[") depth++;
      else if (tk.value === ")" || tk.value === "}" || tk.value === "]") depth--;
      continue;
    }

    // Dynamic `import(...)` at any depth
    if (tk.kind === "id" && tk.value === "import" && toks[i + 1]?.value === "(") {
      const close = findMatching(toks, i + 1, "(", ")");
      if (close === -1) {
        dynamicUnknown = true;
        continue;
      }
      const inner = toks.slice(i + 2, close);
      if (inner.length === 1 && inner[0]!.kind === "str") {
        specifiers.push(inner[0]!.value);
      } else {
        dynamicUnknown = true;
      }
      continue;
    }

    // `require(...)` at any depth (not member access `obj.require(...)`)
    if (
      tk.kind === "id" &&
      tk.value === "require" &&
      toks[i + 1]?.value === "(" &&
      toks[i - 1]?.value !== "."
    ) {
      const close = findMatching(toks, i + 1, "(", ")");
      if (close === -1) {
        dynamicUnknown = true;
        continue;
      }
      const inner = toks.slice(i + 2, close);
      if (inner.length === 1 && inner[0]!.kind === "str") {
        specifiers.push(inner[0]!.value);
      } else {
        dynamicUnknown = true;
      }
      continue;
    }

    if (depth !== 0) continue;

    // Top-level `import ...`
    if (tk.kind === "id" && tk.value === "import") {
      // Skip TypeScript `import type ...` (unless `import type from "..."` or `import type, ...`)
      if (
        toks[i + 1]?.kind === "id" &&
        toks[i + 1]!.value === "type" &&
        toks[i + 2]?.value !== "from" &&
        toks[i + 2]?.value !== ","
      ) {
        continue;
      }
      if (toks[i + 1]?.kind === "str") {
        specifiers.push(toks[i + 1]!.value);
        i += 1;
        continue;
      }
      let d = 0;
      for (let j = i + 1; j < toks.length; j++) {
        const cur = toks[j]!;
        if (cur.kind === "punc") {
          if (cur.value === "(" || cur.value === "{" || cur.value === "[") d++;
          else if (cur.value === ")" || cur.value === "}" || cur.value === "]") d--;
          else if (d === 0 && cur.value === ";") break;
        } else if (d === 0 && cur.kind === "id" && cur.value === "from" && toks[j + 1]?.kind === "str") {
          specifiers.push(toks[j + 1]!.value);
          i = j + 1;
          break;
        }
      }
      continue;
    }

    // Top-level re-exports: `export * [as ns] from "..."` or `export { ... } from "..."`
    if (tk.kind === "id" && tk.value === "export") {
      if (toks[i + 1]?.kind === "id" && toks[i + 1]!.value === "type") continue;
      if (toks[i + 1]?.value === "*") {
        let j = i + 2;
        if (toks[j]?.kind === "id" && toks[j]!.value === "as" && toks[j + 1]?.kind === "id") {
          j += 2;
        }
        if (toks[j]?.kind === "id" && toks[j]!.value === "from" && toks[j + 1]?.kind === "str") {
          specifiers.push(toks[j + 1]!.value);
          i = j + 1;
        }
      } else if (toks[i + 1]?.value === "{") {
        const close = findMatching(toks, i + 1, "{", "}");
        if (close !== -1 && toks[close + 1]?.kind === "id" && toks[close + 1]!.value === "from" && toks[close + 2]?.kind === "str") {
          specifiers.push(toks[close + 2]!.value);
          i = close + 2;
        }
      }
    }
  }

  return { specifiers, dynamicUnknown };
}

function resolveLocalModulePath(fromFile: string, spec: string): string | null {
  const baseDir = dirname(fromFile);
  const raw = resolve(baseDir, spec);
  const candidates: string[] = [raw];
  if (/\.(?:js|mjs|cjs)$/.test(raw)) {
    const stem = raw.replace(/\.(?:js|mjs|cjs)$/, "");
    candidates.push(`${stem}.ts`, `${stem}.tsx`, `${stem}.mts`, `${stem}.cts`);
  } else if (raw.endsWith(".jsx")) {
    candidates.push(raw.replace(/\.jsx$/, ".tsx"));
  }
  candidates.push(
    `${raw}.ts`,
    `${raw}.tsx`,
    `${raw}.js`,
    `${raw}.mjs`,
    `${raw}.cjs`,
    resolve(raw, "index.ts"),
    resolve(raw, "index.tsx"),
    resolve(raw, "index.js"),
    resolve(raw, "index.mjs"),
  );
  for (const cand of candidates) {
    try {
      if (existsSync(cand) && statSync(cand).isFile()) {
        return cand;
      }
    } catch {
      // continue
    }
  }
  return null;
}

/**
 * Transitively verifies whether a function module and all of its runtime imports
 * are free of nondeterministic primitives (`Date`, `Math.random`, `crypto`, `performance`).
 * Conservatively returns `false` on unreadable files, unresolved relative imports,
 * dynamic imports/requires, or unknown third-party package imports.
 */
export function isModuleDeterministic(
  entryFilePath: string,
  cache?: Map<string, boolean>,
): boolean {
  const normalizedEntry = resolve(entryFilePath);
  const cached = cache?.get(normalizedEntry);
  if (cached !== undefined) return cached;

  const visited = new Set<string>([normalizedEntry]);
  const queue: string[] = [normalizedEntry];

  while (queue.length > 0) {
    const current = queue.shift()!;
    let src: string;
    try {
      src = readFileSync(current, "utf8");
    } catch {
      cache?.set(normalizedEntry, false);
      return false;
    }
    if (NONDETERMINISTIC_RE.test(src)) {
      cache?.set(normalizedEntry, false);
      return false;
    }
    const { specifiers, dynamicUnknown } = extractRuntimeImportSpecifiers(src);
    if (dynamicUnknown) {
      cache?.set(normalizedEntry, false);
      return false;
    }
    for (const spec of specifiers) {
      if (PURE_SDK_MODULES.has(spec)) continue;
      if (spec.startsWith("./") || spec.startsWith("../")) {
        const resolved = resolveLocalModulePath(current, spec);
        if (!resolved) {
          cache?.set(normalizedEntry, false);
          return false;
        }
        if (!visited.has(resolved)) {
          visited.add(resolved);
          queue.push(resolved);
        }
      } else {
        // Unknown external package may call Date.now() / Math.random() / crypto internally
        cache?.set(normalizedEntry, false);
        return false;
      }
    }
  }

  cache?.set(normalizedEntry, true);
  return true;
}

/** Build the hosted entrypoint in the user's project. No env values or source maps are embedded. */
export async function bundleFunctions(
  functionsDir: string, manifest: BackendManifest, inputs?: Set<string>, stagedFiles?: ReadonlySet<string>,
): Promise<string> {
  const { build } = await loadEsbuild();
  const { modules, schemaFile, httpFile } = discoverFunctionFiles(functionsDir);
  const hasCompute = manifest.actions.some(action => action.computeCpuMs !== undefined);
  const wasm = new Map<string, string>();
  // Only include WebAssembly modules that passed staging's project boundary checks.
  // esbuild may canonicalize a temp directory alias, so normalize both sides.
  const allowedWasm = new Set([...(stagedFiles ?? [])].filter(file => file.endsWith(".wasm")).map(file => realpathSync(file)));
  const entries = [
    ...manifest.queries,
    ...manifest.mutations,
    ...manifest.actions,
    ...manifest.queues,
    ...manifest.workflows,
  ];
  const imports: string[] = [];
  const registry: string[] = [];
  const deterministicQueries: string[] = [];
  const moduleDeterminism = new Map<string, boolean>();
  const quote = JSON.stringify;
  for (const entry of entries) {
    const [modulePath, exportName] = entry.path.split(":");
    const module = modules.find((m) => m.modulePath === modulePath);
    if (!module) throw new Error(`Function module missing: ${modulePath}`);
    const alias = "handler" + registry.length;
    imports.push(`import { ${quote(exportName)} as ${alias} } from ${quote("./" + module.relPath)};`);
    registry.push(`[${quote(entry.path)}, ${alias}]`);
    if ("kind" in entry && entry.kind === "query") {
      const det = isModuleDeterministic(resolve(functionsDir, module.relPath), moduleDeterminism);
      if (det) deterministicQueries.push(quote(entry.path));
    }
  }
  if (httpFile && manifest.httpRoutes.length) {
    imports.push(`import router from ${quote("./" + httpFile)};`);
    registry.push('["@http", router]');
  }
  const fastPlans = await extractFastPlans(functionsDir, manifest);
  const fastPlansJson = JSON.stringify(fastPlans);
  const extension = import.meta.url.endsWith(".ts") ? ".ts" : ".js";
  const sdkFile = (file: string) => fileURLToPath(new URL("./" + file + extension, import.meta.url));
  const source = [
    'import { WorkerEntrypoint } from "cloudflare:workers";',
    `import { runHosted${hasCompute ? ", runCompute" : ""} } from ${quote(sdkFile("hosted"))};`,
    schemaFile ? `import schema from ${quote("./" + schemaFile)};` : "const schema = null;",
    ...imports,
    `const handlers = new Map([${registry.join(",")}]);`,
    `const deterministicQueries = new Set([${deterministicQueries.join(",")}]);`,
    `const fastPlans = ${quote(fastPlansJson)};`,
    "export default class extends WorkerEntrypoint {",
    hasCompute
      ? "  describe() { return JSON.stringify([...handlers].map(([path, fn]) => fn.computeCpuMs === undefined ? [path, fn.kind, fn.visibility] : [path, fn.kind, fn.visibility, fn.computeCpuMs])); }"
      : "  describe() { return JSON.stringify([...handlers].map(([path, fn]) => [path, fn.kind, fn.visibility])); }",
    ...(hasCompute ? [
      "  async runCompute(input, progress) {",
      "    try { return await runCompute(handlers, input, progress); }",
      "    catch { return JSON.stringify({ error: 'invalid' }); }",
      "  }",
    ] : []),
    "  plans() { return fastPlans; }",
    "  run(input, database, storage) { return runHosted(handlers, schema, input, database, storage, deterministicQueries); }",
    "}",
  ].join("\n");
  const result = await build({
    metafile: Boolean(inputs),
    stdin: { contents: source, resolveDir: resolve(functionsDir), sourcefile: "functions.js" },
    bundle: true,
    write: false,
    format: "esm",
    platform: "browser",
    target: "es2022",
    external: ["cloudflare:workers"],
    // Workers require precompiled modules. Keep the binary imports external
    // and carry their bytes inside the size-limited deployment artifact.
    plugins: hasCompute ? [{
      name: "compute-wasm",
      setup(plugin) {
        let encodedSize = 0;
        plugin.onResolve({ filter: /\.wasm$/ }, args => {
          if (!/^\.\.?\//.test(args.path) || args.kind !== "import-statement") {
            throw new Error("Use static relative imports for WebAssembly modules.");
          }
          const file = realpathSync(resolve(args.resolveDir, args.path));
          if (!allowedWasm.has(file)) throw new Error("WebAssembly import was not staged inside this project.");
          if (!wasm.has(file)) {
            const info = statSync(file);
            if (wasm.size >= 16 || !info.isFile() || info.size > 768 * 1024) throw new Error("Invalid WebAssembly module size or count.");
            const bytes = readFileSync(file);
            const encoded = bytes.toString("base64");
            encodedSize += encoded.length;
            if (encodedSize > 768 * 1024) throw new Error("Hosted function bundle exceeds 768 KiB.");
            if (!WebAssembly.validate(bytes)) throw new Error("Invalid WebAssembly module.");
            inputs?.add(file);
            wasm.set(file, encoded);
          }
          return { path: "./compute-" + [...wasm.keys()].indexOf(file) + ".wasm", external: true };
        });
      },
    }] : [],
    alias: {
      andromedus: sdkFile("index"),
      ...Object.fromEntries(
        ["functions", "server", "schema", "values", "reactivity", "access", "sessions"].map((file) => ["andromedus/" + file, sdkFile(file)]),
      ),
    },
    logLevel: "silent",
    legalComments: "none",
    minify: true,
  });
  if (inputs && result.metafile) {
    for (const file of Object.keys(result.metafile.inputs)) {
      if (file !== "functions.js" && !file.startsWith("<")) inputs.add(resolve(file));
    }
  }
  const output = result.outputFiles[0];
  const header = wasm.size ? `/*andromedus-wasm-v1:${[...wasm.values()].join(",")}*/\n` : "";
  if (!output || output.contents.byteLength + header.length > 768 * 1024) throw new Error("Hosted function bundle exceeds 768 KiB.");
  return header + output.text;
}
